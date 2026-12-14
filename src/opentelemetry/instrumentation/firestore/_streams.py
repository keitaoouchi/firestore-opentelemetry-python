"""Spans over lazy results: generators, streaming RPCs, and their async forms.

A span that is made current with ``start_as_current_span`` inside a
generator stays attached while the generator is suspended at ``yield``.
Closing the generator later, after the caller has moved on, restores
whatever context was current when the span was attached, so the caller's
next spans get a parent that already ended. Everything here therefore
starts spans with ``start_span`` and attaches them only around each pull.

For async pulls, a private ``contextvars.copy_context()`` drives the inner
coroutine step by step via a ``@types.coroutine`` trampoline so no
``contextvars.Token`` ever crosses an ``await`` suspension boundary.
"""

from __future__ import annotations

import contextvars
import logging
import threading
import types
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Awaitable, Callable, Generator, Iterator
from typing import Any, Generic, TypeVar

from opentelemetry.trace import Span

from opentelemetry import context as context_api
from opentelemetry import trace

from ._recorder import OPERATION_STATE, OperationState, record_error

_logger = logging.getLogger(__name__)

T = TypeVar("T")
R = TypeVar("R")


class _RpcOnly:
    """Sentinel returned by StartSpan to track child RPC streams without an operation span."""


RPC_ONLY = _RpcOnly()

StartSpan = Callable[[], "Span | _RpcOnly | None"]
FinishSpan = Callable[[Span, int], None]


def in_lazy_operation() -> bool:
    """Whether execution is inside an active lazy operation pull."""
    state = context_api.get_value(OPERATION_STATE)
    return isinstance(state, OperationState) and state.lazy and not state.ended


def register_tracker(tracker: StreamTracker) -> None:
    """Attach a child stream tracker to the enclosing active operation, if any."""
    state = context_api.get_value(OPERATION_STATE)
    if isinstance(state, OperationState) and not state.ended:
        state.register(tracker)


def _step_context(span: Span | None, state: OperationState) -> context_api.Context:
    base = trace.set_span_in_context(span) if span is not None else None
    return context_api.set_value(OPERATION_STATE, state, base)


@types.coroutine
def _drive_in_context(
    otel_context: context_api.Context,
    make_awaitable: Callable[[], Awaitable[R]],
) -> Generator[Any, Any, R]:
    """Drive ``make_awaitable()`` inside a private ``copy_context()`` without holding caller tokens across ``yield``."""
    py_ctx = contextvars.copy_context()

    def begin() -> Any:
        context_api.attach(otel_context)
        return make_awaitable().__await__()

    it: Any = py_ctx.run(begin)
    send = getattr(it, "send", None)

    def advance(value: Any) -> Any:
        if callable(send):
            return send(value)
        return next(it)

    step: Any = advance
    arg: Any = None
    while True:
        try:
            yielded = py_ctx.run(step, arg)
        except StopIteration as stop:
            return stop.value
        try:
            arg = yield yielded
        except GeneratorExit:
            close = getattr(it, "close", None)
            if callable(close):
                py_ctx.run(close)
            raise
        except BaseException as exc:
            throw = getattr(it, "throw", None)
            if callable(throw):
                step, arg = throw, exc
            else:
                raise
        else:
            step = advance


async def _await_in_context(
    otel_context: context_api.Context,
    make_awaitable: Callable[[], Awaitable[R]],
) -> R:
    return await _drive_in_context(otel_context, make_awaitable)


def _raise_thrown(args: tuple[Any, ...]) -> None:
    """Reproduce Python's generator.throw / athrow argument normalization when closed."""
    if not args:
        raise TypeError("athrow expected at least 1 argument, got 0")
    typ = args[0]
    val = args[1] if len(args) > 1 else None
    tb = args[2] if len(args) > 2 else None
    if isinstance(typ, BaseException):
        exc = typ
    elif isinstance(typ, type) and issubclass(typ, BaseException):
        if val is None:
            exc = typ()
        elif isinstance(val, BaseException):
            exc = val
        else:
            exc = typ(val)
    else:
        raise TypeError("exceptions must be classes or instances deriving from BaseException")
    if tb is not None:
        raise exc.with_traceback(tb)
    raise exc


class _LazyRun:
    """Span and child-stream state for one lazy traversal."""

    def __init__(self, span: Span | None, finish: FinishSpan) -> None:
        self.span = span
        self.finish = finish
        self.state = OperationState(lazy=span is not None)
        self.count = 0
        self.ended = False
        self._lock = threading.Lock()

    def context(self) -> context_api.Context:
        return _step_context(self.span, self.state)

    def end(self, *, exc: BaseException | None = None, aborted: bool = False) -> None:
        with self._lock:
            if self.ended:
                return
            self.ended = True
        try:
            self.state.end_children(aborted=aborted or exc is not None)
        finally:
            if self.span is not None:
                try:
                    if isinstance(exc, Exception):
                        record_error(self.span, exc)
                    self.finish(self.span, self.count)
                finally:
                    self.span.end()


def lazy_span(start: StartSpan, inner: Generator[T, Any, Any], finish: FinishSpan) -> Generator[T, Any, Any]:
    """Wrap ``inner`` so a span covers its iteration.

    The span starts on the first ``next()``, so it gets the context current
    when the results are read, which is when the RPC runs. It ends when
    ``inner`` is exhausted, raises, or the generator is closed. The return
    value of ``inner`` (Firestore uses it for explain metrics) is passed on.
    """
    started = start()
    if started is None:
        return (yield from inner)
    run = _LazyRun(None if isinstance(started, _RpcOnly) else started, finish)
    caught_exc: BaseException | None = None
    exhausted = False
    try:
        send_value: Any = None
        while True:
            token = context_api.attach(run.context())
            try:
                item: T = next(inner) if send_value is None else inner.send(send_value)
            except StopIteration as stop:
                exhausted = True
                return stop.value
            finally:
                context_api.detach(token)
            run.count += 1
            while True:
                try:
                    send_value = yield item
                    break
                except GeneratorExit:
                    raise
                except BaseException as exc:  # noqa: BLE001 -- forward external exceptions thrown into the generator
                    token = context_api.attach(run.context())
                    try:
                        item = inner.throw(exc)
                    except StopIteration as stop:
                        exhausted = True
                        return stop.value
                    finally:
                        context_api.detach(token)
                    run.count += 1
    except GeneratorExit:
        raise
    except BaseException as exc:
        caught_exc = exc
        raise
    finally:
        token = context_api.attach(run.context())
        try:
            _close(inner)
        except Exception as close_exc:
            if caught_exc is None:
                caught_exc = close_exc
                raise
            _logger.debug("Ignored secondary error while closing sync stream", exc_info=True)
        finally:
            context_api.detach(token)
            run.end(exc=caught_exc, aborted=not exhausted)


class _AsyncLazyGenerator(AsyncGenerator[T, Any]):
    """AsyncGenerator wrapper managing an async lazy span without holding tokens across yields."""

    def __init__(self, start: StartSpan, inner: AsyncIterator[T], finish: FinishSpan) -> None:
        self._start = start
        self._inner: Any = inner
        self._finish = finish
        self._run: _LazyRun | None = None
        self._passthrough = False
        self._done = False
        self._exhausted = False

    def __aiter__(self) -> _AsyncLazyGenerator[T]:
        return self

    async def __anext__(self) -> T:
        return await self.asend(None)

    async def asend(self, value: Any) -> T:
        if self._done:
            raise StopAsyncIteration
        run = self._get_run()
        if run is None:
            return await self._step_raw(value)
        return await self._drive_step(run, lambda: self._step_raw(value))

    def _step_raw(self, value: Any) -> Awaitable[T]:
        if value is None:
            return self._inner.__anext__()
        return self._inner.asend(value)

    async def athrow(self, *args: Any) -> T:
        if self._done:
            _raise_thrown(args)
        if self._run is None and not self._passthrough:
            self._done = True
            athrow = _callable(self._inner, "athrow")
            if athrow is not None:
                return await athrow(*args)
            _raise_thrown(args)
        if self._passthrough or self._run is None:
            return await self._inner.athrow(*args)
        return await self._drive_step(self._run, lambda: self._inner.athrow(*args))

    async def aclose(self) -> None:
        if self._done:
            return
        self._done = True
        run = self._run
        if run is None:
            aclose = _callable(self._inner, "aclose")
            if aclose is not None:
                await aclose()
            return
        close_exc: BaseException | None = None
        try:
            await self._close_inner(run)
        except Exception as exc:
            close_exc = exc
            raise
        finally:
            run.end(exc=close_exc, aborted=not self._exhausted)

    def _get_run(self) -> _LazyRun | None:
        if self._passthrough:
            return None
        if self._run is not None:
            return self._run
        started = self._start()
        if started is None:
            self._passthrough = True
            return None
        run = _LazyRun(None if isinstance(started, _RpcOnly) else started, self._finish)
        self._run = run
        return run

    async def _drive_step(self, run: _LazyRun, make_awaitable: Callable[[], Awaitable[T]]) -> T:
        try:
            item = await _await_in_context(run.context(), make_awaitable)
        except StopAsyncIteration:
            self._done = True
            self._exhausted = True
            await self._safe_close_inner(run)
            run.end(aborted=False)
            raise
        except GeneratorExit:
            # Never await inside GeneratorExit: Python raises RuntimeError on suspension.
            self._done = True
            run.end(aborted=True)
            raise
        except BaseException as exc:
            self._done = True
            try:
                await self._safe_close_inner(run)
            finally:
                run.end(exc=exc, aborted=True)
            raise
        run.count += 1
        return item

    async def _close_inner(self, run: _LazyRun) -> None:
        aclose = _callable(self._inner, "aclose")
        if aclose is not None:
            await _await_in_context(run.context(), aclose)

    async def _safe_close_inner(self, run: _LazyRun) -> None:
        try:
            await self._close_inner(run)
        except Exception:
            _logger.debug("Ignored secondary error while closing async stream", exc_info=True)


def lazy_span_async(start: StartSpan, inner: AsyncIterator[T], finish: FinishSpan) -> _AsyncLazyGenerator[T]:
    """The async form of :func:`lazy_span`."""
    return _AsyncLazyGenerator(start, inner, finish)


class StreamTracker:
    """Observes one streaming RPC span from call until stream end."""

    def __init__(self, span: Span) -> None:
        self.span = span
        self.count = 0
        self._ended = False
        self._owner: OperationState | None = None
        self._lock = threading.Lock()

    def set_owner(self, owner: OperationState) -> None:
        with self._lock:
            self._owner = owner

    def item(self) -> None:
        self.count += 1

    def end(self, exc: BaseException | None = None, *, aborted: bool = False) -> None:
        with self._lock:
            if self._ended:
                return
            self._ended = True
            owner = self._owner
            self._owner = None
        if owner is not None:
            owner.unregister(self)
        if isinstance(exc, Exception):
            record_error(self.span, exc)
        self.span.set_attribute("gcp.firestore.response_count", self.count)
        self.span.end()


class TrackedStream(Generic[T]):
    """A response stream that reports to a tracker; other attributes pass through."""

    def __init__(self, inner: Iterator[T], tracker: StreamTracker) -> None:
        self._inner = inner
        self._tracker = tracker

    def __iter__(self) -> TrackedStream[T]:
        return self

    def __next__(self) -> T:
        try:
            item = next(self._inner)
        except StopIteration:
            self._tracker.end()
            raise
        except Exception as exc:
            self._tracker.end(exc)
            raise
        except BaseException:
            self._tracker.end(aborted=True)
            raise
        self._tracker.item()
        return item

    def close(self) -> None:
        try:
            _close(self._inner)
        finally:
            self._tracker.end(aborted=True)

    def cancel(self) -> Any:
        cancel_fn = _callable(self._inner, "cancel")
        try:
            return cancel_fn() if cancel_fn is not None else None
        finally:
            self._tracker.end(aborted=True)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class TrackedAsyncStream(Generic[T]):
    """The async form of :class:`TrackedStream`.

    gRPC's async streaming calls are async iterables rather than iterators,
    so the iterator is taken on first use inside the RPC's active context.
    """

    def __init__(self, inner: AsyncIterable[T], tracker: StreamTracker) -> None:
        self._inner = inner
        self._iterator: AsyncIterator[T] | None = None
        self._tracker = tracker

    def _rpc_context(self) -> context_api.Context:
        return trace.set_span_in_context(self._tracker.span)

    def __aiter__(self) -> TrackedAsyncStream[T]:
        return self

    async def __anext__(self) -> T:
        def pull() -> Awaitable[T]:
            if self._iterator is None:
                self._iterator = self._inner.__aiter__()
            return self._iterator.__anext__()

        try:
            item = await _await_in_context(self._rpc_context(), pull)
        except StopAsyncIteration:
            self._tracker.end()
            raise
        except Exception as exc:
            self._tracker.end(exc)
            raise
        except BaseException:
            self._tracker.end(aborted=True)
            raise
        self._tracker.item()
        return item

    async def aclose(self) -> None:
        target = self._iterator if self._iterator is not None else self._inner
        aclose = _callable(target, "aclose")
        try:
            if aclose is not None:
                await _await_in_context(self._rpc_context(), aclose)
        finally:
            self._tracker.end(aborted=True)

    def cancel(self) -> Any:
        cancel_fn = _callable(self._inner, "cancel")
        try:
            return cancel_fn() if cancel_fn is not None else None
        finally:
            self._tracker.end(aborted=True)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _callable(target: Any, name: str) -> Any:
    fn = getattr(target, name, None)
    return fn if callable(fn) else None


def _close(inner: Any) -> None:
    close = getattr(inner, "close", None)
    if callable(close):
        close()
