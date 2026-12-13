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
import types
import weakref
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Awaitable, Callable, Generator, Iterator
from typing import Any, Generic, TypeVar

from opentelemetry.trace import Span

from opentelemetry import context as context_api
from opentelemetry import trace

from ._recorder import OPERATION_STATE, OperationState, record_error

_logger = logging.getLogger(__name__)

T = TypeVar("T")
R = TypeVar("R")

StartSpan = Callable[[], "Span | None"]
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


def _step_context(span: Span, state: OperationState) -> context_api.Context:
    return context_api.set_value(OPERATION_STATE, state, trace.set_span_in_context(span))


def _rpc_context(tracker: StreamTracker) -> context_api.Context:
    current = context_api.get_current()
    if isinstance(tracker, SpanTracker):
        return trace.set_span_in_context(tracker.span, current)
    return current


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
    step: Any = it.send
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
            step = it.send


async def _await_in_context(
    otel_context: context_api.Context,
    make_awaitable: Callable[[], Awaitable[R]],
) -> R:
    return await _drive_in_context(otel_context, make_awaitable)


class _LazyRun:
    """Detached span/child state for one lazy traversal (safe for GC finalization)."""

    def __init__(self, span: Span, finish: FinishSpan) -> None:
        self.span = span
        self.finish = finish
        self.state = OperationState(lazy=True)
        self.count = 0
        self.ended = False
        self.finalizer: weakref.finalize[Any, Any] | None = None

    def context(self) -> context_api.Context:
        return _step_context(self.span, self.state)

    def end(self, *, exc: BaseException | None = None, aborted: bool = False) -> None:
        if self.ended:
            return
        self.ended = True
        if self.finalizer is not None:
            self.finalizer.detach()
            self.finalizer = None
        try:
            self.state.end_children(aborted=aborted or exc is not None)
        finally:
            try:
                if isinstance(exc, Exception):
                    record_error(self.span, exc)
                self.finish(self.span, self.count)
            finally:
                self.span.end()

    def abort(self) -> None:
        self.end(aborted=True)


def lazy_span(start: StartSpan, inner: Generator[T, Any, Any], finish: FinishSpan) -> Generator[T, Any, Any]:
    """Wrap ``inner`` so a span covers its iteration.

    The span starts on the first ``next()``, so it gets the context current
    when the results are read, which is when the RPC runs. It ends when
    ``inner`` is exhausted, raises, or the generator is closed. The return
    value of ``inner`` (Firestore uses it for explain metrics) is passed on.
    """
    span = start()
    if span is None:
        return (yield from inner)
    run = _LazyRun(span, finish)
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
        except BaseException as close_exc:
            if caught_exc is None:
                caught_exc = close_exc
                raise
        finally:
            context_api.detach(token)
            run.end(exc=caught_exc, aborted=not exhausted)


class _AsyncLazyGenerator(AsyncGenerator[T, Any]):
    """AsyncGenerator wrapper managing an async lazy span without held tokens or owner refs in its finalizer."""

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
            if len(args) == 1 and isinstance(args[0], BaseException):
                raise args[0]
            raise StopAsyncIteration
        run = self._get_run()
        if run is None:
            return await self._inner.athrow(*args)
        return await self._drive_step(run, lambda: self._inner.athrow(*args))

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
        try:
            await self._close_inner(run)
        finally:
            run.end(aborted=not self._exhausted)

    def _get_run(self) -> _LazyRun | None:
        if self._passthrough:
            return None
        if self._run is not None:
            return self._run
        span = self._start()
        if span is None:
            self._passthrough = True
            return None
        run = _LazyRun(span, self._finish)
        run.finalizer = weakref.finalize(self, run.abort)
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
            self._done = True
            await self._safe_close_inner(run)
            run.end(aborted=True)
            raise
        except BaseException as exc:
            self._done = True
            await self._safe_close_inner(run)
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
        except BaseException:
            _logger.debug("Ignored secondary error while closing async stream", exc_info=True)


def lazy_span_async(start: StartSpan, inner: AsyncIterator[T], finish: FinishSpan) -> _AsyncLazyGenerator[T]:
    """The async form of :func:`lazy_span`."""
    return _AsyncLazyGenerator(start, inner, finish)


class StreamTracker:
    """Observes one streaming RPC; ``SpanTracker`` and ``EventTracker`` decide what to record."""

    def __init__(self) -> None:
        self.count = 0
        self._ended = False
        self._owner: OperationState | None = None

    def set_owner(self, owner: OperationState) -> None:
        self._owner = owner

    def item(self) -> None:
        self.count += 1

    def end(self, exc: BaseException | None = None, *, aborted: bool = False) -> None:
        if not self._ended:
            self._ended = True
            if self._owner is not None:
                self._owner.unregister(self)
                self._owner = None
            self._finish(exc, aborted=aborted)

    def _finish(self, exc: BaseException | None, *, aborted: bool = False) -> None:
        raise NotImplementedError


class SpanTracker(StreamTracker):
    """The RPC has its own span, from the call until the stream ends."""

    def __init__(self, span: Span) -> None:
        super().__init__()
        self.span = span

    def _finish(self, exc: BaseException | None, *, aborted: bool = False) -> None:
        if isinstance(exc, Exception):
            record_error(self.span, exc)
        self.span.set_attribute("gcp.firestore.response_count", self.count)
        self.span.end()


class EventTracker(StreamTracker):
    """The RPC is recorded as events on the operation span, like the Node.js client."""

    def __init__(self, span: Span, rpc: str) -> None:
        super().__init__()
        self.span = span
        self.rpc = rpc
        span.add_event(f"Firestore.{rpc}: Start")

    def item(self) -> None:
        super().item()
        if self.count == 1:
            self.span.add_event(f"Firestore.{self.rpc}: First response received")

    def _finish(self, exc: BaseException | None, *, aborted: bool = False) -> None:
        if exc is None and not aborted:
            self.span.add_event(
                f"Firestore.{self.rpc}: Completed",
                {"gcp.firestore.response_count": self.count},
            )


class TrackedStream(Generic[T]):
    """A response stream that reports to a tracker; other attributes pass through."""

    def __init__(self, inner: Iterator[T], tracker: StreamTracker) -> None:
        self._inner = inner
        self._tracker = tracker
        self._finalizer = weakref.finalize(self, tracker.end, aborted=True)

    def __iter__(self) -> TrackedStream[T]:
        return self

    def __next__(self) -> T:
        try:
            item = next(self._inner)
        except StopIteration:
            self._finalizer.detach()
            self._tracker.end()
            raise
        except Exception as exc:
            self._finalizer.detach()
            self._tracker.end(exc)
            raise
        except BaseException:
            self._finalizer.detach()
            self._tracker.end(aborted=True)
            raise
        self._tracker.item()
        return item

    def close(self) -> None:
        try:
            _close(self._inner)
        finally:
            self._finalizer.detach()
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
        self._rpc_ctx = _rpc_context(tracker)
        self._finalizer = weakref.finalize(self, tracker.end, aborted=True)

    def __aiter__(self) -> TrackedAsyncStream[T]:
        return self

    async def __anext__(self) -> T:
        def pull() -> Awaitable[T]:
            if self._iterator is None:
                self._iterator = self._inner.__aiter__()
            return self._iterator.__anext__()

        try:
            item = await _await_in_context(self._rpc_ctx, pull)
        except StopAsyncIteration:
            self._finalizer.detach()
            self._tracker.end()
            raise
        except Exception as exc:
            self._finalizer.detach()
            self._tracker.end(exc)
            raise
        except BaseException:
            self._finalizer.detach()
            self._tracker.end(aborted=True)
            raise
        self._tracker.item()
        return item

    async def aclose(self) -> None:
        target = self._iterator if self._iterator is not None else self._inner
        aclose = _callable(target, "aclose")
        try:
            if aclose is not None:
                await _await_in_context(self._rpc_ctx, aclose)
        finally:
            self._finalizer.detach()
            self._tracker.end(aborted=True)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class PendingAsyncStream(Generic[T]):
    """What an async streaming RPC returns before it is awaited.

    Awaiting it yields a :class:`TrackedAsyncStream`. Never awaiting it still
    ends the tracker when it is garbage collected.
    """

    def __init__(self, awaitable: Awaitable[AsyncIterable[T]], tracker: StreamTracker) -> None:
        self._awaitable = awaitable
        self._tracker = tracker
        self._rpc_ctx = _rpc_context(tracker)
        self._finalizer = weakref.finalize(self, tracker.end, aborted=True)

    def __await__(self) -> Generator[Any, None, TrackedAsyncStream[T]]:
        return self._resolve().__await__()

    async def _resolve(self) -> TrackedAsyncStream[T]:
        try:
            stream = await _await_in_context(self._rpc_ctx, lambda: self._awaitable)
        except Exception as exc:
            self._finalizer.detach()
            self._tracker.end(exc)
            raise
        except BaseException:
            self._finalizer.detach()
            self._tracker.end(aborted=True)
            raise
        self._finalizer.detach()
        return TrackedAsyncStream(stream, self._tracker)


def _callable(target: Any, name: str) -> Any:
    fn = getattr(target, name, None)
    return fn if callable(fn) else None


def _close(inner: Any) -> None:
    close = getattr(inner, "close", None)
    if callable(close):
        close()
