"""Spans over lazy results: generators, streaming RPCs, and their async forms.

A span that is made current with ``start_as_current_span`` inside a
generator stays attached while the generator is suspended at ``yield``.
Closing the generator later, after the caller has moved on, restores
whatever context was current when the span was attached, so the caller's
next spans get a parent that already ended. Everything here therefore
starts spans with ``start_span`` and attaches them only around each step.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Awaitable, Callable, Generator, Iterator
from typing import Any, Generic, TypeVar

from opentelemetry.trace import Span

from opentelemetry import context as context_api
from opentelemetry import trace

from ._recorder import record_error

T = TypeVar("T")

StartSpan = Callable[[], "Span | None"]

# Set while a lazy operation fetches its next item. A lazy operation started
# from inside another (Transaction.get delegating to Client.get_all) skips its
# own span, so one call produces one operation span.
IN_LAZY_SPAN = context_api.create_key("firestore-in-lazy-span")


def _step_context(span: Span) -> context_api.Context:
    return context_api.set_value(IN_LAZY_SPAN, True, trace.set_span_in_context(span))


FinishSpan = Callable[[Span, int], None]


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
    count = 0
    try:
        while True:
            token = context_api.attach(_step_context(span))
            try:
                item = next(inner)
            except StopIteration as stop:
                return stop.value
            finally:
                context_api.detach(token)
            count += 1
            yield item
    except Exception as exc:
        record_error(span, exc)
        raise
    finally:
        _close(inner)
        finish(span, count)
        span.end()


async def lazy_span_async(start: StartSpan, inner: AsyncIterator[T], finish: FinishSpan) -> AsyncGenerator[T, None]:
    """The async form of :func:`lazy_span`."""
    span = start()
    if span is None:
        async for item in inner:
            yield item
        return
    count = 0
    try:
        while True:
            token = context_api.attach(_step_context(span))
            try:
                item = await inner.__anext__()
            except StopAsyncIteration:
                return
            finally:
                context_api.detach(token)
            count += 1
            yield item
    except Exception as exc:
        record_error(span, exc)
        raise
    finally:
        aclose = getattr(inner, "aclose", None)
        if aclose is not None:
            await aclose()
        finish(span, count)
        span.end()


class StreamTracker:
    """Observes one streaming RPC; ``SpanTracker`` and ``EventTracker`` decide what to record."""

    def __init__(self) -> None:
        self.count = 0
        self._ended = False

    def item(self) -> None:
        self.count += 1

    def end(self, exc: BaseException | None = None) -> None:
        if not self._ended:
            self._ended = True
            self._finish(exc)

    def _finish(self, exc: BaseException | None) -> None:
        raise NotImplementedError


class SpanTracker(StreamTracker):
    """The RPC has its own span, from the call until the stream ends."""

    def __init__(self, span: Span) -> None:
        super().__init__()
        self.span = span

    def _finish(self, exc: BaseException | None) -> None:
        if exc is not None:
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

    def _finish(self, exc: BaseException | None) -> None:
        if exc is None:
            self.span.add_event(
                f"Firestore.{self.rpc}: Completed",
                {"gcp.firestore.response_count": self.count},
            )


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
        self._tracker.item()
        return item

    def close(self) -> None:
        _close(self._inner)
        self._tracker.end()

    def __del__(self) -> None:
        self._tracker.end()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class TrackedAsyncStream(Generic[T]):
    """The async form of :class:`TrackedStream`.

    gRPC's async streaming calls are async iterables rather than iterators,
    so the iterator is taken on first use.
    """

    def __init__(self, inner: AsyncIterable[T], tracker: StreamTracker) -> None:
        self._inner = inner
        self._iterator: AsyncIterator[T] | None = None
        self._tracker = tracker

    def __aiter__(self) -> TrackedAsyncStream[T]:
        return self

    async def __anext__(self) -> T:
        if self._iterator is None:
            self._iterator = self._inner.__aiter__()
        try:
            item = await self._iterator.__anext__()
        except StopAsyncIteration:
            self._tracker.end()
            raise
        except Exception as exc:
            self._tracker.end(exc)
            raise
        self._tracker.item()
        return item

    def __del__(self) -> None:
        self._tracker.end()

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
        self._resolved = False

    def __await__(self) -> Generator[Any, None, TrackedAsyncStream[T]]:
        return self._resolve().__await__()

    async def _resolve(self) -> TrackedAsyncStream[T]:
        try:
            stream = await self._awaitable
        except Exception as exc:
            self._tracker.end(exc)
            raise
        self._resolved = True
        return TrackedAsyncStream(stream, self._tracker)

    def __del__(self) -> None:
        # Once resolved, the TrackedAsyncStream owns the tracker.
        if not self._resolved:
            self._tracker.end()


def _close(inner: Any) -> None:
    close = getattr(inner, "close", None)
    if callable(close):
        close()
