"""What gets wrapped, declared as data, and the wrappers that do it.

``OPERATIONS`` and ``RPCS`` are the single source of truth: ``instrument``
wraps every entry, ``uninstrument`` unwraps every entry, and the contract
tests check that every entry still exists upstream.
"""

from __future__ import annotations

import importlib
import inspect
import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

from opentelemetry.instrumentation.utils import is_instrumentation_enabled, unwrap
from opentelemetry.trace import Span, SpanKind
from opentelemetry.util.types import AttributeValue
from wrapt import wrap_function_wrapper

from opentelemetry import context as context_api
from opentelemetry import trace

from ._recorder import Recorder, Target, record_error
from ._streams import (
    EventTracker,
    PendingAsyncStream,
    SpanTracker,
    StreamTracker,
    TrackedStream,
    lazy_span,
    lazy_span_async,
)

_logger = logging.getLogger(__name__)

_FS = "google.cloud.firestore_v1"
_GAPIC = f"{_FS}.services.firestore"

Shape = Literal["call", "lazy", "transaction", "transaction_attempt"]


@dataclass(frozen=True)
class Traced:
    """A public method that gets an operation span."""

    module: str
    method: str  # "Class.method", as wrapt expects
    span_name: str
    shape: Shape = "call"  # "lazy": returns results that run when iterated
    doc_count: bool = False

    @property
    def owner(self) -> str:
        return self.method.split(".")[0]

    @property
    def attribute(self) -> str:
        return self.method.split(".")[1]


@dataclass(frozen=True)
class Rpc:
    """A method of the generated client that gets an RPC span."""

    method: str  # FirestoreClient / FirestoreAsyncClient method
    span_name: str
    stream: bool = False

    def targets(self) -> tuple[tuple[str, str], ...]:
        return (
            (f"{_GAPIC}.client", f"FirestoreClient.{self.method}"),
            (f"{_GAPIC}.async_client", f"FirestoreAsyncClient.{self.method}"),
        )


def _sync_and_async(module: str, owner: str, attr: str, span_name: str, **kw: Any) -> tuple[Traced, Traced]:
    return (
        Traced(f"{_FS}.{module}", f"{owner}.{attr}", span_name, **kw),
        Traced(f"{_FS}.async_{module}", f"Async{owner}.{attr}", span_name, **kw),
    )


OPERATIONS: tuple[Traced, ...] = (
    *_sync_and_async("document", "DocumentReference", "get", "DocumentReference.Get"),
    *_sync_and_async("document", "DocumentReference", "create", "DocumentReference.Create"),
    *_sync_and_async("document", "DocumentReference", "set", "DocumentReference.Set"),
    *_sync_and_async("document", "DocumentReference", "update", "DocumentReference.Update"),
    *_sync_and_async("document", "DocumentReference", "delete", "DocumentReference.Delete"),
    *_sync_and_async("document", "DocumentReference", "collections", "DocumentReference.ListCollections", shape="lazy"),
    *_sync_and_async("collection", "CollectionReference", "add", "CollectionReference.Add"),
    Traced(f"{_FS}.collection", "CollectionReference.list_documents", "CollectionReference.ListDocuments"),
    Traced(
        f"{_FS}.async_collection",
        "AsyncCollectionReference.list_documents",
        "CollectionReference.ListDocuments",
        shape="lazy",
    ),
    # Query.get and AggregationQuery.get are implemented with stream(), so
    # wrapping stream() covers both and produces one span either way.
    *_sync_and_async("query", "Query", "stream", "Query.Get", shape="lazy", doc_count=True),
    *_sync_and_async("aggregation", "AggregationQuery", "stream", "AggregationQuery.Get", shape="lazy"),
    *_sync_and_async("batch", "WriteBatch", "commit", "Batch.Commit"),
    Traced(f"{_FS}.transaction", "_Transactional.__call__", "Transaction.Run", shape="transaction"),
    Traced(f"{_FS}.async_transaction", "_AsyncTransactional.__call__", "Transaction.Run", shape="transaction"),
    Traced(f"{_FS}.transaction", "_Transactional._pre_commit", "", shape="transaction_attempt"),
    Traced(f"{_FS}.async_transaction", "_AsyncTransactional._pre_commit", "", shape="transaction_attempt"),
)

RPCS: tuple[Rpc, ...] = (
    Rpc("batch_get_documents", "BatchGetDocuments", stream=True),
    Rpc("run_query", "RunQuery", stream=True),
    Rpc("run_aggregation_query", "RunAggregationQuery", stream=True),
    Rpc("commit", "Commit"),
    Rpc("begin_transaction", "BeginTransaction"),
    Rpc("rollback", "Rollback"),
    Rpc("list_documents", "ListDocuments"),
    Rpc("list_collection_ids", "ListCollectionIds"),
    Rpc("partition_query", "PartitionQuery"),
    Rpc("batch_write", "BatchWrite"),
)


def instrument(recorder: Recorder) -> None:
    for op in OPERATIONS:
        wrap_function_wrapper(op.module, op.method, _operation_wrapper(recorder, op))
    for rpc in RPCS:
        for module, method in rpc.targets():
            wrap_function_wrapper(module, method, _rpc_wrapper(recorder, rpc))


def uninstrument() -> None:
    for op in OPERATIONS:
        unwrap(getattr(importlib.import_module(op.module), op.owner), op.attribute)
    for rpc in RPCS:
        for module, method in rpc.targets():
            owner, attr = method.split(".")
            unwrap(getattr(importlib.import_module(module), owner), attr)


# --- operation spans ---------------------------------------------------------


def _operation_wrapper(recorder: Recorder, op: Traced) -> Callable[..., Any]:
    if op.shape == "transaction":
        return _transaction_wrapper(recorder, op)
    if op.shape == "transaction_attempt":
        return _attempt_wrapper()
    if op.shape == "lazy":
        return _lazy_wrapper(recorder, op)

    def attributes(instance: Any) -> dict[str, AttributeValue]:
        return recorder.attributes(op.span_name, Target.of_client(instance._client), _extra(recorder, instance))

    def run_hooks_and_call(span: Span, wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        _call_hook(recorder.request_hook, span, instance, args, kwargs)
        return wrapped(*args, **kwargs)

    def sync_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if not is_instrumentation_enabled():
            return wrapped(*args, **kwargs)
        with recorder.operation(op.span_name, attributes(instance)) as span:
            result = run_hooks_and_call(span, wrapped, instance, args, kwargs)
            _call_hook(recorder.response_hook, span, instance, result)
            return result

    async def async_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if not is_instrumentation_enabled():
            return await wrapped(*args, **kwargs)
        with recorder.operation(op.span_name, attributes(instance)) as span:
            result = await run_hooks_and_call(span, wrapped, instance, args, kwargs)
            _call_hook(recorder.response_hook, span, instance, result)
            return result

    return _pick(op, sync_wrapper, async_wrapper)


def _lazy_wrapper(recorder: Recorder, op: Traced) -> Callable[..., Any]:
    def wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        results = wrapped(*args, **kwargs)
        if not is_instrumentation_enabled():
            return results

        def start() -> Span:
            attributes = recorder.attributes(
                op.span_name, Target.of_client(instance._client), _extra(recorder, instance)
            )
            span = recorder.start_span(op.span_name, SpanKind.INTERNAL, attributes)
            _call_hook(recorder.request_hook, span, instance, args, kwargs)
            return span

        def finish(span: Span, count: int) -> None:
            if op.doc_count and span.is_recording():
                span.set_attribute("gcp.firestore.doc_count", count)
            _call_hook(recorder.response_hook, span, instance, None)

        return _rewrap_lazy(results, start, finish)

    return wrapper


def _rewrap_lazy(results: Any, start: Callable[[], Span], finish: Callable[[Span, int], None]) -> Any:
    """Put a span around lazy results, keeping the type Firestore returned.

    ``StreamGenerator`` and ``AsyncStreamGenerator`` carry explain metrics,
    so the span goes around the generator inside them and a new wrapper of
    the same type is returned.
    """
    from google.cloud.firestore_v1.async_stream_generator import AsyncStreamGenerator
    from google.cloud.firestore_v1.stream_generator import StreamGenerator

    if isinstance(results, StreamGenerator):
        return StreamGenerator(lazy_span(start, results._generator, finish), results._explain_options)
    if isinstance(results, AsyncStreamGenerator):
        return AsyncStreamGenerator(lazy_span_async(start, results._generator, finish), results._explain_options)
    if inspect.isasyncgen(results):
        return lazy_span_async(start, results, finish)
    if inspect.isgenerator(results):
        return lazy_span(start, results, finish)
    return results


def _transaction_wrapper(recorder: Recorder, op: Traced) -> Callable[..., Any]:
    def attributes(transaction: Any) -> dict[str, AttributeValue]:
        extra: dict[str, AttributeValue] = {
            "gcp.firestore.transaction_type": "READ_ONLY" if transaction._read_only else "READ_WRITE",
            "gcp.firestore.attempts_allowed": transaction._max_attempts,
        }
        return recorder.attributes(op.span_name, Target.of_client(transaction._client), extra)

    def sync_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if not is_instrumentation_enabled():
            return wrapped(*args, **kwargs)
        with recorder.operation(op.span_name, attributes(args[0])):
            return wrapped(*args, **kwargs)

    async def async_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if not is_instrumentation_enabled():
            return await wrapped(*args, **kwargs)
        with recorder.operation(op.span_name, attributes(args[0])):
            return await wrapped(*args, **kwargs)

    return _pick(op, sync_wrapper, async_wrapper)


def _attempt_wrapper() -> Callable[..., Any]:
    """Each attempt calls ``_pre_commit``; every one after the first is a retry."""

    def note_retry(instance: Any) -> None:
        if instance.retry_id is not None and is_instrumentation_enabled():
            trace.get_current_span().add_event("Initiate transaction retry")

    def wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        note_retry(instance)
        return wrapped(*args, **kwargs)

    return wrapper


def _extra(recorder: Recorder, instance: Any) -> dict[str, AttributeValue]:
    extra: dict[str, AttributeValue] = {}
    collection = _collection_name(instance)
    if collection:
        extra["db.collection.name"] = collection
    if recorder.record_document_paths and _is_document(instance):
        extra["gcp.firestore.document_path"] = instance.path
    return extra


def _collection_name(instance: Any) -> str | None:
    """The collection ID, not its path.

    Paths contain document IDs, which are high-cardinality and may be personal data.
    """
    if _is_document(instance):
        path = instance._path
        return path[-2] if len(path) >= 2 else None
    nested = getattr(instance, "_nested_query", None)  # aggregation queries
    if nested is not None:
        instance = nested
    parent = getattr(instance, "_parent", None)  # queries
    if parent is not None:
        return getattr(parent, "id", None)
    if hasattr(instance, "_path") and hasattr(instance, "id"):  # collections
        return instance.id
    return None


def _is_document(instance: Any) -> bool:
    return type(instance).__name__ in ("DocumentReference", "AsyncDocumentReference")


# --- RPC spans ---------------------------------------------------------------


def _rpc_wrapper(recorder: Recorder, rpc: Rpc) -> Callable[..., Any]:
    def attributes(instance: Any, args: Any, kwargs: Any) -> dict[str, AttributeValue]:
        request = kwargs.get("request", args[0] if args else None)
        return recorder.attributes(rpc.span_name, Target.of_request(instance, request))

    def tracker(instance: Any, args: Any, kwargs: Any) -> tuple[StreamTracker, Span]:
        if recorder.rpc_spans == "event":
            span = trace.get_current_span()
            return EventTracker(span, rpc.span_name), span
        span = recorder.start_span(rpc.span_name, SpanKind.CLIENT, attributes(instance, args, kwargs))
        return SpanTracker(span), span

    def stream_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if not is_instrumentation_enabled():
            return wrapped(*args, **kwargs)
        t, span = tracker(instance, args, kwargs)
        # The call itself starts the RPC; make the span current for it so
        # gRPC-level instrumentation nests underneath.
        token = context_api.attach(trace.set_span_in_context(span))
        try:
            result = wrapped(*args, **kwargs)
        except Exception as exc:
            t.end(exc)
            raise
        finally:
            context_api.detach(token)
        if inspect.isawaitable(result):
            return PendingAsyncStream(result, t)
        return TrackedStream(result, t)

    def unary_sync(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if not is_instrumentation_enabled():
            return wrapped(*args, **kwargs)
        if recorder.rpc_spans == "event":
            return _unary_as_events(rpc, lambda: wrapped(*args, **kwargs))
        with recorder.tracer.start_as_current_span(
            rpc.span_name,
            kind=SpanKind.CLIENT,
            attributes=attributes(instance, args, kwargs),
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            try:
                return wrapped(*args, **kwargs)
            except Exception as exc:
                record_error(span, exc)
                raise

    async def unary_async(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if not is_instrumentation_enabled():
            return await wrapped(*args, **kwargs)
        if recorder.rpc_spans == "event":
            span = trace.get_current_span()
            span.add_event(f"Firestore.{rpc.span_name}: Start")
            result = await wrapped(*args, **kwargs)
            span.add_event(f"Firestore.{rpc.span_name}: Completed")
            return result
        with recorder.tracer.start_as_current_span(
            rpc.span_name,
            kind=SpanKind.CLIENT,
            attributes=attributes(instance, args, kwargs),
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            try:
                return await wrapped(*args, **kwargs)
            except Exception as exc:
                record_error(span, exc)
                raise

    if rpc.stream:
        return stream_wrapper

    def dispatch(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if inspect.iscoroutinefunction(wrapped):
            return unary_async(wrapped, instance, args, kwargs)
        return unary_sync(wrapped, instance, args, kwargs)

    return dispatch


def _unary_as_events(rpc: Rpc, call: Callable[[], Any]) -> Any:
    span = trace.get_current_span()
    span.add_event(f"Firestore.{rpc.span_name}: Start")
    result = call()
    span.add_event(f"Firestore.{rpc.span_name}: Completed")
    return result


# --- helpers -----------------------------------------------------------------


def _pick(op: Traced, sync_wrapper: Callable[..., Any], async_wrapper: Callable[..., Any]) -> Callable[..., Any]:
    """Choose the wrapper by inspecting the method being wrapped."""
    owner = getattr(importlib.import_module(op.module), op.owner)
    method = inspect.getattr_static(owner, op.attribute)
    return async_wrapper if inspect.iscoroutinefunction(method) else sync_wrapper


def _call_hook(hook: Callable[..., None] | None, *args: Any) -> None:
    """User hooks must never break the application."""
    if hook is None:
        return
    try:
        hook(*args)
    except Exception:
        _logger.exception("Firestore instrumentation hook %r failed", hook)


__all__ = ["OPERATIONS", "RPCS", "Rpc", "Traced", "instrument", "uninstrument"]
