"""What gets wrapped, declared as data, and the wrappers that do it.

``OPERATIONS`` and ``RPCS`` are the single source of truth: ``instrument``
wraps every entry, ``uninstrument`` unwraps every entry, and the contract
tests check that every entry still exists upstream.
"""

from __future__ import annotations

import importlib
import importlib.metadata
import inspect
import logging
from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from typing import Any, Literal

from opentelemetry.instrumentation.utils import is_instrumentation_enabled, unwrap
from opentelemetry.trace import Span, SpanKind
from opentelemetry.util.types import AttributeValue
from packaging.version import Version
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
    in_lazy_operation,
    lazy_span,
    lazy_span_async,
    register_tracker,
)

_logger = logging.getLogger(__name__)

_FS = "google.cloud.firestore_v1"
_GAPIC = f"{_FS}.services.firestore"

Shape = Literal["call", "lazy", "transaction", "transaction_attempt", "bulk_capture", "bulk_handoff", "bulk_commit"]

_BULK_OPERATIONS = (
    "BulkWriterCreateOperation",
    "BulkWriterSetOperation",
    "BulkWriterUpdateOperation",
    "BulkWriterDeleteOperation",
)


@dataclass(frozen=True)
class Traced:
    """A public method that gets an operation span."""

    module: str
    method: str  # "Class.method", as wrapt expects
    span_name: str
    shape: Shape = "call"  # "lazy": returns results that run when iterated
    doc_count: bool = False
    # Span name when called with a ``transaction`` argument, as in the Java
    # and Node.js clients. An empty ``span_name`` traces only that case.
    in_transaction: str = ""
    # Transaction.get takes a document or a query; name the span after it.
    by_target: bool = False
    # First google-cloud-firestore release that has this method; older
    # releases are left alone.
    since: str = ""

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
    since: str = ""  # as in Traced

    def targets(self) -> tuple[tuple[str, str], ...]:
        return (
            (f"{_GAPIC}.client", f"FirestoreClient.{self.method}"),
            (f"{_GAPIC}.async_client", f"FirestoreAsyncClient.{self.method}"),
        )


@cache
def _firestore_version() -> Version:
    return Version(importlib.metadata.version("google-cloud-firestore"))


def available(entry: Traced | Rpc) -> bool:
    """Whether the installed google-cloud-firestore has this method."""
    return not entry.since or _firestore_version() >= Version(entry.since)


def _sync_and_async(module: str, owner: str, attr: str, span_name: str, **kw: Any) -> tuple[Traced, Traced]:
    return (
        Traced(f"{_FS}.{module}", f"{owner}.{attr}", span_name, **kw),
        Traced(f"{_FS}.async_{module}", f"Async{owner}.{attr}", span_name, **kw),
    )


OPERATIONS: tuple[Traced, ...] = (
    *_sync_and_async(
        "document", "DocumentReference", "get", "DocumentReference.Get", in_transaction="Transaction.Get.Document"
    ),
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
    *_sync_and_async(
        "query", "Query", "stream", "Query.Get", shape="lazy", doc_count=True, in_transaction="Transaction.Get.Query"
    ),
    *_sync_and_async(
        "aggregation",
        "AggregationQuery",
        "stream",
        "AggregationQuery.Get",
        shape="lazy",
        in_transaction="Transaction.Get.AggregationQuery",
    ),
    # Transaction.get delegates to get_all or stream, whose spans are then
    # skipped because they run inside this one (see _streams.in_lazy_operation).
    Traced(f"{_FS}.transaction", "Transaction.get", "", shape="lazy", doc_count=True, by_target=True),
    Traced(f"{_FS}.async_transaction", "AsyncTransaction.get", "", shape="lazy", doc_count=True, by_target=True),
    # Transaction.get_all(refs) is client.get_all(refs, transaction=...).
    # Outside a transaction get_all has no counterpart in the other clients,
    # so it keeps only its RPC span.
    *_sync_and_async(
        "client", "Client", "get_all", "", shape="lazy", doc_count=True, in_transaction="Transaction.Get.Documents"
    ),
    *_sync_and_async("batch", "WriteBatch", "commit", "Batch.Commit"),
    # BulkWriter sends batches from a thread pool. The context is captured
    # where each write is enqueued and restored around the batch's commit.
    *(Traced(f"{_FS}.bulk_writer", f"{cls}.__init__", "", shape="bulk_capture") for cls in _BULK_OPERATIONS),
    Traced(f"{_FS}.bulk_writer", "BulkWriter._send_batch", "", shape="bulk_handoff"),
    Traced(f"{_FS}.bulk_batch", "BulkWriteBatch.commit", "BulkWriter.Commit", shape="bulk_commit"),
    # Only operations that both the Java and Node.js clients name get a span,
    # so one dashboard covers every language. Vector queries (named by
    # neither) and pipelines (named by Java only) keep their RPC spans.
    *_sync_and_async("query", "CollectionGroup", "get_partitions", "PartitionQuery", shape="lazy"),
    # @transactional commits and, on failure, rolls back through these.
    *_sync_and_async("transaction", "Transaction", "_commit", "Transaction.Commit"),
    *_sync_and_async("transaction", "Transaction", "_rollback", "Transaction.Rollback"),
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
    Rpc("execute_pipeline", "ExecutePipeline", stream=True, since="2.22.0"),
)


def instrument(recorder: Recorder) -> None:
    for op in filter(available, OPERATIONS):
        wrap_function_wrapper(op.module, op.method, _operation_wrapper(recorder, op))
    for rpc in filter(available, RPCS):
        for module, method in rpc.targets():
            wrap_function_wrapper(module, method, _rpc_wrapper(recorder, rpc))


def uninstrument() -> None:
    for op in filter(available, OPERATIONS):
        unwrap(getattr(importlib.import_module(op.module), op.owner), op.attribute)
    for rpc in filter(available, RPCS):
        for module, method in rpc.targets():
            owner, attr = method.split(".")
            unwrap(getattr(importlib.import_module(module), owner), attr)


# --- operation spans ---------------------------------------------------------


def _operation_wrapper(recorder: Recorder, op: Traced) -> Callable[..., Any]:
    if op.shape == "transaction_attempt":
        return _attempt_wrapper()
    if op.shape == "lazy":
        return _lazy_wrapper(recorder, op)
    if op.shape.startswith("bulk_"):
        return _bulk_wrapper(recorder, op)
    span_name = _span_namer(op)

    def attributes(name: str, instance: Any, args: tuple[Any, ...]) -> dict[str, AttributeValue]:
        if op.shape == "transaction":
            tx = args[0]
            extra: dict[str, AttributeValue] = {
                "gcp.firestore.transaction_type": "READ_ONLY" if tx._read_only else "READ_WRITE",
                "gcp.firestore.attempts_allowed": tx._max_attempts,
            }
            return recorder.attributes(name, Target.of_client(tx._client), extra)
        return recorder.attributes(name, Target.of_client(_client_of(instance)), _extra(recorder, instance))

    def finish(span: Span, name: str, instance: Any, result: Any) -> None:
        if name == "Transaction.Get.Document" and result is not None:
            span.set_attribute("gcp.firestore.doc_count", 1)
        _call_hook(recorder.response_hook, span, instance, result)

    def sync_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        name = span_name(args, kwargs)
        if not name or not is_instrumentation_enabled():
            return wrapped(*args, **kwargs)
        with recorder.operation(name, attributes(name, instance, args)) as span:
            _call_hook(recorder.request_hook, span, instance, args, kwargs)
            result = wrapped(*args, **kwargs)
            finish(span, name, instance, result)
            return result

    async def async_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        name = span_name(args, kwargs)
        if not name or not is_instrumentation_enabled():
            return await wrapped(*args, **kwargs)
        with recorder.operation(name, attributes(name, instance, args)) as span:
            _call_hook(recorder.request_hook, span, instance, args, kwargs)
            result = await wrapped(*args, **kwargs)
            finish(span, name, instance, result)
            return result

    return _pick(op, sync_wrapper, async_wrapper)


def _lazy_wrapper(recorder: Recorder, op: Traced) -> Callable[..., Any]:
    span_name = _span_namer(op)

    def wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        results = wrapped(*args, **kwargs)
        name = span_name(args, kwargs)
        if not name or not is_instrumentation_enabled():
            return results

        target = kwargs.get("ref_or_query", args[0] if args else None)
        receiver = target if op.by_target and target is not None else instance
        should_count = op.doc_count and not _is_aggregation(receiver)

        def start() -> Span | None:
            if in_lazy_operation():
                return None  # delegated to by another lazy operation, which already has a span
            attributes = recorder.attributes(name, Target.of_client(_client_of(receiver)), _extra(recorder, receiver))
            span = recorder.start_span(name, SpanKind.INTERNAL, attributes)
            _call_hook(recorder.request_hook, span, instance, args, kwargs)
            return span

        def finish(span: Span, count: int) -> None:
            if should_count and span.is_recording():
                span.set_attribute("gcp.firestore.doc_count", count)
            _call_hook(recorder.response_hook, span, instance, None)

        if inspect.iscoroutine(results):  # e.g. AsyncTransaction.get
            return _rewrap_awaited(results, start, finish)
        return _rewrap_lazy(results, start, finish)

    return wrapper


async def _rewrap_awaited(results: Any, start: Callable[[], Span | None], finish: Callable[[Span, int], None]) -> Any:
    return _rewrap_lazy(await results, start, finish)


@cache
def _traced_stream_classes() -> tuple[type[Any], type[Any]]:
    from google.cloud.firestore_v1.async_stream_generator import AsyncStreamGenerator  # noqa: PLC0415
    from google.cloud.firestore_v1.stream_generator import StreamGenerator  # noqa: PLC0415

    class _TracedStreamGenerator(StreamGenerator[Any]):
        def __init__(
            self,
            inner: StreamGenerator[Any],
            start: Callable[[], Span | None],
            finish: Callable[[Span, int], None],
        ) -> None:
            super().__init__(lazy_span(start, inner, finish), inner.explain_options)

    _TracedStreamGenerator.__name__ = StreamGenerator.__name__
    _TracedStreamGenerator.__qualname__ = StreamGenerator.__qualname__

    class _TracedAsyncStreamGenerator(AsyncStreamGenerator[Any]):
        def __init__(
            self,
            inner: AsyncStreamGenerator[Any],
            start: Callable[[], Span | None],
            finish: Callable[[Span, int], None],
        ) -> None:
            self._inner = inner
            super().__init__(lazy_span_async(start, inner, finish), inner.explain_options)

        async def get_explain_metrics(self) -> Any:
            if self.explain_options is not None and self.explain_options.analyze is False:
                try:
                    await self.__anext__()
                except StopAsyncIteration:
                    pass
            return await self._inner.get_explain_metrics()

    _TracedAsyncStreamGenerator.__name__ = AsyncStreamGenerator.__name__
    _TracedAsyncStreamGenerator.__qualname__ = AsyncStreamGenerator.__qualname__
    return _TracedStreamGenerator, _TracedAsyncStreamGenerator


def _rewrap_lazy(results: Any, start: Callable[[], Span | None], finish: Callable[[Span, int], None]) -> Any:
    """Put a span around lazy results, preserving the public StreamGenerator types."""
    # Imported here, not at the top: this module must import without
    # google-cloud-firestore installed, so the instrumentor can report it missing.
    from google.cloud.firestore_v1.async_stream_generator import AsyncStreamGenerator  # noqa: PLC0415
    from google.cloud.firestore_v1.stream_generator import StreamGenerator  # noqa: PLC0415

    traced_sync, traced_async = _traced_stream_classes()
    if isinstance(results, StreamGenerator):
        return traced_sync(results, start, finish)
    if isinstance(results, AsyncStreamGenerator):
        return traced_async(results, start, finish)
    if inspect.isasyncgen(results):
        return lazy_span_async(start, results, finish)
    if inspect.isgenerator(results):
        return lazy_span(start, results, finish)
    return results


def _attempt_wrapper() -> Callable[..., Any]:
    """Each attempt calls ``_pre_commit``; every one after the first is a retry."""

    def note_retry(instance: Any) -> None:
        if instance.retry_id is not None and is_instrumentation_enabled():
            trace.get_current_span().add_event("Initiate transaction retry")

    def wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        note_retry(instance)
        return wrapped(*args, **kwargs)

    return wrapper


def _span_namer(op: Traced) -> Callable[[tuple[Any, ...], dict[str, Any]], str]:
    """Return a function that picks the span name from a call's arguments."""
    if op.by_target:

        def by_target(args: tuple[Any, ...], kwargs: dict[str, Any]) -> str:
            target = kwargs.get("ref_or_query", args[0] if args else None)
            if _is_document(target):
                return "Transaction.Get.Document"
            if _is_aggregation(target):
                return "Transaction.Get.AggregationQuery"
            return "Transaction.Get.Query"

        return by_target
    if not op.in_transaction:
        return lambda args, kwargs: op.span_name
    owner = getattr(importlib.import_module(op.module), op.owner)
    parameters = list(inspect.signature(inspect.getattr_static(owner, op.attribute)).parameters)[1:]  # drop self
    position = parameters.index("transaction")

    def name(args: tuple[Any, ...], kwargs: dict[str, Any]) -> str:
        transaction = kwargs.get("transaction", args[position] if len(args) > position else None)
        return op.in_transaction if transaction is not None else op.span_name

    return name


def _client_of(instance: Any) -> Any:
    """The handwritten client behind a reference, query or batch; a client is its own."""
    return getattr(instance, "_client", instance)


_BULK_CONTEXT = "_otel_context"
_BULK_CONTEXTS = "_otel_contexts"


def _bulk_wrapper(recorder: Recorder, op: Traced) -> Callable[..., Any]:
    if op.shape == "bulk_capture":

        def capture(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
            wrapped(*args, **kwargs)
            # Retries reuse the operation, so they keep the original context.
            setattr(instance, _BULK_CONTEXT, context_api.get_current())

        return capture

    if op.shape == "bulk_handoff":

        def handoff(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
            batch = kwargs.get("batch", args[0] if args else None)
            operations = kwargs.get("operations", args[1] if len(args) > 1 else ())
            contexts = [getattr(o, _BULK_CONTEXT) for o in operations if hasattr(o, _BULK_CONTEXT)]
            if batch is not None and contexts:
                setattr(batch, _BULK_CONTEXTS, contexts)
            return wrapped(*args, **kwargs)

        return handoff

    def commit(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        contexts = getattr(instance, _BULK_CONTEXTS, None)
        if not contexts:
            return wrapped(*args, **kwargs)
        # A batch can hold writes from several contexts. The first becomes the
        # parent, so the trace and use_attributes carry over to the worker
        # thread; the others are linked.
        token = context_api.attach(contexts[0])
        try:
            if not is_instrumentation_enabled():
                return wrapped(*args, **kwargs)
            parent = trace.get_current_span().get_span_context()
            links: list[trace.Link] = []
            seen = {parent.span_id}
            for ctx in contexts[1:]:
                sc = trace.get_current_span(ctx).get_span_context()
                if sc.is_valid and sc.span_id not in seen:
                    seen.add(sc.span_id)
                    links.append(trace.Link(sc))
            attributes = recorder.attributes(op.span_name, Target.of_client(instance._client))
            with recorder.operation(op.span_name, attributes, links=links) as span:
                _call_hook(recorder.request_hook, span, instance, args, kwargs)
                result = wrapped(*args, **kwargs)
                _call_hook(recorder.response_hook, span, instance, result)
                return result
        finally:
            context_api.detach(token)

    return commit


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


def _is_aggregation(instance: Any) -> bool:
    return any(cls.__name__ == "BaseAggregationQuery" for cls in type(instance).__mro__)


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
        register_tracker(t)
        # The call itself starts the RPC; make the span current for it so
        # gRPC-level instrumentation nests underneath.
        token = context_api.attach(trace.set_span_in_context(span))
        try:
            result = wrapped(*args, **kwargs)
        except BaseException as exc:
            t.end(exc, aborted=not isinstance(exc, Exception))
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
            span = _start_unary_event(rpc)
            result = wrapped(*args, **kwargs)
            _end_unary_event(span, rpc)
            return result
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
            span = _start_unary_event(rpc)
            result = await wrapped(*args, **kwargs)
            _end_unary_event(span, rpc)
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


def _start_unary_event(rpc: Rpc) -> Span:
    span = trace.get_current_span()
    span.add_event(f"Firestore.{rpc.span_name}: Start")
    return span


def _end_unary_event(span: Span, rpc: Rpc) -> None:
    span.add_event(f"Firestore.{rpc.span_name}: Completed")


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
