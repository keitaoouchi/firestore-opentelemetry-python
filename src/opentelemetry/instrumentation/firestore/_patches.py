"""What gets wrapped, declared as data, and the wrappers that do it.

``OPERATIONS`` and ``RPCS`` are the single source of truth: ``instrument``
wraps every entry, ``uninstrument`` unwraps every entry, and the contract
tests check that every entry still exists upstream.
"""

from __future__ import annotations

import importlib
import importlib.metadata
import inspect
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
    RPC_ONLY,
    FinishSpan,
    StartSpan,
    StreamTracker,
    TrackedAsyncStream,
    TrackedStream,
    _RpcOnly,
    in_lazy_operation,
    lazy_span,
    lazy_span_async,
    register_tracker,
)

_FS = "google.cloud.firestore_v1"
_GAPIC = f"{_FS}.services.firestore"

Shape = Literal["call", "lazy", "transaction"]

_WRAPPED: list[tuple[type[Any], str, Any]] = []
_ACTIVE_GENS: list[list[bool]] = []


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
    # Only operations that both the Java and Node.js clients name get a span,
    # so one dashboard covers every language. BulkWriter, vector queries and
    # pipelines keep their RPC spans.
    *_sync_and_async("query", "CollectionGroup", "get_partitions", "PartitionQuery", shape="lazy"),
    # @transactional commits and, on failure, rolls back through these.
    *_sync_and_async("transaction", "Transaction", "_commit", "Transaction.Commit"),
    *_sync_and_async("transaction", "Transaction", "_rollback", "Transaction.Rollback"),
    Traced(f"{_FS}.transaction", "_Transactional.__call__", "Transaction.Run", shape="transaction"),
    Traced(f"{_FS}.async_transaction", "_AsyncTransactional.__call__", "Transaction.Run", shape="transaction"),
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


def _wrap_tracked(module_name: str, method_path: str, wrapper: Callable[..., Any]) -> None:
    owner_name, attr = method_path.split(".")
    owner = getattr(importlib.import_module(module_name), owner_name)
    wrap_function_wrapper(owner, attr, wrapper)
    _WRAPPED.append((owner, attr, inspect.getattr_static(owner, attr)))


def instrument(recorder: Recorder) -> None:
    if _WRAPPED:
        return
    gen = [True]
    _ACTIVE_GENS.append(gen)
    try:
        for op in filter(available, OPERATIONS):
            _wrap_tracked(op.module, op.method, _operation_wrapper(recorder, op, gen))
        for rpc in filter(available, RPCS):
            for module, method in rpc.targets():
                is_async = method.startswith("FirestoreAsyncClient.")
                _wrap_tracked(module, method, _rpc_wrapper(recorder, rpc, gen, is_async=is_async))
    except BaseException:
        uninstrument()
        raise


def uninstrument() -> None:
    while _ACTIVE_GENS:
        _ACTIVE_GENS.pop()[0] = False
    while _WRAPPED:
        owner, attr, wrapped_obj = _WRAPPED.pop()
        try:
            current = inspect.getattr_static(owner, attr)
        except AttributeError:
            continue
        if current is wrapped_obj:
            unwrap(owner, attr)


# --- operation spans ---------------------------------------------------------


def _operation_wrapper(recorder: Recorder, op: Traced, gen: list[bool]) -> Callable[..., Any]:
    if op.shape == "lazy":
        return _lazy_wrapper(recorder, op, gen)
    span_name = _span_namer(op)

    def attributes(
        name: str, instance: Any, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> dict[str, AttributeValue]:
        if op.shape == "transaction":
            tx = kwargs.get("transaction", args[0] if args else None)
            client = _client_of(tx) if tx is not None else None
            return recorder.attributes(
                name, Target.of_client(client) if client is not None else Target(None, None, None)
            )
        return recorder.attributes(name, Target.of_client(_client_of(instance)), _extra(recorder, instance))

    def finish(span: Span, name: str, result: Any) -> None:
        if name == "Transaction.Get.Document" and result is not None:
            span.set_attribute("gcp.firestore.doc_count", 1)

    def sync_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        name = span_name(args, kwargs)
        if not gen[0] or not name or not is_instrumentation_enabled():
            return wrapped(*args, **kwargs)
        with recorder.operation(name, attributes(name, instance, args, kwargs)) as span:
            result = wrapped(*args, **kwargs)
            finish(span, name, result)
            return result

    async def async_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        name = span_name(args, kwargs)
        if not gen[0] or not name or not is_instrumentation_enabled():
            return await wrapped(*args, **kwargs)
        with recorder.operation(name, attributes(name, instance, args, kwargs)) as span:
            result = await wrapped(*args, **kwargs)
            finish(span, name, result)
            return result

    return _pick(op, sync_wrapper, async_wrapper)


def _lazy_wrapper(recorder: Recorder, op: Traced, gen: list[bool]) -> Callable[..., Any]:
    span_name = _span_namer(op)

    def wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        results = wrapped(*args, **kwargs)
        name = span_name(args, kwargs)
        if not gen[0] or not is_instrumentation_enabled():
            return results

        target = kwargs.get("ref_or_query", args[0] if args else None)
        receiver = target if op.by_target and target is not None else instance
        should_count = op.doc_count and not _is_aggregation(receiver)

        def start() -> Span | _RpcOnly | None:
            if not gen[0] or not is_instrumentation_enabled() or in_lazy_operation():
                return None
            if not name:
                return RPC_ONLY
            attributes = recorder.attributes(name, Target.of_client(_client_of(receiver)), _extra(recorder, receiver))
            return recorder.start_span(name, SpanKind.INTERNAL, attributes)

        def finish(span: Span, count: int) -> None:
            if should_count and span.is_recording():
                span.set_attribute("gcp.firestore.doc_count", count)

        if inspect.iscoroutine(results):  # e.g. AsyncTransaction.get
            return _rewrap_awaited(results, start, finish)
        return _rewrap_lazy(results, start, finish)

    return wrapper


async def _rewrap_awaited(results: Any, start: StartSpan, finish: FinishSpan) -> Any:
    return _rewrap_lazy(await results, start, finish)


@cache
def _traced_stream_classes() -> tuple[type[Any], type[Any]]:
    from google.cloud.firestore_v1.async_stream_generator import AsyncStreamGenerator  # noqa: PLC0415
    from google.cloud.firestore_v1.stream_generator import StreamGenerator  # noqa: PLC0415

    class _TracedStreamGenerator(StreamGenerator[Any]):
        def __init__(
            self,
            inner: StreamGenerator[Any],
            start: StartSpan,
            finish: FinishSpan,
        ) -> None:
            super().__init__(lazy_span(start, inner, finish), inner.explain_options)

    _TracedStreamGenerator.__name__ = StreamGenerator.__name__
    _TracedStreamGenerator.__qualname__ = StreamGenerator.__qualname__

    class _TracedAsyncStreamGenerator(AsyncStreamGenerator[Any]):
        def __init__(
            self,
            inner: AsyncStreamGenerator[Any],
            start: StartSpan,
            finish: FinishSpan,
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


def _rewrap_lazy(results: Any, start: StartSpan, finish: FinishSpan) -> Any:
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
    sig = inspect.signature(inspect.getattr_static(owner, op.attribute))

    def name(args: tuple[Any, ...], kwargs: dict[str, Any]) -> str:
        if "transaction" in kwargs:
            transaction = kwargs["transaction"]
        else:
            try:
                bound = sig.bind_partial(None, *args, **kwargs)
            except TypeError:
                transaction = None
            else:
                transaction = bound.arguments.get("transaction")
        return op.in_transaction if transaction is not None else op.span_name

    return name


def _client_of(instance: Any) -> Any:
    """The handwritten client behind a reference, query or batch; a client is its own."""
    return getattr(instance, "_client", instance)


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
        parent = getattr(instance, "parent", None)
        if parent is not None and hasattr(parent, "id"):
            return parent.id
        path = getattr(instance, "_path", ())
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


@cache
def _base_types() -> tuple[type[Any], type[Any]]:
    from google.cloud.firestore_v1.base_aggregation import BaseAggregationQuery  # noqa: PLC0415
    from google.cloud.firestore_v1.base_document import BaseDocumentReference  # noqa: PLC0415

    return BaseDocumentReference, BaseAggregationQuery


def _is_document(instance: Any) -> bool:
    doc_cls, _ = _base_types()
    return isinstance(instance, doc_cls)


def _is_aggregation(instance: Any) -> bool:
    _, agg_cls = _base_types()
    return isinstance(instance, agg_cls)


# --- RPC spans ---------------------------------------------------------------


def _rpc_wrapper(recorder: Recorder, rpc: Rpc, gen: list[bool], *, is_async: bool) -> Callable[..., Any]:
    def target_of(instance: Any, args: Any, kwargs: Any) -> Target:
        request = kwargs.get("request", args[0] if args else kwargs)
        return Target.of_request(instance, request)

    def attributes(instance: Any, args: Any, kwargs: Any) -> dict[str, AttributeValue]:
        return recorder.attributes(rpc.span_name, target_of(instance, args, kwargs))

    def sync_stream_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if not gen[0] or not is_instrumentation_enabled():
            return wrapped(*args, **kwargs)
        span = recorder.start_span(rpc.span_name, SpanKind.CLIENT, attributes(instance, args, kwargs))
        tracker = StreamTracker(span)
        register_tracker(tracker)
        token = context_api.attach(trace.set_span_in_context(span))
        try:
            result = wrapped(*args, **kwargs)
        except BaseException as exc:
            tracker.end(exc, aborted=not isinstance(exc, Exception))
            raise
        finally:
            context_api.detach(token)
        return TrackedStream(result, tracker)

    def async_stream_wrapper(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if not gen[0] or not is_instrumentation_enabled():
            return wrapped(*args, **kwargs)
        # Snapshot target and call wrapped synchronously so GAPIC request validation
        # and dict snapshotting occur at call time (I8), then wrap the returned awaitable.
        target = target_of(instance, args, kwargs)
        awaitable = wrapped(*args, **kwargs)
        if not inspect.isawaitable(awaitable):
            return awaitable

        async def _resolve() -> Any:
            if not gen[0] or not is_instrumentation_enabled():
                return await awaitable
            span = recorder.start_span(rpc.span_name, SpanKind.CLIENT, recorder.attributes(rpc.span_name, target))
            tracker = StreamTracker(span)
            register_tracker(tracker)
            token = context_api.attach(trace.set_span_in_context(span))
            try:
                result = await awaitable
            except BaseException as exc:
                tracker.end(exc, aborted=not isinstance(exc, Exception))
                raise
            finally:
                context_api.detach(token)
            return TrackedAsyncStream(result, tracker)

        return _resolve()

    def unary_sync(wrapped: Any, instance: Any, args: Any, kwargs: Any) -> Any:
        if not gen[0] or not is_instrumentation_enabled():
            return wrapped(*args, **kwargs)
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
        if not gen[0] or not is_instrumentation_enabled():
            return await wrapped(*args, **kwargs)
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
        return async_stream_wrapper if is_async else sync_stream_wrapper
    return unary_async if is_async else unary_sync


# --- helpers -----------------------------------------------------------------


def _pick(op: Traced, sync_wrapper: Callable[..., Any], async_wrapper: Callable[..., Any]) -> Callable[..., Any]:
    """Choose the wrapper by inspecting the method being wrapped."""
    owner = getattr(importlib.import_module(op.module), op.owner)
    method = inspect.getattr_static(owner, op.attribute)
    return async_wrapper if inspect.iscoroutinefunction(method) else sync_wrapper


__all__ = ["OPERATIONS", "RPCS", "Rpc", "Traced", "instrument", "uninstrument"]
