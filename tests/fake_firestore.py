"""A real ``firestore.Client`` and ``firestore.AsyncClient`` wired to in-memory GAPIC transports.

Everything above the transport is the real library: the public API classes,
their delegation, and the generated ``FirestoreClient`` / ``FirestoreAsyncClient``.
Only the wire is fake, so these tests see the same call paths as production
code without an emulator. The emulator suite under ``tests/integration`` covers
the wire.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncIterator, Callable, Iterator
from typing import Any

from google.auth.credentials import AnonymousCredentials
from google.cloud import firestore
from google.cloud.firestore_v1.services.firestore.async_client import FirestoreAsyncClient
from google.cloud.firestore_v1.services.firestore.client import FirestoreClient
from google.cloud.firestore_v1.services.firestore.transports.base import (
    FirestoreTransport,
)
from google.cloud.firestore_v1.types import aggregation_result, document, query, query_profile, write
from google.cloud.firestore_v1.types import firestore as fs
from google.protobuf import timestamp_pb2
from google.rpc import status_pb2

PROJECT = "demo-project"
DATABASE = "(default)"

_STREAMING_RPCS = frozenset({"batch_get_documents", "run_query", "run_aggregation_query", "execute_pipeline"})


class FakeTransport(FirestoreTransport):
    """Answers RPCs from Python callables instead of a network.

    The generated client looks RPCs up as
    ``transport._wrapped_methods[transport.<rpc_name>]``, so each RPC name
    maps to itself as a key and to a handler as the value.
    """

    def __init__(self, handlers: dict[str, Callable[[Any], Any]], *, is_async: bool = False) -> None:
        self._host = "firestore.googleapis.com:443"
        self._credentials = AnonymousCredentials()
        self._rpc_names = frozenset(handlers)
        wrapper = _async_handler if is_async else _sync_handler
        self._wrapped_methods = {name: wrapper(name, handler) for name, handler in handlers.items()}

    def __getattribute__(self, name: str) -> Any:
        if not name.startswith("_") and name in object.__getattribute__(self, "_rpc_names"):
            return name
        return object.__getattribute__(self, name)

    @property
    def kind(self) -> str:
        return "fake-async" if self._wrapped_methods else "fake"


def _sync_handler(_name: str, handler: Callable[[Any], Any]) -> Callable[..., Any]:
    def call(request: Any, **_options: Any) -> Any:
        return handler(request)

    return call


def _async_handler(name: str, handler: Callable[[Any], Any]) -> Callable[..., Any]:
    if name in _STREAMING_RPCS:

        async def call_stream(request: Any, **_options: Any) -> AsyncIterator[Any]:
            sync_iter = handler(request)

            async def _gen() -> AsyncIterator[Any]:
                await asyncio.sleep(0)
                for item in sync_iter:
                    yield item

            return _gen()

        return call_stream

    async def call_unary(request: Any, **_options: Any) -> Any:
        await asyncio.sleep(0)
        return handler(request)

    return call_unary


def _now() -> timestamp_pb2.Timestamp:
    ts = timestamp_pb2.Timestamp()
    ts.GetCurrentTime()
    return ts


class FakeFirestore:
    """A tiny document store behind fake sync and async transports.

    ``fail_next`` makes the next call of the named RPC raise, to exercise
    error paths. ``rpc_observers`` are called inside RPC handlers so tests can
    inspect the active span at wire level.
    """

    def __init__(self) -> None:
        self.documents: dict[str, dict[str, Any]] = {}
        self.calls: list[str] = []
        self.fail_next: dict[str, BaseException] = {}
        self.rpc_observers: list[Callable[[str], None]] = []
        self.on_rpc: Callable[[str, bool], None] | None = None
        self._lock = threading.Lock()

        handlers: dict[str, Callable[[Any], Any]] = {
            "batch_get_documents": self._batch_get_documents,
            "run_query": self._run_query,
            "run_aggregation_query": self._run_aggregation_query,
            "list_documents": self._list_documents,
            "list_collection_ids": self._list_collection_ids,
            "commit": self._commit,
            "begin_transaction": self._begin_transaction,
            "rollback": self._rollback,
            "batch_write": self._batch_write,
            "partition_query": self._partition_query,
            "execute_pipeline": self._execute_pipeline,
        }

        self.client = firestore.Client(project=PROJECT, credentials=AnonymousCredentials(), database=DATABASE)
        # The unit tests never talk to an emulator, even when one is configured.
        self.client._emulator_host = None
        self.client._firestore_api_internal = FirestoreClient(transport=FakeTransport(handlers))

        self.async_client = firestore.AsyncClient(
            project=PROJECT, credentials=AnonymousCredentials(), database=DATABASE
        )
        self.async_client._emulator_host = None
        self.async_client._firestore_api_internal = FirestoreAsyncClient(
            transport=FakeTransport(handlers, is_async=True)
        )

    def seed(self, path: str, data: dict[str, Any]) -> None:
        self.documents[self._name(path)] = data

    def _name(self, path: str) -> str:
        return f"projects/{PROJECT}/databases/{DATABASE}/documents/{path}"

    def _record(self, rpc: str) -> None:
        with self._lock:
            self.calls.append(rpc)
            observers = list(self.rpc_observers)
            error = self.fail_next.pop(rpc, None)
            on_rpc = self.on_rpc
        for observer in observers:
            observer(rpc)
        if on_rpc is not None:
            on_rpc(rpc, error is not None)
        if error is not None:
            raise error

    def _doc(self, name: str) -> document.Document:
        ts = _now()
        fields = {k: _value(v) for k, v in self.documents[name].items()}
        return document.Document(name=name, fields=fields, create_time=ts, update_time=ts)

    def _batch_get_documents(self, request: Any) -> Iterator[fs.BatchGetDocumentsResponse]:
        self._record("BatchGetDocuments")
        for name in request.documents:
            if name in self.documents:
                yield fs.BatchGetDocumentsResponse(found=self._doc(name), read_time=_now())
            else:
                yield fs.BatchGetDocumentsResponse(missing=name, read_time=_now())

    def _run_query(self, request: Any) -> Iterator[fs.RunQueryResponse]:
        self._record("RunQuery")
        has_explain = "explain_options" in request
        explain = request.explain_options if has_explain else None
        analyze = bool(explain and explain.analyze)
        plan_only = has_explain and not analyze
        collection = request.structured_query.from_[0].collection_id
        prefix = f"{request.parent}/{collection}/"
        if not plan_only:
            for name in sorted(self.documents):
                if name.startswith(prefix) and "/" not in name[len(prefix) :]:
                    yield fs.RunQueryResponse(document=self._doc(name), read_time=_now())
        if has_explain:
            plan_summary = query_profile.PlanSummary()
            plan_summary.indexes_used.append({"query_scope": "Collection"})
            yield fs.RunQueryResponse(explain_metrics=query_profile.ExplainMetrics(plan_summary=plan_summary))

    def _run_aggregation_query(self, request: Any) -> Iterator[fs.RunAggregationQueryResponse]:
        self._record("RunAggregationQuery")
        result = aggregation_result.AggregationResult(
            aggregate_fields={"field_1": document.Value(integer_value=len(self.documents))}
        )
        yield fs.RunAggregationQueryResponse(result=result, read_time=_now())

    def _list_documents(self, request: Any) -> fs.ListDocumentsResponse:
        self._record("ListDocuments")
        prefix = f"{request.parent}/{request.collection_id}/"
        docs = [
            self._doc(name)
            for name in sorted(self.documents)
            if name.startswith(prefix) and "/" not in name[len(prefix) :]
        ]
        return fs.ListDocumentsResponse(documents=docs)

    def _list_collection_ids(self, request: Any) -> fs.ListCollectionIdsResponse:
        self._record("ListCollectionIds")
        prefix = f"{request.parent}/"
        ids = sorted({name[len(prefix) :].split("/", 1)[0] for name in self.documents if name.startswith(prefix)})
        return fs.ListCollectionIdsResponse(collection_ids=ids)

    def _commit(self, request: Any) -> fs.CommitResponse:
        self._record("Commit")
        writes = request.writes
        for w in writes:
            if w.update.name:
                self.documents[w.update.name] = {k: True for k in w.update.fields}
            elif w.delete:
                self.documents.pop(w.delete, None)
        return fs.CommitResponse(
            write_results=[write.WriteResult(update_time=_now()) for _ in writes],
            commit_time=_now(),
        )

    def _begin_transaction(self, request: Any) -> fs.BeginTransactionResponse:
        self._record("BeginTransaction")
        return fs.BeginTransactionResponse(transaction=b"tx-1")

    def _rollback(self, request: Any) -> None:
        self._record("Rollback")

    def _batch_write(self, request: Any) -> fs.BatchWriteResponse:
        self._record("BatchWrite")
        for w in request.writes:
            if w.update.name:
                self.documents[w.update.name] = {k: True for k in w.update.fields}
        return fs.BatchWriteResponse(
            write_results=[write.WriteResult(update_time=_now()) for _ in request.writes],
            status=[status_pb2.Status(code=0) for _ in request.writes],
        )

    def _partition_query(self, request: Any) -> fs.PartitionQueryResponse:
        """Splits the collection group at every document after the first."""
        self._record("PartitionQuery")
        names = sorted(self.documents)[1 : request.partition_count]
        cursors = [query.Cursor(values=[document.Value(reference_value=name)]) for name in names]
        return fs.PartitionQueryResponse(partitions=cursors)

    def _execute_pipeline(self, request: Any) -> Iterator[Any]:
        """Returns every stored document, whatever the pipeline asks for."""
        self._record("ExecutePipeline")
        docs = [self._doc(name) for name in sorted(self.documents)]
        yield fs.ExecutePipelineResponse(results=docs, execution_time=_now())


def _value(v: Any) -> document.Value:
    if isinstance(v, bool):
        return document.Value(boolean_value=v)
    if isinstance(v, int):
        return document.Value(integer_value=v)
    return document.Value(string_value=str(v))
