"""A real ``firestore.Client`` wired to an in-memory GAPIC transport.

Everything above the transport is the real library: the public API classes,
their delegation, and the generated ``FirestoreClient``. Only the wire is
fake, so these tests see the same call paths as production code without an
emulator. The emulator suite under ``tests/integration`` covers the wire.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

from google.auth.credentials import AnonymousCredentials
from google.cloud import firestore
from google.cloud.firestore_v1.services.firestore.client import FirestoreClient
from google.cloud.firestore_v1.services.firestore.transports.base import (
    FirestoreTransport,
)
from google.cloud.firestore_v1.types import aggregation_result, document, query, write
from google.cloud.firestore_v1.types import firestore as fs
from google.protobuf import timestamp_pb2
from google.rpc import status_pb2

PROJECT = "demo-project"
DATABASE = "(default)"


class FakeTransport(FirestoreTransport):
    """Answers RPCs from Python callables instead of a network.

    The generated client looks RPCs up as
    ``transport._wrapped_methods[transport.<rpc_name>]``, so each RPC name
    maps to itself as a key and to a handler as the value.
    """

    def __init__(self, handlers: dict[str, Callable[[Any], Any]]) -> None:
        self._host = "firestore.googleapis.com:443"
        self._credentials = AnonymousCredentials()
        self._rpc_names = frozenset(handlers)
        self._wrapped_methods = {name: _ignore_call_options(handler) for name, handler in handlers.items()}

    def __getattribute__(self, name: str) -> Any:
        if not name.startswith("_") and name in object.__getattribute__(self, "_rpc_names"):
            return name
        return object.__getattribute__(self, name)

    @property
    def kind(self) -> str:
        return "fake"


def _ignore_call_options(handler: Callable[[Any], Any]) -> Callable[..., Any]:
    def call(request: Any, **_options: Any) -> Any:
        return handler(request)

    return call


def _now() -> timestamp_pb2.Timestamp:
    ts = timestamp_pb2.Timestamp()
    ts.GetCurrentTime()
    return ts


class FakeFirestore:
    """A tiny document store behind the fake transport.

    ``fail_next`` makes the next call of the named RPC raise, to exercise
    error paths.
    """

    def __init__(self) -> None:
        self.documents: dict[str, dict[str, Any]] = {}
        self.calls: list[str] = []
        self.fail_next: dict[str, BaseException] = {}
        self.on_rpc: Callable[[str, bool], None] | None = None
        self.client = firestore.Client(project=PROJECT, credentials=AnonymousCredentials(), database=DATABASE)
        # The unit tests never talk to an emulator, even when one is configured.
        self.client._emulator_host = None
        transport = FakeTransport(
            {
                "batch_get_documents": self._batch_get_documents,
                "run_query": self._run_query,
                "run_aggregation_query": self._run_aggregation_query,
                "commit": self._commit,
                "begin_transaction": self._begin_transaction,
                "rollback": self._rollback,
                "batch_write": self._batch_write,
                "partition_query": self._partition_query,
                "execute_pipeline": self._execute_pipeline,
            }
        )
        self.client._firestore_api_internal = FirestoreClient(transport=transport)

    def seed(self, path: str, data: dict[str, Any]) -> None:
        self.documents[self._name(path)] = data

    def _name(self, path: str) -> str:
        return f"projects/{PROJECT}/databases/{DATABASE}/documents/{path}"

    def _record(self, rpc: str) -> None:
        self.calls.append(rpc)
        failed = rpc in self.fail_next
        if self.on_rpc is not None:
            self.on_rpc(rpc, failed)
        if failed:
            raise self.fail_next.pop(rpc)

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
        collection = request.structured_query.from_[0].collection_id
        prefix = f"{request.parent}/{collection}/"
        for name in sorted(self.documents):
            if name.startswith(prefix) and "/" not in name[len(prefix) :]:
                yield fs.RunQueryResponse(document=self._doc(name), read_time=_now())

    def _run_aggregation_query(self, request: Any) -> Iterator[fs.RunAggregationQueryResponse]:
        self._record("RunAggregationQuery")
        result = aggregation_result.AggregationResult(
            aggregate_fields={"field_1": document.Value(integer_value=len(self.documents))}
        )
        yield fs.RunAggregationQueryResponse(result=result, read_time=_now())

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
