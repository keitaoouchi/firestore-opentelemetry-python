"""Every RPC the fake client answers, checked the same way.

Mutation testing showed that most RPCs were only checked by name: their span
kind, their attributes and their error recording could be broken without a
test failing. These tests hold every RPC span to the same contract.
"""

from __future__ import annotations

import asyncio
import unittest
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

from google.cloud import firestore
from opentelemetry.trace import SpanKind, StatusCode

from opentelemetry.instrumentation.firestore._recorder import Target

from .fake_firestore import PROJECT
from .test_usage import InstrumentedTestCase

DATABASE_ATTRIBUTES = {
    "db.system.name": "gcp.firestore",
    "gcp.resource.name": f"//firestore.googleapis.com/projects/{PROJECT}/databases/(default)",
    "gcp.firestore.settings.project_id": PROJECT,
    "gcp.firestore.settings.database_id": "(default)",
    "gcp.firestore.settings.host": "firestore.googleapis.com:443",
}


async def _collect_async(stream: Any) -> list[Any]:
    return [item async for item in stream]


def _transaction(db: Any) -> None:
    @firestore.transactional
    def body(tx: Any) -> None:
        list(tx.get(db.document("users/alice")))
        tx.set(db.document("users/bob"), {"name": "Bob"})

    body(db.transaction())


def _failing_transaction(db: Any) -> None:
    @firestore.transactional
    def body(tx: Any) -> None:
        list(tx.get(db.document("users/alice")))
        raise ValueError("raised by the body")

    try:
        body(db.transaction())
    except ValueError:
        pass


def _bulk(db: Any) -> None:
    writer = db.bulk_writer()
    writer.set(db.document("users/bob"), {"name": "Bob"})
    writer.close()


# RPC span name -> code that sends that RPC.
RPCS: dict[str, Callable[[Any], Any]] = {
    "BatchGetDocuments": lambda db: db.document("users/alice").get(),
    "Commit": lambda db: db.document("users/bob").set({"name": "Bob"}),
    "RunQuery": lambda db: db.collection("users").get(),
    "RunAggregationQuery": lambda db: db.collection("users").count().get(),
    "BeginTransaction": _transaction,
    "Rollback": _failing_transaction,
    "BatchWrite": _bulk,
    "PartitionQuery": lambda db: list(db.collection_group("users").get_partitions(2)),
}


class TestEveryRpc(InstrumentedTestCase):
    def rpc_spans(self, name: str) -> list[Any]:
        """The spans of that name, leaving out an operation span of the same name
        (CollectionGroup.get_partitions is the PartitionQuery operation)."""
        named = [s for s in self.get_finished_spans() if s.name == name]
        parents = {s.parent.span_id for s in named if s.parent is not None}
        return [s for s in named if s.context.span_id not in parents]

    def test_each_rpc_is_a_client_span_under_an_operation_with_the_database_attributes(self) -> None:
        for name, send in RPCS.items():
            with self.subTest(rpc=name):
                self.memory_exporter.clear()
                send(self.db)

                spans = self.rpc_spans(name)
                self.assertTrue(spans, f"no {name} span")
                for span in spans:
                    self.assertEqual(span.kind, SpanKind.CLIENT)
                    self.assertEqual(span.attributes["db.operation.name"], name)
                    for key, value in DATABASE_ATTRIBUTES.items():
                        self.assertEqual(span.attributes[key], value, key)
                    if name == "BatchWrite":
                        self.assertIsNone(span.parent)
                    else:
                        self.assertIsNotNone(span.parent, f"{name} has no parent")
                        (parent,) = [s for s in self.get_finished_spans() if s.context.span_id == span.parent.span_id]
                        self.assertEqual(parent.kind, SpanKind.INTERNAL)
                    self.assertEqual(span.status.status_code, StatusCode.UNSET)
                    self.assertEqual(list(span.events), [])

    def test_a_failed_rpc_records_the_error_once(self) -> None:
        # Where the client library does not pass the RPC's error to the caller:
        # a transaction raises its own ValueError when BeginTransaction fails,
        # a failed Rollback is hidden behind the body's error, and BulkWriter
        # reports failures to its error callback.
        hidden = {"BeginTransaction", "Rollback", "BatchWrite"}
        for name, send in RPCS.items():
            if name in hidden:
                continue
            with self.subTest(rpc=name):
                self.memory_exporter.clear()
                error = RuntimeError(f"{name} failed")
                self.fake.fail_next[name] = error

                with self.assertRaises(RuntimeError) as raised:
                    send(self.db)
                self.assertIs(raised.exception, error)

                (span,) = self.rpc_spans(name)
                self.assertEqual(span.status.status_code, StatusCode.ERROR)
                self.assertEqual(span.attributes["error.type"], "RuntimeError")
                exceptions = [e for e in span.events if e.name == "exception"]
                self.assertEqual(len(exceptions), 1)
                self.assertEqual(exceptions[0].attributes["exception.message"], f"{name} failed")

    def test_async_rpcs_record_client_spans_and_failures(self) -> None:
        async def _async_tx(db: Any) -> None:
            @firestore.async_transactional
            async def body(tx: Any) -> None:
                await db.document("users/alice").get(transaction=tx)
                tx.set(db.document("users/bob"), {"name": "Bob"})

            await body(db.transaction())

        async def _async_failing_tx(db: Any) -> None:
            @firestore.async_transactional
            async def body(tx: Any) -> None:
                await db.document("users/alice").get(transaction=tx)
                raise ValueError("raised by async body")

            try:
                await body(db.transaction())
            except ValueError:
                pass

        async_rpcs: dict[str, Callable[[Any], Any]] = {
            "BatchGetDocuments": lambda db: db.document("users/alice").get(),
            "Commit": lambda db: db.document("users/bob").set({"name": "Bob"}),
            "RunQuery": lambda db: db.collection("users").get(),
            "RunAggregationQuery": lambda db: db.collection("users").count().get(),
            "BeginTransaction": _async_tx,
            "Rollback": _async_failing_tx,
            "PartitionQuery": lambda db: _collect_async(db.collection_group("users").get_partitions(2)),
        }

        async def run_all() -> None:
            async_db = self.fake.async_client
            for name, send in async_rpcs.items():
                self.memory_exporter.clear()
                await send(async_db)
                spans = self.rpc_spans(name)
                self.assertTrue(spans, f"no async {name} span")
                for span in spans:
                    self.assertEqual(span.kind, SpanKind.CLIENT, name)
                    self.assertEqual(span.attributes["db.operation.name"], name)
                    for key, value in DATABASE_ATTRIBUTES.items():
                        self.assertEqual(span.attributes[key], value, f"{name}: {key}")
                    self.assertEqual(span.status.status_code, StatusCode.UNSET)

            for name in ("BatchGetDocuments", "Commit", "RunQuery", "RunAggregationQuery", "PartitionQuery"):
                self.memory_exporter.clear()
                error = RuntimeError(f"async {name} failed")
                self.fake.fail_next[name] = error
                with self.assertRaises(RuntimeError) as raised:
                    await async_rpcs[name](async_db)
                self.assertIs(raised.exception, error)
                (span,) = self.rpc_spans(name)
                self.assertEqual(span.status.status_code, StatusCode.ERROR)
                self.assertEqual(span.attributes["error.type"], "RuntimeError")

        asyncio.run(run_all())


class TestHost(unittest.TestCase):
    """Operation spans take the host from the client, which keeps it without the port."""

    def target(self, host: str | None) -> Target:
        return Target.of_client(SimpleNamespace(project=PROJECT, _database="(default)", _target=host))

    def test_the_default_port_is_added_like_the_transport_does(self) -> None:
        self.assertEqual(self.target("firestore.googleapis.com").host, "firestore.googleapis.com:443")
        self.assertEqual(self.target("[::1]").host, "[::1]:443")
        self.assertEqual(self.target("::1").host, "[::1]:443")
        self.assertEqual(self.target("https://firestore.googleapis.com/").host, "firestore.googleapis.com:443")

    def test_an_explicit_port_is_kept(self) -> None:
        self.assertEqual(self.target("localhost:8080").host, "localhost:8080")
        self.assertEqual(self.target("http://localhost:8080").host, "localhost:8080")
        self.assertEqual(self.target("https://firestore.googleapis.com:443").host, "firestore.googleapis.com:443")
        self.assertEqual(self.target("dns:///firestore.googleapis.com:443").host, "firestore.googleapis.com:443")
        self.assertEqual(
            self.target("https://user:secret@firestore.example.com/v1?x=1").host, "firestore.example.com:443"
        )
        self.assertEqual(self.target("unix:///tmp/firestore.sock").host, "unix:///tmp/firestore.sock")
        self.assertEqual(self.target("[::1]:8080").host, "[::1]:8080")

    def test_no_host_stays_none(self) -> None:
        self.assertIsNone(self.target(None).host)
        self.assertIsNone(self.target("").host)
        self.assertIsNone(self.target("https://").host)

    def test_of_request_reads_transport_and_mapping_or_object_fields(self) -> None:
        async_gapic = SimpleNamespace(transport=SimpleNamespace(_host="https://emulator.local"))
        sync_gapic = SimpleNamespace(_transport=SimpleNamespace(_host="localhost:8080"))
        db_name = f"projects/{PROJECT}/databases/db-one/documents/users/alice"

        t_map = Target.of_request(async_gapic, {"name": db_name})
        self.assertEqual(t_map, Target(PROJECT, "db-one", "emulator.local:443"))

        t_obj = Target.of_request(sync_gapic, SimpleNamespace(parent=f"projects/{PROJECT}/databases/db-two"))
        self.assertEqual(t_obj, Target(PROJECT, "db-two", "localhost:8080"))

        t_missing = Target.of_request(sync_gapic, {})
        self.assertEqual(t_missing, Target(None, None, "localhost:8080"))
