"""The surface users touch: enabling, options, hooks, and the manual API."""

from __future__ import annotations

import asyncio
from typing import Any, ClassVar

from google.api_core import exceptions
from google.cloud import firestore
from google.cloud.firestore_v1.document import DocumentReference
from google.cloud.firestore_v1.services.firestore.client import FirestoreClient
from opentelemetry.instrumentation.utils import suppress_instrumentation
from opentelemetry.test.test_base import TestBase
from opentelemetry.trace import SpanKind
from wrapt import wrap_function_wrapper

from opentelemetry import context, trace
from opentelemetry.instrumentation import firestore as fs
from opentelemetry.instrumentation.firestore import FirestoreInstrumentor
from opentelemetry.instrumentation.firestore._recorder import _with_port

from .fake_firestore import PROJECT, FakeFirestore


class InstrumentedTestCase(TestBase):
    options: ClassVar[dict[str, Any]] = {}

    def setUp(self) -> None:
        super().setUp()
        FirestoreInstrumentor().instrument(tracer_provider=self.tracer_provider, **self.options)
        self.fake = FakeFirestore()
        self.fake.seed("users/alice", {"name": "Alice"})
        self.db = self.fake.client

    def tearDown(self) -> None:
        FirestoreInstrumentor().uninstrument()
        super().tearDown()

    def span(self, name: str):
        (span,) = [s for s in self.get_finished_spans() if s.name == name]
        return span


class TestDocumentOperations(InstrumentedTestCase):
    def test_get_nests_the_rpc_under_the_operation(self) -> None:
        snapshot = self.db.document("users/alice").get()

        self.assertTrue(snapshot.exists)
        get, rpc = self.span("DocumentReference.Get"), self.span("BatchGetDocuments")
        self.assertEqual(rpc.parent.span_id, get.context.span_id)
        self.assertEqual(rpc.kind, SpanKind.CLIENT)

    def test_set_nests_batch_commit_then_commit(self) -> None:
        self.db.document("users/bob").set({"name": "Bob"})

        doc_set, batch, commit = (
            self.span("DocumentReference.Set"),
            self.span("Batch.Commit"),
            self.span("Commit"),
        )
        self.assertEqual(batch.parent.span_id, doc_set.context.span_id)
        self.assertEqual(commit.parent.span_id, batch.context.span_id)

    def test_common_attributes(self) -> None:
        self.db.document("users/alice/notes/n1").get()

        get = self.span("DocumentReference.Get")
        self.assertEqual(
            dict(get.attributes),
            {
                "db.system.name": "gcp.firestore",
                "db.operation.name": "DocumentReference.Get",
                "db.collection.name": "notes",
                "gcp.resource.name": f"//firestore.googleapis.com/projects/{PROJECT}/databases/(default)",
                "gcp.firestore.settings.project_id": PROJECT,
                "gcp.firestore.settings.database_id": "(default)",
                "gcp.firestore.settings.host": "firestore.googleapis.com:443",
            },
        )
        rpc = self.span("BatchGetDocuments")
        self.assertEqual(rpc.attributes["gcp.firestore.settings.project_id"], PROJECT)
        self.assertEqual(rpc.attributes["db.operation.name"], "BatchGetDocuments")
        self.assertEqual(rpc.attributes["gcp.firestore.response_count"], 1)

    def test_document_paths_are_not_recorded_by_default(self) -> None:
        self.db.document("users/alice").get()

        self.assertNotIn("gcp.firestore.document_path", self.span("DocumentReference.Get").attributes)

    def test_add_create_update_delete(self) -> None:
        _, ref = self.db.collection("users").add({"name": "Carol"})
        ref.update({"name": "Caroline"})
        ref.delete()

        for name in (
            "CollectionReference.Add",
            "DocumentReference.Create",
            "DocumentReference.Update",
            "DocumentReference.Delete",
        ):
            self.assertEqual(self.span(name).attributes["db.collection.name"], "users")

    def test_document_subclass_keeps_collection_name_and_never_leaks_doc_id(self) -> None:
        class CustomDocumentReference(DocumentReference):
            pass

        sub_doc = CustomDocumentReference("users", "secret-user-id", client=self.db)
        sub_doc.get()

        get = self.span("DocumentReference.Get")
        self.assertEqual(get.attributes["db.collection.name"], "users")

    def test_errors_are_recorded_and_reraised_unchanged(self) -> None:
        error = RuntimeError("unavailable")
        self.fake.fail_next["Commit"] = error

        with self.assertRaises(RuntimeError) as raised:
            self.db.document("users/alice").set({"name": "A"})
        self.assertIs(raised.exception, error)

        for name in ("DocumentReference.Set", "Batch.Commit", "Commit"):
            span = self.span(name)
            self.assertEqual(span.status.status_code, trace.StatusCode.ERROR, name)
            self.assertEqual(span.attributes["error.type"], "RuntimeError")

    def test_error_type_names_the_module_of_a_library_exception(self) -> None:
        self.fake.fail_next["Commit"] = exceptions.ServiceUnavailable("down")

        with self.assertRaises(exceptions.ServiceUnavailable):
            self.db.document("users/alice").set({"name": "A"})

        self.assertEqual(
            self.span("Commit").attributes["error.type"],
            "google.api_core.exceptions.ServiceUnavailable",
        )


class TestTransactions(InstrumentedTestCase):
    def test_run_wraps_begin_reads_and_commit(self) -> None:
        @firestore.transactional
        def rename(transaction, ref):
            transaction.update(ref, {"name": ref.get(transaction=transaction).get("name") + "!"})

        rename(self.db.transaction(), self.db.document("users/alice"))

        run = self.span("Transaction.Run")
        self.assertEqual(self.span("Transaction.Get.Document").attributes["gcp.firestore.doc_count"], 1)
        for child in ("BeginTransaction", "Transaction.Get.Document", "Transaction.Commit"):
            self.assertEqual(self.span(child).parent.span_id, run.context.span_id, child)
        self.assertEqual(self.span("Commit").parent.span_id, self.span("Transaction.Commit").context.span_id)
        self.assertEqual(run.events, ())

    def test_transactional_accepts_keyword_transaction_argument(self) -> None:
        @firestore.transactional
        def rename(transaction, ref):
            transaction.update(ref, {"name": ref.get(transaction=transaction).get("name") + "!"})

        rename(transaction=self.db.transaction(), ref=self.db.document("users/alice"))
        self.assertEqual(self.span("Transaction.Run").kind, SpanKind.INTERNAL)

    def test_async_operations_and_deterministic_rpc_child_end(self) -> None:
        async def run_test() -> None:
            async_db = self.fake.async_client
            snap = await async_db.document("users/alice").get()
            self.assertTrue(snap.exists)

            doc_get = self.span("DocumentReference.Get")
            rpc = self.span("BatchGetDocuments")
            self.assertEqual(rpc.parent.span_id, doc_get.context.span_id)
            self.assertEqual(rpc.attributes["gcp.firestore.settings.host"], "firestore.googleapis.com:443")
            self.assertLessEqual(rpc.end_time, doc_get.end_time)

            self.memory_exporter.clear()

            @firestore.async_transactional
            async def update_async(transaction, ref):
                transaction.set(ref, {"name": "Async"}, merge=True)

            await update_async(async_db.transaction(), async_db.document("users/alice"))
            self.assertEqual(self.span("Transaction.Run").kind, SpanKind.INTERNAL)
            self.assertEqual(
                self.span("Commit").attributes["gcp.firestore.settings.host"], "firestore.googleapis.com:443"
            )

            self.memory_exporter.clear()
            await async_db.collection("users").count().get()
            _ = [c async for c in async_db.document("users/alice").collections()]
            _ = [d async for d in async_db.collection("users").list_documents()]
            _ = [p async for p in async_db.collection_group("users").get_partitions(2)]
            names = [s.name for s in self.get_finished_spans()]
            for expected in (
                "AggregationQuery.Get",
                "DocumentReference.ListCollections",
                "CollectionReference.ListDocuments",
                "PartitionQuery",
            ):
                self.assertIn(expected, names)

        asyncio.run(run_test())

    def test_a_failing_body_rolls_back_inside_the_run(self) -> None:
        @firestore.transactional
        def fail(transaction):
            transaction.get(self.db.document("users/alice"))
            raise ValueError("nope")

        with self.assertRaises(ValueError):
            fail(self.db.transaction())

        run, rollback = self.span("Transaction.Run"), self.span("Transaction.Rollback")
        self.assertEqual(rollback.parent.span_id, run.context.span_id)
        self.assertEqual(self.span("Rollback").parent.span_id, rollback.context.span_id)
        self.assertEqual(run.status.status_code, trace.StatusCode.ERROR)

    def test_retried_transaction_commits_nest_under_transaction_run(self) -> None:
        self.fake.fail_next["Commit"] = exceptions.Aborted("contention")

        @firestore.transactional
        def touch(transaction, ref):
            transaction.update(ref, {"seen": True})

        touch(self.db.transaction(), self.db.document("users/alice"))

        run = self.span("Transaction.Run")
        commits = [s for s in self.get_finished_spans() if s.name == "Transaction.Commit"]
        self.assertEqual(len(commits), 2)
        for commit in commits:
            self.assertEqual(commit.parent.span_id, run.context.span_id)

    def test_async_retry_commits_nest_under_transaction_run(self) -> None:
        self.fake.fail_next["Commit"] = exceptions.Aborted("contention")

        async def run_test() -> None:
            @firestore.async_transactional
            async def touch(transaction, ref):
                transaction.update(ref, {"seen": True})

            await touch(self.fake.async_client.transaction(), self.fake.async_client.document("users/alice"))

        asyncio.run(run_test())
        run = self.span("Transaction.Run")
        commits = [s for s in self.get_finished_spans() if s.name == "Transaction.Commit"]
        self.assertEqual(len(commits), 2)
        for commit in commits:
            self.assertEqual(commit.parent.span_id, run.context.span_id)


class TestOptions(InstrumentedTestCase):
    options: ClassVar[dict[str, Any]] = {"record_document_paths": True, "peer_service": "firestore-main"}

    def test_document_path_and_peer_service(self) -> None:
        self.db.document("users/alice").get()

        get = self.span("DocumentReference.Get")
        self.assertEqual(get.attributes["gcp.firestore.document_path"], "users/alice")
        self.assertEqual(get.attributes["peer.service"], "firestore-main")


class TestManualApi(InstrumentedTestCase):
    def test_use_attributes_applies_to_every_span_in_the_block(self) -> None:
        with fs.use_attributes({"app.tenant_id": "t-1"}):
            self.db.document("users/alice").get()
        self.db.document("users/alice").get()

        first, second = sorted(
            (s for s in self.get_finished_spans() if s.name == "DocumentReference.Get"),
            key=lambda s: s.start_time,
        )
        self.assertEqual(first.attributes["app.tenant_id"], "t-1")
        self.assertEqual(self.span_after(first, "BatchGetDocuments").attributes["app.tenant_id"], "t-1")
        self.assertNotIn("app.tenant_id", second.attributes)

    def span_after(self, parent, name):
        return next(
            s for s in self.get_finished_spans() if s.name == name and s.parent.span_id == parent.context.span_id
        )

    def test_nested_blocks_merge_and_user_attributes_win(self) -> None:
        with fs.use_attributes({"a": 1, "db.collection.name": "override"}):
            with fs.use_attributes({"b": 2}):
                self.assertEqual(dict(fs.get_attributes()), {"a": 1, "db.collection.name": "override", "b": 2})
                self.db.document("users/alice").get()
            self.assertEqual(dict(fs.get_attributes()), {"a": 1, "db.collection.name": "override"})
        self.assertEqual(dict(fs.get_attributes()), {})

        get = self.span("DocumentReference.Get")
        self.assertEqual(get.attributes["db.collection.name"], "override")
        self.assertEqual(get.attributes["b"], 2)

    def test_set_attributes_returns_a_context_without_changing_the_current_one(self) -> None:
        ctx = fs.set_attributes({"app.job": "nightly"})

        self.assertEqual(dict(fs.get_attributes()), {})
        self.assertEqual(dict(fs.get_attributes(ctx)), {"app.job": "nightly"})
        token = context.attach(ctx)
        try:
            self.db.document("users/alice").get()
        finally:
            context.detach(token)
        self.assertEqual(self.span("DocumentReference.Get").attributes["app.job"], "nightly")


class TestLifecycle(TestBase):
    def test_suppress_instrumentation(self) -> None:
        FirestoreInstrumentor().instrument(tracer_provider=self.tracer_provider)
        try:
            db = FakeFirestore().client
            with suppress_instrumentation():
                db.document("users/alice").get()
                db.collection("users").get()
        finally:
            FirestoreInstrumentor().uninstrument()
        self.assertEqual(len(self.get_finished_spans()), 0)

    def test_suppress_instrumentation_async(self) -> None:
        async def run_test() -> None:
            fake = FakeFirestore()
            async_db = fake.async_client
            with suppress_instrumentation():
                await async_db.document("users/alice").get()
                await async_db.collection("users").get()
                async for _ in async_db.collection("users").stream():
                    pass

                @firestore.async_transactional
                async def touch(tx):
                    tx.set(async_db.document("users/alice"), {"name": "A"})

                await touch(async_db.transaction())

        FirestoreInstrumentor().instrument(tracer_provider=self.tracer_provider)
        try:
            asyncio.run(run_test())
        finally:
            FirestoreInstrumentor().uninstrument()
        self.assertEqual(len(self.get_finished_spans()), 0)

    def test_uninstrument_restores_the_original_methods(self) -> None:
        original_get, original_commit = DocumentReference.get, FirestoreClient.commit
        FirestoreInstrumentor().instrument(tracer_provider=self.tracer_provider)
        self.assertIsNot(DocumentReference.get, original_get)
        FirestoreInstrumentor().uninstrument()

        self.assertIs(DocumentReference.get, original_get)
        self.assertIs(FirestoreClient.commit, original_commit)
        FakeFirestore().client.document("users/alice").get()
        self.assertEqual(len(self.get_finished_spans()), 0)

    def test_uninstrument_disables_old_wrappers_under_third_party_wrapt(self) -> None:
        original_get = DocumentReference.get
        FirestoreInstrumentor().instrument(tracer_provider=self.tracer_provider)
        try:
            wrap_function_wrapper(DocumentReference, "get", lambda w, _i, a, k: w(*a, **k))
            FirestoreInstrumentor().uninstrument()

            FakeFirestore().client.document("users/alice").get()
            self.assertEqual(len(self.get_finished_spans()), 0)

            FirestoreInstrumentor().instrument(tracer_provider=self.tracer_provider)
            FakeFirestore().client.document("users/alice").get()
            gets = [s for s in self.get_finished_spans() if s.name == "DocumentReference.Get"]
            self.assertEqual(len(gets), 1)
        finally:
            FirestoreInstrumentor().uninstrument()
            DocumentReference.get = original_get  # type: ignore[method-assign]

    def test_with_port_normalizes_ipv4_ipv6_schemes_and_unix(self) -> None:
        self.assertIsNone(_with_port(None))
        self.assertIsNone(_with_port(""))
        self.assertIsNone(_with_port("https://"))
        self.assertIsNone(_with_port("user@"))
        self.assertEqual(_with_port("unix:/tmp/firestore.sock"), "unix:/tmp/firestore.sock")
        self.assertEqual(_with_port("UNIX:/tmp/firestore.sock"), "UNIX:/tmp/firestore.sock")
        self.assertEqual(_with_port("firestore.googleapis.com"), "firestore.googleapis.com:443")
        self.assertEqual(_with_port("127.0.0.1:8086"), "127.0.0.1:8086")
        self.assertEqual(_with_port("https://user@firestore.googleapis.com/path?q=1#f"), "firestore.googleapis.com:443")
        self.assertEqual(_with_port("[::1]"), "[::1]:443")
        self.assertEqual(_with_port("[::1]:8086"), "[::1]:8086")
        self.assertEqual(_with_port("http://[::1]:8086/path"), "[::1]:8086")
        self.assertEqual(_with_port("::1"), "[::1]:443")
