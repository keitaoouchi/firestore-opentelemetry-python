"""Reads inside transactions, and BulkWriter's thread pool."""

from __future__ import annotations

import asyncio

from google.cloud import firestore

from opentelemetry.instrumentation.firestore._patches import OPERATIONS, _is_aggregation, _span_namer

from .test_usage import InstrumentedTestCase


class TestTransactionReads(InstrumentedTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.fake.seed("users/bob", {"name": "Bob"})
        self.users = self.db.collection("users")

    def run_in_transaction(self, body) -> None:
        @firestore.transactional
        def run(transaction):
            body(transaction)

        run(self.db.transaction())

    def names_under_run(self) -> list[str]:
        run = self.span("Transaction.Run")
        return [s.name for s in self.get_finished_spans() if s.parent and s.parent.span_id == run.context.span_id]

    def test_each_kind_of_read_gets_its_transaction_name(self) -> None:
        def body(tx):
            list(tx.get(self.users.document("alice")))
            list(tx.get(self.users.limit(10)))
            list(tx.get_all([self.users.document("alice"), self.users.document("bob")]))
            self.users.count().get(transaction=tx)

        self.run_in_transaction(body)

        self.assertEqual(
            self.names_under_run(),
            [
                "BeginTransaction",
                "Transaction.Get.Document",
                "Transaction.Get.Query",
                "Transaction.Get.Documents",
                "Transaction.Get.AggregationQuery",
                "Transaction.Commit",
            ],
        )
        self.assertEqual(self.span("Transaction.Get.Documents").attributes["gcp.firestore.doc_count"], 2)
        self.assertEqual(self.span("Transaction.Get.Document").attributes["gcp.firestore.doc_count"], 1)
        self.assertEqual(self.span("Transaction.Get.Query").attributes["db.collection.name"], "users")
        names = {s.name for s in self.get_finished_spans()}
        self.assertNotIn("DocumentReference.Get", names)
        self.assertNotIn("Query.Get", names)

    def test_transaction_get_keyword_ref_and_aggregation_target(self) -> None:
        def body(tx):
            list(tx.get(ref_or_query=self.users.document("alice")))

        self.run_in_transaction(body)

        get_doc = self.span("Transaction.Get.Document")
        self.assertEqual(get_doc.attributes["db.collection.name"], "users")
        self.assertEqual(get_doc.attributes["gcp.firestore.doc_count"], 1)

        tx_op = next(op for op in OPERATIONS if op.method == "Transaction.get")
        namer = _span_namer(tx_op)
        agg = self.users.count()
        self.assertTrue(_is_aggregation(agg))
        self.assertEqual(namer((agg,), {}), "Transaction.Get.AggregationQuery")

    def test_async_transaction_reads_and_read_only_attributes(self) -> None:
        async def run_test() -> None:
            async_users = self.fake.async_client.collection("users")

            @firestore.async_transactional
            async def body(tx):
                await async_users.document("alice").get(transaction=tx)
                _ = [d async for d in await tx.get(ref_or_query=async_users.limit(10))]
                _ = [
                    d
                    async for d in self.fake.async_client.get_all(
                        [async_users.document("alice"), async_users.document("bob")],
                        transaction=tx,
                    )
                ]
                await async_users.count().get(transaction=tx)

            await body(self.fake.async_client.transaction(max_attempts=3, read_only=True))

        asyncio.run(run_test())

        run_span = self.span("Transaction.Run")
        get_doc = self.span("Transaction.Get.Document")
        self.assertEqual(get_doc.attributes["gcp.firestore.doc_count"], 1)
        self.assertEqual(self.span("Transaction.Get.Query").attributes["db.collection.name"], "users")
        self.assertEqual(self.span("Transaction.Get.Documents").attributes["gcp.firestore.doc_count"], 2)
        self.assertEqual(self.span("Transaction.Get.AggregationQuery").parent.span_id, run_span.context.span_id)

    def test_get_all_outside_a_transaction_has_only_its_rpc_span(self) -> None:
        list(self.db.get_all([self.users.document("alice")]))

        self.assertEqual([s.name for s in self.get_finished_spans()], ["BatchGetDocuments"])

    def test_get_all_outside_a_transaction_ends_rpc_span_on_explicit_close(self) -> None:
        tracer = self.tracer_provider.get_tracer(__name__)
        with tracer.start_as_current_span("sync-req") as app:
            gen = self.db.get_all([self.users.document("alice"), self.users.document("bob")])
            first = next(gen)
            self.assertEqual(first.id, "alice")
            gen.close()

        rpc = self.span("BatchGetDocuments")
        self.assertEqual([s.name for s in self.get_finished_spans()], ["BatchGetDocuments", "sync-req"])
        self.assertEqual(rpc.parent.span_id, app.get_span_context().span_id)
        self.assertEqual(rpc.attributes["gcp.firestore.response_count"], 1)

        self.memory_exporter.clear()

        async def run_async() -> int:
            async_users = self.fake.async_client.collection("users")
            with tracer.start_as_current_span("async-req") as async_app:
                agen = self.fake.async_client.get_all([async_users.document("alice"), async_users.document("bob")])
                first_async = await agen.__anext__()
                self.assertEqual(first_async.id, "alice")
                await agen.aclose()
                return async_app.get_span_context().span_id

        parent_id = asyncio.run(run_async())
        async_rpc = self.span("BatchGetDocuments")
        self.assertEqual([s.name for s in self.get_finished_spans()], ["BatchGetDocuments", "async-req"])
        self.assertEqual(async_rpc.parent.span_id, parent_id)
        self.assertEqual(async_rpc.attributes["gcp.firestore.response_count"], 1)


class TestBulkWriter(InstrumentedTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.tracer = self.tracer_provider.get_tracer(__name__)

    def test_bulk_writer_emits_batch_write_rpc_spans_only(self) -> None:
        with self.tracer.start_as_current_span("import"):
            writer = self.db.bulk_writer()
            for i in range(3):
                writer.set(self.db.document(f"items/i{i}"), {"i": i})
            writer.close()

        names = [s.name for s in self.get_finished_spans()]
        self.assertNotIn("BulkWriter.Commit", names)
        rpc = self.span("BatchWrite")
        self.assertIsNone(rpc.parent)
        self.assertEqual(rpc.attributes["gcp.firestore.settings.project_id"], "demo-project")

    def test_plain_batches_are_not_affected(self) -> None:
        batch = self.db.batch()
        batch.set(self.db.document("items/a"), {"x": 1})
        batch.commit()

        self.assertNotIn("BulkWriter.Commit", [s.name for s in self.get_finished_spans()])
