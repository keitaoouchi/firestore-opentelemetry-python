"""Real clients against the Firestore emulator, sync and async.

Skipped unless FIRESTORE_EMULATOR_HOST is set.
"""

from __future__ import annotations

import os
import uuid

import pytest
from google.cloud import firestore
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from opentelemetry import trace
from opentelemetry.instrumentation import firestore as fs
from opentelemetry.instrumentation.firestore import FirestoreInstrumentor

pytestmark = pytest.mark.skipif(not os.environ.get("FIRESTORE_EMULATOR_HOST"), reason="needs the Firestore emulator")

PROJECT = "demo-otel"


@pytest.fixture
def exporter():
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    FirestoreInstrumentor().instrument(tracer_provider=provider)
    yield exporter
    FirestoreInstrumentor().uninstrument()


@pytest.fixture
def collection_id():
    return f"cities-{uuid.uuid4().hex[:8]}"


def tree(exporter) -> list[str]:
    """Spans as "parent > child" lines, in start order."""
    spans = sorted(exporter.get_finished_spans(), key=lambda s: s.start_time)
    names = {s.context.span_id: s.name for s in spans}
    return [f"{names.get(s.parent.span_id, '?') if s.parent else '-'} > {s.name}" for s in spans]


def test_sync_reads_writes_and_transactions(exporter, collection_id):
    db = firestore.Client(project=PROJECT)
    cities = db.collection(collection_id)
    cities.document("tokyo").set({"name": "Tokyo", "pop": 14})
    cities.document("osaka").set({"name": "Osaka", "pop": 2})
    exporter.clear()

    with fs.use_attributes({"app.tenant_id": "t-1"}):
        assert cities.document("tokyo").get().get("pop") == 14
    assert len(cities.where(filter=firestore.FieldFilter("pop", ">", 1)).get()) == 2
    assert cities.count().get()[0][0].value == 2
    assert [c.id for c in cities.document("tokyo").collections()] == []

    @firestore.transactional
    def grow(transaction, ref):
        transaction.update(ref, {"pop": ref.get(transaction=transaction).get("pop") + 1})

    grow(db.transaction(), cities.document("osaka"))

    assert tree(exporter) == [
        "- > DocumentReference.Get",
        "DocumentReference.Get > BatchGetDocuments",
        "- > Query.Get",
        "Query.Get > RunQuery",
        "- > AggregationQuery.Get",
        "AggregationQuery.Get > RunAggregationQuery",
        "- > DocumentReference.ListCollections",
        "DocumentReference.ListCollections > ListCollectionIds",
        "- > Transaction.Run",
        "Transaction.Run > BeginTransaction",
        "Transaction.Run > Transaction.Get.Document",
        "Transaction.Get.Document > BatchGetDocuments",
        "Transaction.Run > Transaction.Commit",
        "Transaction.Commit > Commit",
    ]
    spans = {s.name: s for s in exporter.get_finished_spans()}
    assert spans["Query.Get"].attributes["gcp.firestore.doc_count"] == 2
    assert spans["Query.Get"].attributes["db.collection.name"] == collection_id
    assert spans["Commit"].attributes["gcp.firestore.settings.host"] == os.environ["FIRESTORE_EMULATOR_HOST"]
    get = next(s for s in exporter.get_finished_spans() if s.name == "DocumentReference.Get")
    assert get.attributes["app.tenant_id"] == "t-1"


def test_a_stream_closed_early_leaves_the_context_clean(exporter, collection_id):
    db = firestore.Client(project=PROJECT)
    cities = db.collection(collection_id)
    for i in range(3):
        cities.document(f"c{i}").set({"i": i})
    exporter.clear()

    results = cities.stream()
    next(results)
    results.close()

    assert not trace.get_current_span().get_span_context().is_valid
    query = next(s for s in exporter.get_finished_spans() if s.name == "Query.Get")
    assert query.attributes["gcp.firestore.doc_count"] == 1


async def test_async_reads_writes_and_transactions(exporter, collection_id):
    db = firestore.AsyncClient(project=PROJECT)
    cities = db.collection(collection_id)
    await cities.document("tokyo").set({"name": "Tokyo", "pop": 14})
    exporter.clear()

    assert (await cities.document("tokyo").get()).exists
    assert len(await cities.get()) == 1
    assert [d.id async for d in cities.stream()] == ["tokyo"]
    assert [c async for c in cities.document("tokyo").collections()] == []

    @firestore.async_transactional
    async def grow(transaction, ref):
        snapshot = await ref.get(transaction=transaction)
        transaction.update(ref, {"pop": snapshot.get("pop") + 1})

    await grow(db.transaction(), cities.document("tokyo"))

    assert tree(exporter) == [
        "- > DocumentReference.Get",
        "DocumentReference.Get > BatchGetDocuments",
        "- > Query.Get",
        "Query.Get > RunQuery",
        "- > Query.Get",
        "Query.Get > RunQuery",
        "- > DocumentReference.ListCollections",
        "DocumentReference.ListCollections > ListCollectionIds",
        "- > Transaction.Run",
        "Transaction.Run > BeginTransaction",
        "Transaction.Run > Transaction.Get.Document",
        "Transaction.Get.Document > BatchGetDocuments",
        "Transaction.Run > Transaction.Commit",
        "Transaction.Commit > Commit",
    ]


def test_bulk_writer_batches_keep_their_parent(exporter, collection_id):
    db = firestore.Client(project=PROJECT)
    tracer = TracerProvider().get_tracer(__name__)  # a separate provider: only the parent's ID matters
    with tracer.start_as_current_span("import") as parent:
        writer = db.bulk_writer()
        for i in range(25):  # more than one batch of 20
            writer.set(db.collection(collection_id).document(f"d{i}"), {"i": i})
        writer.close()

    lines = tree(exporter)
    assert lines.count("? > BulkWriter.Commit") == 2
    assert lines.count("BulkWriter.Commit > BatchWrite") == 2
    commits = [s for s in exporter.get_finished_spans() if s.name == "BulkWriter.Commit"]
    assert {c.parent.span_id for c in commits} == {parent.get_span_context().span_id}


def test_vector_queries_get_rpc_spans_only(exporter, collection_id):
    from google.cloud.firestore_v1.base_vector_query import DistanceMeasure
    from google.cloud.firestore_v1.vector import Vector

    db = firestore.Client(project=PROJECT)
    places = db.collection(collection_id)
    places.document("near").set({"at": Vector([1.0, 1.0])})
    places.document("far").set({"at": Vector([9.0, 9.0])})
    exporter.clear()

    nearest = places.find_nearest("at", Vector([0.0, 0.0]), distance_measure=DistanceMeasure.EUCLIDEAN, limit=1)
    assert [d.id for d in nearest.get()] == ["near"]

    assert tree(exporter) == ["- > RunQuery"]
