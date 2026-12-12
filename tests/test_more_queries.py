"""Vector queries, partition queries, and pipelines."""

from __future__ import annotations

import pytest
from google.cloud.firestore_v1.base_vector_query import DistanceMeasure
from google.cloud.firestore_v1.vector import Vector
from opentelemetry.trace import SpanKind

from opentelemetry.instrumentation.firestore._patches import _firestore_version

from .test_usage import InstrumentedTestCase


class TestVectorQueries(InstrumentedTestCase):
    """Neither the Java nor the Node.js client names vector queries, so they get RPC spans only."""

    def test_only_run_query_is_traced(self) -> None:
        nearest = self.db.collection("users").find_nearest(
            "embedding", Vector([1.0, 2.0]), distance_measure=DistanceMeasure.EUCLIDEAN, limit=5
        )

        self.assertEqual(len(nearest.get()), 1)
        self.assertEqual([s.name for s in self.get_finished_spans()], ["RunQuery"])


class TestPartitionQueries(InstrumentedTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.fake.seed("users/bob", {"name": "Bob"})
        self.fake.seed("users/carol", {"name": "Carol"})

    def test_the_operation_wraps_the_rpc_of_the_same_name(self) -> None:
        partitions = list(self.db.collection_group("users").get_partitions(3))

        self.assertEqual(len(partitions), 3)
        operation, rpc = sorted(
            (s for s in self.get_finished_spans() if s.name == "PartitionQuery"),
            key=lambda s: s.kind != SpanKind.INTERNAL,
        )
        self.assertEqual(operation.kind, SpanKind.INTERNAL)
        self.assertEqual(rpc.kind, SpanKind.CLIENT)
        self.assertEqual(rpc.parent.span_id, operation.context.span_id)
        self.assertEqual(operation.attributes["db.collection.name"], "users")


@pytest.mark.skipif(_firestore_version().release < (2, 23), reason="pipelines arrived in google-cloud-firestore 2.23.0")
class TestPipelines(InstrumentedTestCase):
    """Only the Java client names pipeline execution, so pipelines get RPC spans only."""

    def test_only_execute_pipeline_is_traced(self) -> None:
        self.assertEqual(len(self.db.pipeline().collection("users").execute()), 1)
        self.assertEqual(len(list(self.db.pipeline().collection("users").stream())), 1)

        spans = self.get_finished_spans()
        self.assertEqual([s.name for s in spans], ["ExecutePipeline", "ExecutePipeline"])
        self.assertTrue(all(s.kind == SpanKind.CLIENT for s in spans))
