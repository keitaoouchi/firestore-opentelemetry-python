"""Lazy results: queries run when iterated, not when ``stream()`` is called."""

from __future__ import annotations

from opentelemetry.test.test_base import TestBase
from opentelemetry.trace import SpanKind

from opentelemetry import trace
from opentelemetry.instrumentation.firestore import FirestoreInstrumentor

from .fake_firestore import FakeFirestore


class TestQueryStream(TestBase):
    def setUp(self) -> None:
        super().setUp()
        FirestoreInstrumentor().instrument(tracer_provider=self.tracer_provider)
        self.fake = FakeFirestore()
        self.fake.seed("cities/osaka", {"name": "Osaka"})
        self.fake.seed("cities/tokyo", {"name": "Tokyo"})
        self.cities = self.fake.client.collection("cities")
        self.tracer = self.tracer_provider.get_tracer(__name__)

    def tearDown(self) -> None:
        FirestoreInstrumentor().uninstrument()
        super().tearDown()

    def spans_named(self, name: str):
        return [s for s in self.get_finished_spans() if s.name == name]

    def test_get_emits_one_query_span_with_the_rpc_as_its_child(self) -> None:
        self.cities.get()

        (query,) = self.spans_named("Query.Get")
        (rpc,) = self.spans_named("RunQuery")
        self.assertEqual(query.kind, SpanKind.INTERNAL)
        self.assertEqual(rpc.kind, SpanKind.CLIENT)
        self.assertEqual(rpc.parent.span_id, query.context.span_id)
        self.assertEqual(query.attributes["gcp.firestore.doc_count"], 2)

    def test_stream_does_nothing_until_iterated(self) -> None:
        results = self.cities.stream()
        self.assertEqual(len(self.get_finished_spans()), 0)
        self.assertEqual(self.fake.calls, [])

        with self.tracer.start_as_current_span("later") as later:
            list(results)

        (query,) = self.spans_named("Query.Get")
        self.assertEqual(query.parent.span_id, later.get_span_context().span_id)

    def test_iteration_does_not_leak_the_query_span_into_the_callers_context(self) -> None:
        results = self.cities.stream()
        next(results)

        self.assertFalse(trace.get_current_span().get_span_context().is_valid)

    def test_closing_early_ends_the_span_and_restores_nothing_stale(self) -> None:
        with self.tracer.start_as_current_span("outer"):
            results = self.cities.stream()
            next(results)
        results.close()

        (query,) = self.spans_named("Query.Get")
        self.assertEqual(query.attributes["gcp.firestore.doc_count"], 1)
        self.assertFalse(trace.get_current_span().get_span_context().is_valid)

    def test_explain_metrics_survive_the_wrapper(self) -> None:
        results = self.cities.stream()
        self.assertEqual(type(results).__name__, "StreamGenerator")
        list(results)
        self.assertIsNone(results.explain_options)

    def test_aggregation_query_span(self) -> None:
        self.cities.count().get()

        (agg,) = self.spans_named("AggregationQuery.Get")
        (rpc,) = self.spans_named("RunAggregationQuery")
        self.assertEqual(rpc.parent.span_id, agg.context.span_id)

    def test_rpc_errors_are_recorded_and_reraised_unchanged(self) -> None:
        error = RuntimeError("connection lost")
        self.fake.fail_next["RunQuery"] = error

        with self.assertRaises(RuntimeError) as raised:
            self.cities.get()
        self.assertIs(raised.exception, error)

        (query,) = self.spans_named("Query.Get")
        self.assertEqual(query.status.status_code, trace.StatusCode.ERROR)
        self.assertEqual(query.events[0].name, "exception")
