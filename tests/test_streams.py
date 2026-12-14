"""Lazy results: queries run when iterated, not when ``stream()`` is called."""

from __future__ import annotations

import asyncio
import contextvars
import inspect
import sys

from google.cloud.firestore_v1.query_profile import ExplainOptions, QueryExplainError
from opentelemetry.test.test_base import TestBase
from opentelemetry.trace import SpanKind

from opentelemetry import context as context_api
from opentelemetry import trace
from opentelemetry.instrumentation.firestore import FirestoreInstrumentor
from opentelemetry.instrumentation.firestore._recorder import OperationState
from opentelemetry.instrumentation.firestore._streams import (
    StreamTracker,
    TrackedAsyncStream,
    TrackedStream,
    in_lazy_operation,
    lazy_span,
    lazy_span_async,
)

from .fake_firestore import FakeFirestore


class TestQueryStream(TestBase):
    def setUp(self) -> None:
        super().setUp()
        FirestoreInstrumentor().instrument(tracer_provider=self.tracer_provider)
        self.fake = FakeFirestore()
        self.fake.seed("cities/osaka", {"name": "Osaka"})
        self.fake.seed("cities/tokyo", {"name": "Tokyo"})
        self.cities = self.fake.client.collection("cities")
        self.async_cities = self.fake.async_client.collection("cities")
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

    def test_sync_explain_analyze_true_and_plan_only(self) -> None:
        analyzed = self.cities.stream(explain_options=ExplainOptions(analyze=True))
        with self.assertRaises(QueryExplainError):
            analyzed.get_explain_metrics()
        self.assertEqual(self.get_finished_spans(), [])

        docs = list(analyzed)
        self.assertEqual(len(docs), 2)
        metrics = analyzed.get_explain_metrics()
        self.assertTrue(metrics.plan_summary.indexes_used)
        (query,) = self.spans_named("Query.Get")
        self.assertEqual(query.attributes["gcp.firestore.doc_count"], 2)

        self.memory_exporter.clear()
        planned = self.cities.stream(explain_options=ExplainOptions(analyze=False))
        plan_metrics = planned.get_explain_metrics()
        self.assertTrue(plan_metrics.plan_summary.indexes_used)
        (plan_query,) = self.spans_named("Query.Get")
        self.assertEqual(plan_query.attributes["gcp.firestore.doc_count"], 0)
        self.assertEqual(planned.get_explain_metrics(), plan_metrics)
        self.assertEqual(len(self.spans_named("Query.Get")), 1)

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

    def test_async_explain_analyze_true_ends_spans_before_exhaustion_metrics(self) -> None:
        async def run() -> None:
            seen_in_wire: list[str] = []
            self.fake.rpc_observers.append(lambda _rpc: seen_in_wire.append(trace.get_current_span().name))

            stream = self.async_cities.stream(explain_options=ExplainOptions(analyze=True))
            self.assertEqual(type(stream).__name__, "AsyncStreamGenerator")
            with self.assertRaises(QueryExplainError):
                await stream.get_explain_metrics()
            self.assertEqual(self.get_finished_spans(), [])

            docs = [d async for d in stream]
            self.assertEqual(len(docs), 2)
            self.assertEqual(seen_in_wire, ["RunQuery"])

            # Spans must already be finished while caller still holds the stream.
            (rpc,) = self.spans_named("RunQuery")
            (query,) = self.spans_named("Query.Get")
            self.assertEqual(query.attributes["gcp.firestore.doc_count"], 2)
            self.assertLessEqual(rpc.end_time, query.end_time)

            metrics = await stream.get_explain_metrics()
            self.assertTrue(metrics.plan_summary.indexes_used)

        asyncio.run(run())

    def test_async_explain_plan_only_traces_get_explain_metrics(self) -> None:
        async def run() -> None:
            planned = self.async_cities.stream(explain_options=ExplainOptions(analyze=False))
            metrics = await planned.get_explain_metrics()
            self.assertTrue(metrics.plan_summary.indexes_used)

            (query,) = self.spans_named("Query.Get")
            self.assertEqual(query.attributes["gcp.firestore.doc_count"], 0)
            self.assertEqual(await planned.get_explain_metrics(), metrics)
            self.assertEqual(len(self.spans_named("Query.Get")), 1)

        asyncio.run(run())

    def test_async_timeout_ends_rpc_before_query_span(self) -> None:
        async def run() -> None:
            transport = self.fake.async_client._firestore_api_internal._client._transport
            original = transport._wrapped_methods["run_query"]

            async def blocking_stream(request, **kwargs):
                async def _gen():
                    yield self.fake._run_query(request).__next__()
                    await asyncio.sleep(5)

                return _gen()

            transport._wrapped_methods["run_query"] = blocking_stream
            try:
                stream = self.async_cities.stream()

                async def drain():
                    async for _ in stream:
                        pass

                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(drain(), timeout=0.05)

                (rpc,) = self.spans_named("RunQuery")
                (query,) = self.spans_named("Query.Get")
                self.assertLessEqual(rpc.end_time, query.end_time)
                self.assertEqual(query.attributes["gcp.firestore.doc_count"], 1)
            finally:
                transport._wrapped_methods["run_query"] = original

        asyncio.run(run())

    def test_foreign_context_aclose_has_no_token_error(self) -> None:
        async def run() -> None:
            with self.tracer.start_as_current_span("request"):
                stream = self.async_cities.stream()
                await stream.__anext__()

            foreign_ctx = contextvars.copy_context()
            await foreign_ctx.run(stream.aclose)

            self.assertFalse(trace.get_current_span().get_span_context().is_valid)
            self.assertFalse(context_api.get_current())
            (rpc,) = self.spans_named("RunQuery")
            (query,) = self.spans_named("Query.Get")
            self.assertLessEqual(rpc.end_time, query.end_time)
            self.assertEqual(query.attributes["gcp.firestore.doc_count"], 1)

        asyncio.run(run())

    def test_async_streaming_rpc_returns_real_coroutine_for_create_task(self) -> None:
        async def run() -> None:
            gapic = self.fake.async_client._firestore_api
            coro = gapic.run_query(
                request={
                    "parent": "projects/demo-project/databases/(default)/documents",
                    "structured_query": {"from": [{"collection_id": "cities"}]},
                }
            )
            self.assertTrue(inspect.iscoroutine(coro))
            self.assertEqual(self.get_finished_spans(), [])
            task = asyncio.create_task(coro)
            stream = await task
            items = [item async for item in stream]
            self.assertEqual(len(items), 2)
            (rpc,) = self.spans_named("RunQuery")
            self.assertEqual(rpc.attributes["gcp.firestore.response_count"], 2)

        asyncio.run(run())

    def test_async_streaming_rpc_preserves_sync_validation_and_request_snapshot(self) -> None:
        gapic = self.fake.async_client._firestore_api
        with self.assertRaises(ValueError):
            gapic.run_query(request={"unknown_field": 1})
        self.assertEqual(self.get_finished_spans(), [])

        async def run() -> None:
            req = {
                "parent": "projects/demo-project/databases/(default)/documents",
                "structured_query": {"from": [{"collection_id": "cities"}]},
            }
            coro = gapic.run_query(request=req)
            req["parent"] = "projects/mutated/databases/(default)/documents"
            stream = await coro
            _ = [item async for item in stream]
            (rpc,) = self.spans_named("RunQuery")
            self.assertEqual(rpc.attributes["gcp.firestore.settings.project_id"], "demo-project")

        asyncio.run(run())

    def test_sync_lazy_span_send_throw_passthrough_and_close_errors(self) -> None:
        recorded_counts: list[int] = []

        def start():
            return self.tracer.start_span("sync.lazy")

        def finish(_span, count: int) -> None:
            recorded_counts.append(count)

        def echo():
            try:
                received = yield "first"
            except ValueError:
                received = "recovered"
            yield f"second:{received}"
            return "done"

        gen = lazy_span(start, echo(), finish)
        self.assertEqual(next(gen), "first")
        self.assertTrue(recorded_counts == [])
        self.assertEqual(gen.throw(ValueError("oops")), "second:recovered")
        with self.assertRaises(StopIteration) as stop:
            gen.send("unused")
        self.assertEqual(stop.exception.value, "done")
        self.assertEqual(recorded_counts, [2])
        self.assertEqual(self.spans_named("sync.lazy")[0].status.status_code, trace.StatusCode.UNSET)

        self.memory_exporter.clear()
        recorded_counts.clear()
        send_gen = lazy_span(start, echo(), finish)
        self.assertEqual(next(send_gen), "first")
        self.assertEqual(send_gen.send("hello"), "second:hello")
        send_gen.close()
        self.assertEqual(recorded_counts, [2])

        # Unrecovered thrown exception records ERROR on the lazy span.
        self.memory_exporter.clear()
        err_gen = lazy_span(start, echo(), finish)
        next(err_gen)
        next(err_gen)
        with self.assertRaises(KeyError):
            err_gen.throw(KeyError("boom"))
        err_span = self.spans_named("sync.lazy")[-1]
        self.assertEqual(err_span.status.status_code, trace.StatusCode.ERROR)
        self.assertEqual(err_span.attributes["error.type"], "KeyError")

        # Passthrough when start() returns None.
        self.memory_exporter.clear()
        passthrough = lazy_span(lambda: None, echo(), finish)
        self.assertEqual(next(passthrough), "first")
        self.assertEqual(passthrough.send("p"), "second:p")
        self.assertEqual(self.spans_named("sync.lazy"), [])

        # Error from inner.close() is raised and recorded if no prior error occurred.
        def failing_close():
            try:
                yield 1
            finally:
                raise RuntimeError("close failed")

        self.memory_exporter.clear()
        fc = lazy_span(start, failing_close(), finish)
        next(fc)
        with self.assertRaises(RuntimeError):
            fc.close()
        self.assertEqual(self.spans_named("sync.lazy")[0].status.status_code, trace.StatusCode.ERROR)

        # Primary body error wins over a secondary close() error.
        class _BothFail:
            def __iter__(self):
                return self

            def __next__(self):
                raise ValueError("primary")

            def close(self):
                raise RuntimeError("secondary")

        self.memory_exporter.clear()
        bf = lazy_span(start, _BothFail(), finish)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            next(bf)
        self.assertEqual(self.spans_named("sync.lazy")[0].attributes["error.type"], "ValueError")

    def test_async_lazy_span_asend_athrow_aclose_passthrough_and_errors(self) -> None:
        async def run() -> None:
            recorded_counts: list[int] = []

            def start():
                return self.tracer.start_span("async.lazy")

            def finish(_span, count: int) -> None:
                recorded_counts.append(count)

            async def inner():
                in_pull = in_lazy_operation()
                try:
                    val = yield f"one:{in_pull}"
                except ValueError:
                    val = "recovered"
                yield f"two:{val}"

            gen = lazy_span_async(start, inner(), finish)
            self.assertFalse(in_lazy_operation())
            self.assertEqual(await gen.__anext__(), "one:True")
            self.assertFalse(in_lazy_operation())
            self.assertEqual(await gen.athrow(ValueError("ok")), "two:recovered")
            with self.assertRaises(StopAsyncIteration):
                await gen.__anext__()
            self.assertEqual(recorded_counts, [2])
            self.assertEqual(self.spans_named("async.lazy")[0].status.status_code, trace.StatusCode.UNSET)
            # Idempotent aclose/athrow on already-exhausted generator.
            await gen.aclose()
            with self.assertRaises(KeyError):
                await gen.athrow(KeyError("after-done"))
            with self.assertRaises(KeyError):
                await gen.athrow(KeyError)
            with self.assertRaises(KeyError):
                await gen.athrow(KeyError, KeyError("two-args"))

            # asend + aclose before first pull + passthrough mode.
            self.memory_exporter.clear()
            gen2 = lazy_span_async(start, inner(), finish)
            self.assertEqual(await gen2.__anext__(), "one:True")
            self.assertEqual(await gen2.asend("sent"), "two:sent")
            await gen2.aclose()
            self.assertEqual(self.spans_named("async.lazy")[0].status.status_code, trace.StatusCode.UNSET)

            self.memory_exporter.clear()
            unstarted = lazy_span_async(start, inner(), finish)
            await unstarted.aclose()
            self.assertEqual(self.spans_named("async.lazy"), [])

            # Passthrough path exercises asend/athrow/aclose without starting a span.
            pt = lazy_span_async(lambda: None, inner(), finish)
            self.assertEqual(await pt.__anext__(), "one:False")
            self.assertEqual(await pt.asend("plain"), "two:plain")
            await pt.aclose()
            pt2 = lazy_span_async(lambda: None, inner(), finish)
            self.assertEqual(await pt2.__anext__(), "one:False")
            self.assertEqual(await pt2.athrow(ValueError("p")), "two:recovered")
            await pt2.aclose()

            # Async RPC error records ERROR once on both RunQuery and Query.Get.
            self.memory_exporter.clear()
            err = RuntimeError("async boom")
            self.fake.fail_next["RunQuery"] = err
            with self.assertRaises(RuntimeError) as raised:
                [d async for d in self.async_cities.stream()]
            self.assertIs(raised.exception, err)
            self.assertEqual(self.spans_named("RunQuery")[0].status.status_code, trace.StatusCode.ERROR)
            self.assertEqual(self.spans_named("Query.Get")[0].status.status_code, trace.StatusCode.ERROR)

        asyncio.run(run())

    def test_tracked_stream_and_operation_state_lifecycle(self) -> None:
        state = OperationState(lazy=False)
        t1 = StreamTracker(self.tracer.start_span("rpc1"))
        t2 = StreamTracker(self.tracer.start_span("rpc2"))
        state.register(t1)
        state.register(t2)
        self.assertIs(t1._owner, state)

        raw_closed: list[bool] = []

        class _SyncRaw:
            custom_attr = 42

            def __iter__(self):
                return self

            def __next__(self):
                return "row"

            def close(self):
                raw_closed.append(True)

        tracked = TrackedStream(_SyncRaw(), t1)
        self.assertEqual(tracked.custom_attr, 42)
        self.assertEqual(next(tracked), "row")
        tracked.close()
        self.assertEqual(raw_closed, [True])
        self.assertIsNone(t1._owner)
        self.assertNotIn(t1, state._children)

        # BaseException aborts without setting ERROR status.
        class _Fatal(BaseException):
            pass

        class _FatalIter:
            def __next__(self):
                raise _Fatal("stop")

        t3 = StreamTracker(self.tracer.start_span("rpc3"))
        state.register(t3)
        with self.assertRaises(_Fatal):
            next(TrackedStream(_FatalIter(), t3))
        self.assertEqual(self.spans_named("rpc3")[0].status.status_code, trace.StatusCode.UNSET)

        t2.item()
        state.end_children(aborted=True)
        self.assertEqual(self.spans_named("rpc2")[0].attributes["gcp.firestore.response_count"], 1)

        # Registering after ended is ignored.
        t4 = StreamTracker(self.tracer.start_span("rpc4"))
        state.register(t4)
        self.assertIsNone(t4._owner)
        t4.end()

    def test_tracked_async_stream_edges(self) -> None:
        async def run() -> None:
            closed: list[str] = []

            class _AsyncRaw:
                tag = "ok"

                def __aiter__(self):
                    return self

                async def __anext__(self):
                    return "item"

                async def aclose(self):
                    closed.append("aclose")

                def cancel(self):
                    closed.append("cancel")
                    return True

            # TrackedAsyncStream.aclose before and after first pull + getattr + cancel.
            t1 = StreamTracker(self.tracer.start_span("rpc.before"))
            s1 = TrackedAsyncStream(_AsyncRaw(), t1)
            self.assertEqual(s1.tag, "ok")
            await s1.aclose()
            self.assertEqual(closed, ["aclose"])
            self.assertEqual(self.spans_named("rpc.before")[0].attributes["gcp.firestore.response_count"], 0)

            t2 = StreamTracker(self.tracer.start_span("rpc.after"))
            s2 = TrackedAsyncStream(_AsyncRaw(), t2)
            self.assertEqual(await s2.__anext__(), "item")
            await s2.aclose()
            self.assertEqual(self.spans_named("rpc.after")[0].attributes["gcp.firestore.response_count"], 1)

            t_cancel = StreamTracker(self.tracer.start_span("rpc.cancel"))
            s_cancel = TrackedAsyncStream(_AsyncRaw(), t_cancel)
            self.assertTrue(s_cancel.cancel())
            self.assertEqual(self.spans_named("rpc.cancel")[0].attributes["gcp.firestore.response_count"], 0)

            # BaseException during async pull aborts without ERROR.
            class _Fatal(BaseException):
                pass

            class _FatalAsync:
                def __aiter__(self):
                    return self

                async def __anext__(self):
                    raise _Fatal("halt")

            t_fatal = StreamTracker(self.tracer.start_span("rpc.fatal"))
            with self.assertRaises(_Fatal):
                await TrackedAsyncStream(_FatalAsync(), t_fatal).__anext__()
            self.assertEqual(self.spans_named("rpc.fatal")[0].status.status_code, trace.StatusCode.UNSET)

            # TrackedAsyncStream.cancel without a cancel attribute returns None and ends the span.
            class _NoCancelAsync:
                def __aiter__(self):
                    return self

                async def __anext__(self):
                    raise StopAsyncIteration

            t_nocancel = StreamTracker(self.tracer.start_span("rpc.nocancel"))
            self.assertIsNone(TrackedAsyncStream(_NoCancelAsync(), t_nocancel).cancel())
            self.assertEqual(self.spans_named("rpc.nocancel")[0].attributes["gcp.firestore.response_count"], 0)

        asyncio.run(run())

    def test_tracked_stream_cancel(self) -> None:
        cancelled: list[bool] = []

        class _Cancellable:
            def __iter__(self):
                return self

            def __next__(self):
                return "row"

            def cancel(self):
                cancelled.append(True)
                return "cancelled"

        t1 = StreamTracker(self.tracer.start_span("sync.cancel"))
        s1 = TrackedStream(_Cancellable(), t1)
        self.assertEqual(next(s1), "row")
        self.assertEqual(s1.cancel(), "cancelled")
        self.assertEqual(cancelled, [True])
        self.assertEqual(self.spans_named("sync.cancel")[0].attributes["gcp.firestore.response_count"], 1)

        class _Uncancellable:
            def __iter__(self):
                return self

            def __next__(self):
                raise StopIteration

        t2 = StreamTracker(self.tracer.start_span("sync.nocancel"))
        self.assertIsNone(TrackedStream(_Uncancellable(), t2).cancel())
        self.assertEqual(self.spans_named("sync.nocancel")[0].attributes["gcp.firestore.response_count"], 0)

    def test_async_lazy_generator_athrow_aclose_and_error_edges(self) -> None:
        async def run() -> None:
            def start():
                return self.tracer.start_span("async.edge")

            def finish(span, count: int) -> None:
                span.set_attribute("test.count", count)

            async def one_item():
                yield "only"

            # athrow argument normalization on closed generator: 0 args, non-exception, 2 args, 3 args with tb.
            done = lazy_span_async(start, one_item(), finish)
            self.assertEqual(await done.__anext__(), "only")
            with self.assertRaises(StopAsyncIteration):
                await done.__anext__()
            with self.assertRaises(StopAsyncIteration):
                await done.asend(None)

            with self.assertRaisesRegex(TypeError, "athrow expected at least 1 argument, got 0"):
                await done.athrow()
            with self.assertRaisesRegex(
                TypeError, "exceptions must be classes or instances deriving from BaseException"
            ):
                await done.athrow("not-an-exception")
            with self.assertRaises(ValueError) as val_exc:
                await done.athrow(ValueError, "payload")
            self.assertEqual(val_exc.exception.args, ("payload",))
            exact = ValueError("exact")
            with self.assertRaises(ValueError) as exact_exc:
                await done.athrow(ValueError, exact)
            self.assertIs(exact_exc.exception, exact)

            tb = None
            try:
                raise RuntimeError("origin")
            except RuntimeError:
                tb = sys.exc_info()[2]
            try:
                await done.athrow(ValueError, "with-tb", tb)
            except ValueError as err:
                chain = []
                cur = err.__traceback__
                while cur is not None:
                    chain.append(cur)
                    cur = cur.tb_next
                self.assertIn(tb, chain)
            else:
                self.fail("Expected ValueError")

            # athrow before first pull: inner with athrow vs plain AsyncIterator without athrow.
            self.memory_exporter.clear()
            unstarted_with = lazy_span_async(start, one_item(), finish)
            with self.assertRaises(KeyError):
                await unstarted_with.athrow(KeyError("before-start"))
            with self.assertRaises(StopAsyncIteration):
                await unstarted_with.__anext__()
            self.assertEqual(self.spans_named("async.edge"), [])

            class _PlainAsyncIter:
                def __aiter__(self):
                    return self

                async def __anext__(self):
                    return "x"

            unstarted_plain = lazy_span_async(start, _PlainAsyncIter(), finish)
            with self.assertRaises(KeyError):
                await unstarted_plain.athrow(KeyError("plain"))
            with self.assertRaises(StopAsyncIteration):
                await unstarted_plain.__anext__()
            await lazy_span_async(start, _PlainAsyncIter(), finish).aclose()
            self.assertEqual(self.spans_named("async.edge"), [])

            # aclose() propagating inner aclose() failure records ERROR on the span.
            async def failing_aclose():
                try:
                    yield "item"
                finally:
                    raise RuntimeError("aclose boom")

            self.memory_exporter.clear()
            gen_close_err = lazy_span_async(start, failing_aclose(), finish)
            self.assertEqual(await gen_close_err.__anext__(), "item")
            with self.assertRaisesRegex(RuntimeError, "aclose boom"):
                await gen_close_err.aclose()
            close_span = self.spans_named("async.edge")[0]
            self.assertEqual(close_span.status.status_code, trace.StatusCode.ERROR)
            self.assertEqual(close_span.attributes["error.type"], "RuntimeError")
            self.assertEqual(close_span.attributes["test.count"], 1)

            # Secondary aclose() error after exhaustion or body error is suppressed.
            class _CloseFailsOnEnd:
                def __init__(self, fail_pull: BaseException | None = None) -> None:
                    self.fail_pull = fail_pull
                    self.closed = False

                def __aiter__(self):
                    return self

                async def __anext__(self):
                    if self.fail_pull is not None:
                        raise self.fail_pull
                    raise StopAsyncIteration

                async def aclose(self):
                    self.closed = True
                    raise RuntimeError("secondary close")

            self.memory_exporter.clear()
            end_inner = _CloseFailsOnEnd()
            with self.assertRaises(StopAsyncIteration):
                await lazy_span_async(start, end_inner, finish).__anext__()
            self.assertTrue(end_inner.closed)
            self.assertEqual(self.spans_named("async.edge")[0].status.status_code, trace.StatusCode.UNSET)

            self.memory_exporter.clear()
            err_inner = _CloseFailsOnEnd(ValueError("primary"))
            with self.assertRaisesRegex(ValueError, "primary"):
                await lazy_span_async(start, err_inner, finish).__anext__()
            self.assertTrue(err_inner.closed)
            self.assertEqual(self.spans_named("async.edge")[0].attributes["error.type"], "ValueError")

            # Non-Exception BaseException during pull ends span without ERROR and closes inner.
            class _Fatal(BaseException):
                pass

            self.memory_exporter.clear()
            fatal_inner = _CloseFailsOnEnd(_Fatal("abort"))
            with self.assertRaises(_Fatal):
                await lazy_span_async(start, fatal_inner, finish).__anext__()
            self.assertTrue(fatal_inner.closed)
            self.assertEqual(self.spans_named("async.edge")[0].status.status_code, trace.StatusCode.UNSET)

            # GeneratorExit during pull ends span synchronously without ERROR.
            self.memory_exporter.clear()
            gexit_inner = _CloseFailsOnEnd(GeneratorExit())
            with self.assertRaises(GeneratorExit):
                await lazy_span_async(start, gexit_inner, finish).__anext__()
            self.assertFalse(gexit_inner.closed)
            self.assertEqual(self.spans_named("async.edge")[0].status.status_code, trace.StatusCode.UNSET)

        asyncio.run(run())

    def test_async_streaming_rpc_uninstrument_before_await_and_await_failure(self) -> None:
        async def run() -> None:
            gapic = self.fake.async_client._firestore_api
            req = {
                "parent": "projects/demo-project/databases/(default)/documents",
                "structured_query": {"from": [{"collection_id": "cities"}]},
            }
            coro = gapic.run_query(request=req)
            FirestoreInstrumentor().uninstrument()
            try:
                stream = await coro
                items = [item async for item in stream]
                self.assertEqual(len(items), 2)
                self.assertEqual(self.get_finished_spans(), [])
            finally:
                FirestoreInstrumentor().instrument(tracer_provider=self.tracer_provider)

            # Error raised while awaiting the streaming RPC ends the span with ERROR.
            transport = self.fake.async_client._firestore_api_internal._client._transport
            original = transport._wrapped_methods["run_query"]

            async def failing_dial(_request, **_kwargs):
                raise RuntimeError("dial failed")

            transport._wrapped_methods["run_query"] = failing_dial
            try:
                with self.assertRaisesRegex(RuntimeError, "dial failed"):
                    await gapic.run_query(request=req)
            finally:
                transport._wrapped_methods["run_query"] = original
            (rpc,) = self.spans_named("RunQuery")
            self.assertEqual(rpc.status.status_code, trace.StatusCode.ERROR)
            self.assertEqual(rpc.attributes["error.type"], "RuntimeError")

        asyncio.run(run())
