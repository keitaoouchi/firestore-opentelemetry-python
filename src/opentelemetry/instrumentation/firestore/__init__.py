"""OpenTelemetry instrumentation for `google-cloud-firestore`_.

.. _google-cloud-firestore: https://pypi.org/project/google-cloud-firestore/

Usage
-----

.. code:: python

    from google.cloud import firestore
    from opentelemetry.instrumentation.firestore import FirestoreInstrumentor

    FirestoreInstrumentor().instrument()

    db = firestore.Client()
    db.collection("users").document("alice").get()

Or with no code change: ``opentelemetry-instrument python app.py``.

Every public call gets an operation span (``DocumentReference.Get``,
``Query.Get``, ``Transaction.Run``, ...) and every RPC a child span
(``BatchGetDocuments``, ``RunQuery``, ``Commit``, ...), in sync and async code.

Adding attributes
-----------------

.. code:: python

    from opentelemetry.instrumentation import firestore as fs

    with fs.use_attributes({"app.tenant_id": tenant.id}):
        doc_ref.get()   # every Firestore span here gets app.tenant_id
"""

from __future__ import annotations

from collections.abc import Collection
from typing import Any

from opentelemetry.instrumentation.instrumentor import BaseInstrumentor
from opentelemetry.trace import get_tracer

from . import _patches
from ._attributes import get_attributes, set_attributes, use_attributes
from ._recorder import Recorder, RequestHook, ResponseHook, RpcSpans
from .package import _instruments
from .version import __version__

__all__ = [
    "FirestoreInstrumentor",
    "RequestHook",
    "ResponseHook",
    "RpcSpans",
    "get_attributes",
    "set_attributes",
    "use_attributes",
]


class FirestoreInstrumentor(BaseInstrumentor):
    """Instruments ``google.cloud.firestore`` sync and async clients."""

    def instrumentation_dependencies(self) -> Collection[str]:
        return _instruments

    def instrument(
        self,
        *,
        tracer_provider: Any = None,
        rpc_spans: RpcSpans = "span",
        peer_service: str | None = None,
        record_document_paths: bool = False,
        request_hook: RequestHook | None = None,
        response_hook: ResponseHook | None = None,
        **kwargs: Any,
    ) -> None:
        """Instrument Firestore.

        Args:
            tracer_provider: Defaults to the global provider.
            rpc_spans: ``"span"`` emits each RPC as a child span. ``"event"``
                records RPCs as events on the operation span instead, like
                the Node.js client, for fewer spans.
            peer_service: Value for the ``peer.service`` attribute.
            record_document_paths: Adds ``gcp.firestore.document_path`` to
                document operations. Off by default because paths often
                contain user IDs.
            request_hook: Called as ``hook(span, instance, args, kwargs)``
                when an operation span starts.
            response_hook: Called as ``hook(span, instance, result)`` before
                an operation span ends. Lazy results (queries, listings)
                pass ``None`` as the result.
        """
        super().instrument(
            tracer_provider=tracer_provider,
            rpc_spans=rpc_spans,
            peer_service=peer_service,
            record_document_paths=record_document_paths,
            request_hook=request_hook,
            response_hook=response_hook,
            **kwargs,
        )

    def _instrument(self, **kwargs: Any) -> None:
        rpc_spans = kwargs.get("rpc_spans") or "span"
        if rpc_spans not in ("span", "event"):
            rpc_spans = "span"
        tracer = get_tracer(__name__, __version__, tracer_provider=kwargs.get("tracer_provider"))
        _patches.instrument(
            Recorder(
                tracer,
                rpc_spans=rpc_spans,
                peer_service=kwargs.get("peer_service"),
                record_document_paths=bool(kwargs.get("record_document_paths")),
                request_hook=kwargs.get("request_hook"),
                response_hook=kwargs.get("response_hook"),
            )
        )

    def _uninstrument(self, **kwargs: Any) -> None:
        _patches.uninstrument()
