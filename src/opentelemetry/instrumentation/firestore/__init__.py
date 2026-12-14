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
from opentelemetry.trace import TracerProvider, get_tracer

from . import _patches
from ._attributes import get_attributes, set_attributes, use_attributes
from ._recorder import Recorder
from .package import _instruments
from .version import __version__

__all__ = [
    "FirestoreInstrumentor",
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
        tracer_provider: TracerProvider | None = None,
        peer_service: str | None = None,
        record_document_paths: bool = False,
        **kwargs: Any,
    ) -> None:
        """Instrument Firestore.

        Args:
            tracer_provider: Defaults to the global provider.
            peer_service: Value for the ``peer.service`` attribute.
            record_document_paths: Adds ``gcp.firestore.document_path`` to
                document operations. Off by default because paths often
                contain user IDs.
        """
        super().instrument(
            tracer_provider=tracer_provider,
            peer_service=peer_service,
            record_document_paths=record_document_paths,
            **kwargs,
        )

    def _instrument(self, **kwargs: Any) -> None:
        tracer = get_tracer(__name__, __version__, tracer_provider=kwargs.get("tracer_provider"))
        _patches.instrument(
            Recorder(
                tracer,
                peer_service=kwargs.get("peer_service"),
                record_document_paths=bool(kwargs.get("record_document_paths")),
            )
        )

    def _uninstrument(self, **kwargs: Any) -> None:
        _patches.uninstrument()
