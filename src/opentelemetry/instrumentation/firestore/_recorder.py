"""Starts spans and builds their attributes, for operation and RPC spans."""

from __future__ import annotations

import re
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Literal, cast

from opentelemetry.trace import Link, Span, SpanKind, Status, StatusCode, Tracer
from opentelemetry.util.types import AttributeValue

from ._attributes import get_attributes

# The database semantic conventions do not list Firestore yet. This follows
# the values they do list for cloud databases: gcp.spanner, aws.dynamodb,
# azure.cosmosdb.
DB_SYSTEM_NAME = "gcp.firestore"

RpcSpans = Literal["span", "event"]
RequestHook = Callable[[Span, Any, tuple[Any, ...], Mapping[str, Any]], None]
ResponseHook = Callable[[Span, Any, Any], None]

_DATABASE = re.compile(r"projects/(?P<project>[^/]+)/databases/(?P<database>[^/]+)")


def _with_port(host: str | None) -> str | None:
    """The client keeps its endpoint without the port, but the GAPIC transport
    (and so every RPC span) adds :443; operation spans follow the transport."""
    if host is None or host.rsplit("]", 1)[-1].count(":") == 1:
        return host
    return f"{host}:443"


@dataclass(frozen=True)
class Target:
    """Where a call goes: the parts of the client settings every span carries."""

    project: str | None
    database: str | None
    host: str | None

    @classmethod
    def of_client(cls, client: Any) -> Target:
        """From a handwritten ``Client`` or ``AsyncClient``."""
        return cls(
            project=getattr(client, "project", None),
            database=getattr(client, "_database", None),
            host=_with_port(getattr(client, "_target", None)),
        )

    @classmethod
    def of_request(cls, gapic_client: Any, request: Any) -> Target:
        """From a generated ``FirestoreClient`` call.

        Every Firestore request names its database in ``database``,
        ``parent`` or ``name``.
        """
        match = None
        for field in ("database", "parent", "name"):
            value = _field(request, field)
            if isinstance(value, str) and (match := _DATABASE.search(value)):
                break
        transport = getattr(gapic_client, "_transport", None)
        return cls(
            project=match["project"] if match else None,
            database=match["database"] if match else None,
            host=getattr(transport, "_host", None),
        )


def _field(request: Any, name: str) -> Any:
    if isinstance(request, Mapping):
        return cast("Mapping[str, Any]", request).get(name)
    return getattr(request, name, None)


class Recorder:
    def __init__(
        self,
        tracer: Tracer,
        *,
        rpc_spans: RpcSpans = "span",
        peer_service: str | None = None,
        record_document_paths: bool = False,
        request_hook: RequestHook | None = None,
        response_hook: ResponseHook | None = None,
    ) -> None:
        self.tracer = tracer
        self.rpc_spans = rpc_spans
        self.peer_service = peer_service
        self.record_document_paths = record_document_paths
        self.request_hook = request_hook
        self.response_hook = response_hook

    def attributes(
        self,
        name: str,
        target: Target,
        extra: Mapping[str, AttributeValue] | None = None,
    ) -> dict[str, AttributeValue]:
        """Common attributes, then ``extra``, then the user's, which win."""
        attributes: dict[str, AttributeValue] = {
            "db.system.name": DB_SYSTEM_NAME,
            "db.operation.name": name,
        }
        if target.project and target.database:
            attributes["gcp.resource.name"] = (
                f"//firestore.googleapis.com/projects/{target.project}/databases/{target.database}"
            )
            attributes["gcp.firestore.settings.project_id"] = target.project
            attributes["gcp.firestore.settings.database_id"] = target.database
        if target.host:
            attributes["gcp.firestore.settings.host"] = target.host
        if self.peer_service:
            attributes["peer.service"] = self.peer_service
        if extra:
            attributes.update(extra)
        attributes.update(get_attributes())
        return attributes

    def start_span(self, name: str, kind: SpanKind, attributes: Mapping[str, AttributeValue]) -> Span:
        """Start a span without making it current.

        Lazy results attach it only while they produce the next item, never
        across a ``yield``.
        """
        return self.tracer.start_span(name, kind=kind, attributes=attributes)

    @contextmanager
    def operation(
        self, name: str, attributes: Mapping[str, AttributeValue], links: Sequence[Link] = ()
    ) -> Generator[Span, None, None]:
        with self.tracer.start_as_current_span(
            name,
            kind=SpanKind.INTERNAL,
            attributes=attributes,
            links=links,
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            try:
                yield span
            except Exception as exc:
                record_error(span, exc)
                raise


def record_error(span: Span, exc: BaseException) -> None:
    if span.is_recording():
        span.record_exception(exc)
        span.set_status(Status(StatusCode.ERROR, f"{type(exc).__name__}: {exc}"))
        span.set_attribute("error.type", error_type(exc))


def error_type(exc: BaseException) -> str:
    """The exception's class name with its module, as the SDK writes exception.type.

    Built-in exceptions keep their bare name (``ValueError``, not ``builtins.ValueError``).
    """
    cls = type(exc)
    if cls.__module__ == "builtins":
        return cls.__qualname__
    return f"{cls.__module__}.{cls.__qualname__}"
