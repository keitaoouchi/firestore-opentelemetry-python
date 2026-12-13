"""Starts spans and builds their attributes, for operation and RPC spans."""

from __future__ import annotations

import re
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Literal, cast

from opentelemetry.trace import Link, Span, SpanKind, Status, StatusCode, Tracer
from opentelemetry.util.types import AttributeValue

from opentelemetry import context as context_api

from ._attributes import get_attributes

# The database semantic conventions do not list Firestore yet. This follows
# the values they do list for cloud databases: gcp.spanner, aws.dynamodb,
# azure.cosmosdb.
DB_SYSTEM_NAME = "gcp.firestore"

RpcSpans = Literal["span", "event"]
RequestHook = Callable[[Span, Any, tuple[Any, ...], Mapping[str, Any]], None]
ResponseHook = Callable[[Span, Any, Any], None]

_DATABASE = re.compile(r"projects/(?P<project>[^/]+)/databases/(?P<database>[^/]+)")
_SCHEME = re.compile(r"^https?://", re.IGNORECASE)

# Stored on the active OpenTelemetry Context for the enclosing operation so
# nested lazy reads deduplicate and child streaming RPCs close deterministically
# before the operation span ends.
OPERATION_STATE = context_api.create_key("firestore-operation-state")


class OperationState:
    """Tracks child stream trackers owned by a single Firestore operation."""

    def __init__(self, *, lazy: bool = False) -> None:
        self.lazy = lazy
        self.ended = False
        self._children: list[Any] = []

    def register(self, child: Any) -> None:
        if not self.ended and child not in self._children:
            self._children.append(child)
            child.set_owner(self)

    def unregister(self, child: Any) -> None:
        try:
            self._children.remove(child)
        except ValueError:
            pass

    def end_children(self, *, aborted: bool = False) -> None:
        self.ended = True
        while self._children:
            self._children.pop().end(aborted=aborted)


def _with_port(host: str | None) -> str | None:
    """Normalize client endpoints to match the GAPIC transport host:port format."""
    if not host:
        return None
    cleaned = _SCHEME.sub("", host).split("/", 1)[0]
    if not cleaned:
        return None
    if cleaned.startswith("["):
        return cleaned if cleaned.rsplit("]", 1)[-1].startswith(":") else f"{cleaned}:443"
    if cleaned.count(":") > 1:
        return f"[{cleaned}]:443"
    if ":" in cleaned:
        return cleaned
    return f"{cleaned}:443"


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
        """From a generated ``FirestoreClient`` or ``FirestoreAsyncClient`` call.

        Every Firestore request names its database in ``database``,
        ``parent`` or ``name``.
        """
        match = None
        for field in ("database", "parent", "name"):
            value = _field(request, field)
            if isinstance(value, str) and (match := _DATABASE.search(value)):
                break
        transport = getattr(gapic_client, "transport", None) or getattr(gapic_client, "_transport", None)
        return cls(
            project=match["project"] if match else None,
            database=match["database"] if match else None,
            host=_with_port(getattr(transport, "_host", None)),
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
        state = OperationState(lazy=False)
        token = context_api.attach(context_api.set_value(OPERATION_STATE, state))
        try:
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
                    state.end_children(aborted=False)
                except BaseException as exc:
                    state.end_children(aborted=True)
                    if isinstance(exc, Exception):
                        record_error(span, exc)
                    raise
                finally:
                    state.end_children(aborted=True)
        finally:
            context_api.detach(token)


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
