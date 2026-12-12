"""Attributes that users put in the current context for Firestore spans.

The three functions mirror OpenTelemetry Python's own vocabulary:
``get_baggage`` / ``set_baggage`` (which returns a new Context) and
``use_span`` (a context manager). The values live in the OpenTelemetry
Context, so they follow the code through ``contextvars`` and do not leak to
other threads or asyncio tasks.
"""

from __future__ import annotations

from collections.abc import Generator, Mapping
from contextlib import contextmanager
from types import MappingProxyType
from typing import cast

from opentelemetry.context import Context
from opentelemetry.util.types import AttributeValue

from opentelemetry import context as context_api

_ATTRIBUTES_KEY = context_api.create_key("firestore-attributes")

_EMPTY: Mapping[str, AttributeValue] = MappingProxyType({})


def get_attributes(context: Context | None = None) -> Mapping[str, AttributeValue]:
    """Return the attributes set for Firestore spans in ``context``.

    Defaults to the current context. The mapping is read-only.
    """
    value = context_api.get_value(_ATTRIBUTES_KEY, context)
    return cast("Mapping[str, AttributeValue]", value) if isinstance(value, Mapping) else _EMPTY


def set_attributes(attributes: Mapping[str, AttributeValue], context: Context | None = None) -> Context:
    """Return a new Context whose Firestore spans get ``attributes``.

    Merges over attributes already set in ``context``. Like
    ``opentelemetry.baggage.set_baggage``, this does not change the current
    context; attach the result, or pass it to code that runs elsewhere.
    """
    merged = {**get_attributes(context), **attributes}
    return context_api.set_value(_ATTRIBUTES_KEY, MappingProxyType(merged), context)


@contextmanager
def use_attributes(attributes: Mapping[str, AttributeValue]) -> Generator[None, None, None]:
    """Add ``attributes`` to every Firestore span started inside the block.

    Works the same in sync and async code::

        with use_attributes({"app.tenant_id": tenant.id}):
            doc_ref.get()
    """
    token = context_api.attach(set_attributes(attributes))
    try:
        yield
    finally:
        context_api.detach(token)
