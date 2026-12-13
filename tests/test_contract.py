"""The contract with google-cloud-firestore internals the instrumentation relies on.

When an upgrade breaks one of these, the instrumentation would silently stop
producing spans; this suite turns that into a failing test instead.
"""

from __future__ import annotations

import importlib
import inspect
from collections.abc import AsyncGenerator, Generator

import pytest
from google.cloud.firestore_v1 import async_stream_generator, stream_generator
from google.cloud.firestore_v1.async_query import AsyncCollectionGroup
from google.cloud.firestore_v1.async_transaction import _AsyncTransactional
from google.cloud.firestore_v1.base_client import BaseClient
from google.cloud.firestore_v1.base_transaction import BaseTransaction
from google.cloud.firestore_v1.bulk_writer import BulkWriter
from google.cloud.firestore_v1.query import CollectionGroup
from google.cloud.firestore_v1.services.firestore.async_client import FirestoreAsyncClient
from google.cloud.firestore_v1.services.firestore.client import FirestoreClient
from google.cloud.firestore_v1.transaction import _Transactional

from opentelemetry.instrumentation.firestore._patches import OPERATIONS, RPCS, available


def _require(entry) -> None:
    if not available(entry):
        pytest.skip(f"not in this google-cloud-firestore; expected from {entry.since}")


@pytest.mark.parametrize("op", OPERATIONS, ids=lambda op: f"{op.module}:{op.method}")
def test_every_wrapped_method_exists(op):
    _require(op)
    owner = getattr(importlib.import_module(op.module), op.owner)
    assert callable(inspect.getattr_static(owner, op.attribute))


@pytest.mark.parametrize("rpc, target", [pytest.param(rpc, t, id=t[1]) for rpc in RPCS for t in rpc.targets()])
def test_every_wrapped_rpc_exists(rpc, target):
    _require(rpc)
    module, method = target
    owner, attr = method.split(".")
    assert callable(inspect.getattr_static(getattr(importlib.import_module(module), owner), attr))


@pytest.mark.parametrize(
    "module, owner",
    [
        ("query", "Query"),
        ("async_query", "AsyncQuery"),
        ("aggregation", "AggregationQuery"),
        ("async_aggregation", "AsyncAggregationQuery"),
    ],
)
def test_get_is_built_on_stream(module, owner):
    """Only stream() is wrapped; get() must go through it to be traced."""
    cls = getattr(importlib.import_module(f"google.cloud.firestore_v1.{module}"), owner)
    assert "self.stream(" in inspect.getsource(cls.get)


def test_stream_generators_expose_generator_and_explain_protocol():
    assert issubclass(stream_generator.StreamGenerator, Generator)
    assert issubclass(async_stream_generator.AsyncStreamGenerator, AsyncGenerator)
    sync_instance = stream_generator.StreamGenerator(iter(()), None)
    async_instance = async_stream_generator.AsyncStreamGenerator(iter(()), None)  # type: ignore[arg-type]
    for instance in (sync_instance, async_instance):
        assert hasattr(instance, "explain_options")
        assert callable(instance.get_explain_metrics)


def test_gapic_clients_expose_transport_for_target_attributes():
    assert isinstance(inspect.getattr_static(FirestoreClient, "transport"), property)
    assert isinstance(inspect.getattr_static(FirestoreAsyncClient, "transport"), property)


def test_partition_queries_are_generators():
    """The span opens on the first partition and closes on the last."""
    assert inspect.isgeneratorfunction(CollectionGroup.get_partitions)
    assert inspect.isasyncgenfunction(AsyncCollectionGroup.get_partitions)


def test_client_settings_used_for_attributes():
    assert isinstance(inspect.getattr_static(BaseClient, "_target"), property)
    assert "self._database = database" in inspect.getsource(BaseClient.__init__)


def test_transaction_state_used_for_attributes_and_retries():
    source = inspect.getsource(BaseTransaction.__init__)
    assert "_max_attempts" in source and "_read_only" in source
    for cls in (_Transactional, _AsyncTransactional):
        assert "self._pre_commit(" in inspect.getsource(cls.__call__)
        assert "self.retry_id" in inspect.getsource(cls._pre_commit)


@pytest.mark.parametrize("op", [op for op in OPERATIONS if op.in_transaction], ids=lambda op: op.method)
def test_transaction_argument_is_still_called_transaction(op):
    owner = getattr(importlib.import_module(op.module), op.owner)
    assert "transaction" in inspect.signature(inspect.getattr_static(owner, op.attribute)).parameters


@pytest.mark.parametrize("op", [op for op in OPERATIONS if op.by_target], ids=lambda op: op.method)
def test_transaction_get_takes_ref_or_query(op):
    owner = getattr(importlib.import_module(op.module), op.owner)
    parameters = list(inspect.signature(inspect.getattr_static(owner, op.attribute)).parameters)
    assert parameters[1] == "ref_or_query"


def test_bulk_writer_hands_batches_and_operations_to_send_batch():
    parameters = list(inspect.signature(inspect.unwrap(BulkWriter._send_batch)).parameters)
    assert parameters[1:3] == ["batch", "operations"]
    assert "batch.commit()" in inspect.getsource(BulkWriter._send)
