# firestore-opentelemetry (Python)

OpenTelemetry instrumentation for [google-cloud-firestore](https://pypi.org/project/google-cloud-firestore/).

> Status: early development.

> Development happens in the [firestore-opentelemetry](https://github.com/keitaoouchi/firestore-opentelemetry) monorepo, next to the Ruby,
> Python and PHP packages. Its `python/` directory is mirrored, read-only, to
> [firestore-opentelemetry-python](https://github.com/keitaoouchi/firestore-opentelemetry-python). Please open issues and pull requests in the monorepo.

> Note on namespaces: this package installs into `opentelemetry.instrumentation.firestore` and
> registers the `firestore` entry point to match opentelemetry-python-contrib. It cannot be
> installed alongside an official `opentelemetry-instrumentation-firestore` package if one is
> published in the future.

It emits two layers of spans, using the same span names and `gcp.firestore.*` attributes
as the official Java and Node.js clients and the [Ruby gem](https://github.com/keitaoouchi/firestore-opentelemetry-ruby):

```
DocumentReference.Set          (internal)  operation span: one per public API call
└─ Batch.Commit                (internal)
   └─ Commit                   (client)    RPC span: one per call of the generated client, retries included
```

Sync (`firestore.Client`) and async (`firestore.AsyncClient`) code are both covered.

## Requirements

- Python 3.10 or later
- google-cloud-firestore 2.20.0 or later (the oldest release that passes the contract tests)

## Installation

```sh
pip install firestore-opentelemetry
```

## Usage

```python
from opentelemetry.instrumentation.firestore import FirestoreInstrumentor

FirestoreInstrumentor().instrument()
```

or, with no code change, `opentelemetry-instrument python app.py`. Your Firestore code does not change.
Disable it with `OTEL_PYTHON_DISABLED_INSTRUMENTATIONS=firestore`, and remove it again with
`FirestoreInstrumentor().uninstrument()`.

### Options

| Keyword | Default | Description |
|---|---|---|
| `tracer_provider` | global | The `TracerProvider` to use. |
| `peer_service` | `None` | Value for the `peer.service` attribute. |
| `record_document_paths` | `False` | Adds `gcp.firestore.document_path` to document operations. Off by default because paths often contain user IDs. |

### Adding attributes

The three functions follow OpenTelemetry Python's own `get_baggage` / `set_baggage` / `use_span`:

```python
from opentelemetry import context
from opentelemetry.instrumentation import firestore as fs

with fs.use_attributes({"app.tenant_id": tenant.id}):
    db.document(f"users/{uid}").get()  # every Firestore span here gets app.tenant_id

ctx = fs.set_attributes({"app.job": "nightly"})  # returns a new Context; the current one is unchanged
token = context.attach(ctx)

fs.get_attributes()  # the attributes in the current context
```

User-supplied attributes take precedence over generated ones.

## What gets traced

| Span | Kind | Methods (sync and async) |
|---|---|---|
| `DocumentReference.Get` / `.Create` / `.Set` / `.Update` / `.Delete` | internal | `DocumentReference.get`, `.create`, `.set`, `.update`, `.delete` |
| `DocumentReference.ListCollections` | internal | `DocumentReference.collections`, when iterated |
| `CollectionReference.Add` / `.ListDocuments` | internal | `CollectionReference.add`, `.list_documents` |
| `Query.Get` | internal | `Query.get` and `.stream` (and the same on collections), when iterated |
| `AggregationQuery.Get` | internal | `AggregationQuery.get` and `.stream`, when iterated |
| `PartitionQuery` | internal | `CollectionGroup.get_partitions`, when iterated |
| `Batch.Commit` | internal | `WriteBatch.commit` |
| `Transaction.Run` | internal | a function decorated with `@firestore.transactional` / `@firestore.async_transactional` |
| `Transaction.Commit` / `.Rollback` | internal | the commit, and the rollback after a failure, of a `@firestore.transactional` / `@firestore.async_transactional` function |
| `Transaction.Get.Document` / `.Query` / `.Documents` / `.AggregationQuery` | internal | `Transaction.get`, `.get_all`, and reads given `transaction=` (`DocumentReference.get`, `Query.get` / `.stream`, `AggregationQuery.get` / `.stream`, `Client.get_all`), when iterated |
| `BatchGetDocuments`, `RunQuery`, `RunAggregationQuery`, `ListDocuments`, `ListCollectionIds`, `PartitionQuery`, `ExecutePipeline` (google-cloud-firestore 2.22.0 and later), `BeginTransaction`, `Commit`, `Rollback`, `BatchWrite` | client | every call of the generated `FirestoreClient` / `FirestoreAsyncClient` |

Which operations get a span, and why, is decided for all languages at once; see
[Supported operations](https://github.com/keitaoouchi/firestore-opentelemetry#supported-operations). `BulkWriter`,
vector queries (`find_nearest`), and pipelines (`client.pipeline()`) get RPC spans only. The internal
`PartitionQuery` span holds a client span of the same name.

A read inside a transaction gets one span, named for what it reads, whichever way it is called:
`transaction.get(doc_ref)` and `doc_ref.get(transaction=transaction)` both produce
`Transaction.Get.Document`. Outside a transaction, `Client.get_all` has no counterpart in the
other clients and produces only its `BatchGetDocuments` RPC span.

### Lazy results

`stream()` returns a generator that runs the query when it is first iterated. The `Query.Get`
span starts then, so it is parented to whatever span is current while you read the results,
and it ends when the results run out, raise, or the generator is explicitly closed (`close()` /
`aclose()`). Abandoning a started stream without exhausting or closing it does not close the span
via GC finalizers.

The span is made current only while each result is fetched, never across a `yield`. A span
held current across a `yield` would stay attached while the generator is suspended, and closing
the generator later would restore a context whose span has already ended.

## Attributes

| Attribute | Spans | Value |
|---|---|---|
| `db.system.name` | all | `gcp.firestore` |
| `db.operation.name` | all | the span name, e.g. `DocumentReference.Get` or `RunQuery` |
| `db.collection.name` | document, collection and query operations | the collection ID, e.g. `notes` for `users/alice/notes/n1` |
| `gcp.resource.name` | all | `//firestore.googleapis.com/projects/{project}/databases/{database}` |
| `gcp.firestore.settings.project_id` / `.database_id` / `.host` | all | from the client's settings; the host includes the port, e.g. `firestore.googleapis.com:443` |
| `gcp.firestore.doc_count` | `Query.Get`, `Transaction.Get.Query`, `.Documents`, `.Document` | documents returned |
| `gcp.firestore.response_count` | streaming RPC spans | responses received |
| `gcp.firestore.document_path` | document operations | only with `record_document_paths=True` |
| `peer.service` | all | only with `peer_service` set |
| `error.type` | failed spans | the exception's qualified class name |

## Not yet

- `recursive_delete` gets RPC spans only.

## Development

```sh
python -m venv .venv && .venv/bin/pip install -e . --group test --group lint
.venv/bin/pytest                      # unit tests: the real library on a fake transport
.venv/bin/ruff check && .venv/bin/ruff format --check   # lint and formatting
.venv/bin/pyright                     # type check (strict)

# integration tests against the Firestore emulator
npx firebase-tools setup:emulators:firestore
java -jar ~/.cache/firebase/emulators/cloud-firestore-emulator-*.jar --host=127.0.0.1 --port=8086 &
FIRESTORE_EMULATOR_HOST=127.0.0.1:8086 .venv/bin/pytest tests/integration
```

The unit tests run the real google-cloud-firestore code down to the generated client and replace
only the transport, so no emulator is needed. The integration suite includes a contract test that
every method the instrumentation wraps still exists upstream.

Mutation testing checks the unit tests themselves: mutmut makes small changes to the code and
counts the changes no test notices. CI fails when more survive than `mutation-baseline.json`
allows, so the number can only go down.

```sh
.venv/bin/pip install --group mutation
.venv/bin/mutmut run && .venv/bin/python scripts/mutation_report.py
.venv/bin/mutmut show <mutant>         # what a surviving mutant changed
```

Most of today's survivors are in the async code paths, which only the integration suite reaches.

## License

Apache-2.0
