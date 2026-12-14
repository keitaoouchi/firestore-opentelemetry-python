# Changelog

All notable changes to this package are documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this package adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-14

### Removed

- `rpc_spans`, `request_hook`, and `response_hook` options from `FirestoreInstrumentor.instrument()`;
  RPC spans are always emitted.
- `BulkWriter.Commit` operation spans, `Initiate transaction retry` span events, and GC finalizer
  span cleanup (`weakref.finalize`). `BulkWriter` emits `BatchWrite` RPC spans only, and lazy
  streams end their spans on exhaustion, exception, or explicit `close()`/`aclose()`.

### Fixed

- Isolated async stream context handling via `contextvars.copy_context()` so tokens never cross
  `await` boundaries, plus `StreamGenerator`/`AsyncStreamGenerator` explain metrics support and
  deterministic RPC span cleanup when `Client.get_all()` / `AsyncClient.get_all()` closes early.
- Per-generation patch deactivation so `uninstrument()` disables old recorders even when other
  `wrapt` wrappers sit above them.
- Synchronous argument validation on `FirestoreAsyncClient` streaming methods before returning
  the awaitable, `@transactional` keyword argument forwarding, `BaseDocumentReference` detection,
  thread-safe state and stream tracking, and IPv6 host formatting.

## [0.1.0] - 2026-12-13

### Added

- Initial release. `FirestoreInstrumentor` traces `firestore.Client` and
  `firestore.AsyncClient` from google-cloud-firestore 2.20.0 and later: operation spans
  for the public API and RPC spans for each call of the generated client, with the span
  names and `gcp.firestore.*` attributes of the official Java and Node.js clients.
- Registered as the `firestore` entry point, so `opentelemetry-instrument` picks it up.

[0.2.0]: https://github.com/keitaoouchi/firestore-opentelemetry/compare/python/v0.1.0...python/v0.2.0
[0.1.0]: https://github.com/keitaoouchi/firestore-opentelemetry/releases/tag/python/v0.1.0
