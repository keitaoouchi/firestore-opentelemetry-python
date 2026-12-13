# Changelog

All notable changes to this package are documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this package adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-13

### Added

- Initial release. `FirestoreInstrumentor` traces `firestore.Client` and
  `firestore.AsyncClient` from google-cloud-firestore 2.20.0 and later: operation spans
  for the public API and RPC spans for each call of the generated client, with the span
  names and `gcp.firestore.*` attributes of the official Java and Node.js clients.
- Registered as the `firestore` entry point, so `opentelemetry-instrument` picks it up.

[0.1.0]: https://github.com/keitaoouchi/firestore-opentelemetry/releases/tag/python/v0.1.0
