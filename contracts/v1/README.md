# Contracts, version 1

What every implementation of Dostoevsky must do, checked from outside. A behaviour is written down here before an
implementation is changed to meet it.

| area | what it drives | cases |
|---|---|---|
| [`engine`](engine) | a conformance driver ([protocol and steps](../../cmd/dost-conform/README.md)) | `engine/cases/*.json` |
| [`wire`](wire) | a server, with the byte strings of the [wire protocol](../../docs/wire-v1.md) | `wire/vectors.json` |
| [`server`](server) | the server command: protocol behaviour, start, stop and the store it holds | `server/cases/*.json` |

Each area has a `run.py` that needs only Python 3.10 or later and its standard library (the server cases that use TLS
also call the `openssl` command). It takes the programs under test as arguments, exits non-zero on any failure and fails
when nothing ran. `make contracts` runs all areas against the Go engine; `make verify` includes it.

Contracts compare error codes and stored results, never message text. A case that is wrong is changed here with the
reason in the commit; it is not skipped.

## What is outside these cases

Behaviour that cannot be provoked in a running server without a hook stays in each implementation's own tests: limits
that the command has no flag for (window, pools, connection count, shorter deadlines), the configuration constraints of
the library, reuse of a request id while its reply is half written, how queued publishes are grouped into batches, and
refusal of plaintext on a listener handed to the library.
