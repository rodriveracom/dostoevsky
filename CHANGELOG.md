# Dostoevsky changelog

Dostoevsky is an MIT-licensed Rust engine for durable messaging and stream processing. Earlier entries below describe the retired Go engine and its historical releases.

**Repository status.** The complete 0.2.3 source was merged into this repository on **22 November 2026 at 00:28:38 UTC** (PR #1, before the move to `rodriveracom/dostoevsky`). The versions below follow the six source packages delivered during development.

## Unreleased

### Fixed

- **Two index readers in one process can update the index at the same time.** One of them used to fail to write it and report `index-not-written`. To ship after 0.6.0.
- **An update to the index no longer mixes with another that happens at the same time.** A reader could combine files from two versions of the index, return the wrong records and save them. To ship after 0.6.0.

### Removed

- **Breaking: the separate server and tool programs.** `dostoevsky-server`, `dostoevsky-gateway`, `dost-storage` and `dost-repair` are no longer built; use `dostoevsky serve`, `gateway`, `storage` and `repair`, with the same flags.

### Added

- **Paged saved ranked view (experimental, Rust, off by default).** `Compartment::experimental_paged_ranked` saves the ranked view in a second format, in files `<id>.d0.rankp.*`, and reads dictionary and posting pages for the terms a query asks for. The default format is unchanged.
- **Log offsets in MCP search hits.** `dostoevsky mem mcp` returns each `mem_search` hit's log `offset`, so an MCP-only client can read the record with `mem_fetch_slice`.
- **Group writer in Python and Node.** Builds with the compartment feature expose it.
- **Release workflow.** A workflow that plans, builds, checks and publishes a release from `main`. It publishes nothing until releases are switched on for the repository.
- **Benchmarks.** A compact reply for ranked retrieval in the benchmark harness, and a benchmark of compartment commits by batch size and by threads sharing a group writer.

### Changed

- **Breaking, experimental compartments: a WAL file header.** A compartment written in the earlier WAL format, without that header, is refused as `CorruptWalHeader` and is not migrated; see `docs/compartment-format.md`.
- **Ranked calls** default to a 6400-byte snippet budget that reaches every hit.
- **Ranked-only handles** make their scratch directory when first needed, so opening one does less work. If the directory cannot be made, the error now appears at first use.
- **Ranked retrieval** loads a saved view and builds snippets with less work.
- **Benchmarks:** the server driver is now written in Rust.

### Fixed

- Damage at the start of a compartment WAL is refused as `CorruptWalHeader`, whatever the number of records.
- A cursor from another compartment or an older generation is refused, as `D0_SCOPE` or `D0_CURSOR_STALE`.
- Compartment recovery checks document frames before adopting them, and refuses one it could not open afterwards.
- A write made after a group writer has closed is reported as `WriterFenced`, not as an unknown commit. A write that races with the close can still report an unknown commit.

### Removed

- The standalone Go plotting tools, the Go workflow reference driver and the Go embedded benchmark. Published results and receipts stay.

### Known issues

- **Known issue, experimental compartments.** On Linux arm64 the test `process30` failed once with "no such file or directory". The cause is unknown; it did not recur in 17 diagnostic runs of an instrumented build (9 of the full suite, 8 of that test alone).

### Compartments (experimental)

- **Creation that survives a stop.** The anchor is now written as `<id>.anchor.new` and renamed when complete, so a process stopped while creating a compartment leaves one that the next `compartment` or `create_new` completes, where it was refused before. A WAL longer than its initial length is never discarded; one damaged back to that length, with its anchor lost and a stray `<id>.anchor.new` present, cannot be told from an unfinished creation. Compartments already left refused by an earlier build are not changed.
- **Recovering a refused compartment (Rust).** `Vault::recover_compartment` reports what a compartment holds past its anchor and, only when asked and only while that report still holds, keeps up to eight whole frames (`AdoptComplete`), cuts an unfinished last frame (`TrimIncomplete`, or `TrimShort` for a fragment too short to hold a frame header; then `AdoptComplete` when whole frames precede it, as after a group stopped part way) while both anchor slots verify (a damaged slot together with an unfinished frame stays refused) or rewrites a damaged anchor slot (`RepairSlot`). `open_existing` refuses as before. A repair that fails or is stopped part way can leave files changed: inspect again. A kept commit may be one whose call never returned, so compare with your own receipts; a WAL and anchor rolled back together are not detected. The on-disk format is unchanged.
- **Saved ranked view (Rust).** `Compartment::flush_ranked` saves the ranked view for the current commit, and the first ranked query after a later open loads it instead of rebuilding. A saved view from an earlier commit, another build of the ranking code, or one that does not verify is rebuilt from the WAL; `rank_status` says `damaged` when a view of the current commit is found damaged. Body pages are authenticated when read, and a query that meets a damaged one is answered from the WAL; `scrub_ranked` reads them all and reports damage. New files `<id>.d0.rank.*` in the vault directory; the WAL and anchor formats are unchanged.
- **Ranked-only open (Rust).** `Vault::ranked_only` gives a handle for `d0`, `flush_ranked` and writes that builds no plain index; `search` on it returns `Unsupported`.
- **Ranked calls in Python and Node.** A build with the compartment feature has `ranked_only`, `flush_ranked`, `rank_status` and `scrub_ranked` on the Python module, and `rankNew`, `rankExisting`, `flushRanked`, `rankStatus` and `scrubRanked` among the Node `vault18` calls.
- **Experimental paged ranked toggle.** A compartment build can opt one handle into the paged ranked checkpoint from Python (`experimental_paged_ranked`) or Node (the `experimentalPagedRanked` call of `vault18`). The default is unchanged.
- **Ranked skipping** searches near the current posting first and returns the same results. Saved ranked views are rebuilt once after the upgrade.
- **Ranked cursors** keep their current document instead of reading it again, and return the same results.
- **Faster snippet selection.** Ranked calls find the best snippet window with less work and return the same results.
- **Ranked search benchmark.** `benchmarks/ranked` measures a ranked-only open over SciFact; `BENCHMARKS.md` reports it.
- **Compartment open** copies less while it checks the WAL; the checks are unchanged.

### The Rust server and gateway

- **One program.** `dostoevsky serve`, `gateway`, `storage` and `repair` run what `dostoevsky-server`, `dostoevsky-gateway`, `dost-storage` and `dost-repair` run.
- **TLS.** The Rust server and gateway now speak TLS, using `rustls` with `ring`; `rust/DEPS.md` lists the outside crates this adds. A P-256 or P-384 private key whose scalar is written short, or with extra leading zeros, is read, as Go reads it. New TLS sessions are agreed on a thread of their own, so opening connections does not stop the ones being served.
- **One loop for every connection.** The wire server waits on all its connections from one loop, with `epoll` or `kqueue`, where each connection had threads of its own. A lone publish is applied by the thread that read it. On Linux the server turns transparent huge pages off for its process, and a TLS session keeps no extra buffer for a reader that keeps up.

### The Rust engine's storage

- **Segment format version 4, for a new segmented store that asks for it** (`DOSTOEVSKY_SEGMENT_FORMAT=4`): the active segment is made at its full length and overwritten in place. The default stays version 3, which both engines read; the Go engine refuses a version 4 segment. Workflow stores stay on version 3. `dost-storage` can move a closed version 3 segmented store to version 4, but not a workflow store; a finished move cannot be taken back except from a backup made before it. See `rust/PORT-NOTES.md`.
- **Fewer reads of sealed segments.** Finding the segment that holds an offset loads only that segment's index, and the first lookup of an ID after a start reads the sealed segments' filters together.

### Use the engine from Python, Node and WebAssembly

- **Python module** `pydostoevsky` (CPython 3.10 and later) and a **Node addon**, both running the Rust engine inside your process, and a **WebAssembly module** of the frame format and the wire codec, which holds no store. All are built from this repository; no package is on PyPI or npm. See `docs/node.md` and `rust/crates/dostoevsky-py/README.md`.

### Memory commands

- **Search.** `mem search` over a rebuildable full-text index, with exact matching by default and BM25 ranking with `--rank bm25`, which also matches the parts of compound words and English word stems. `--live-only` leaves out superseded records. `mem reindex` rebuilds the index.
- **Reading a long history.** `mem probe`, `mem intersect`, `mem walk-causal` and `mem fetch-slice` (with table and alias output), `mem live-head` and `mem role-manifest` for current or historical state.
- **For agents.** `mem mcp`, a read-only MCP server over stdio, and `mem spill`, which stores an oversized tool output after scanning it for secrets.
- **Loading many documents.** `mem put-many` makes the puts of a manifest through one open store.
- **Read access by domain.** A read of a named domain now needs a reader that is allowed that domain, named with `--reader` or else taken from `ZEO_SEAT`.

### Crates

- The Rust crates carry the metadata crates.io needs, with a front crate named `dostoevsky`. Nothing is published.

### The source release checks the Rust binaries

- `make release-check` verifies the source archive and builds the Rust gateway and server from it. The release checks need Cargo and Python 3.

### The first offsets of a sealed segment are kept in its identity hint

- **Faster first read after a start (Rust engine).** A read of an offset after a start used to load the index of every sealed segment its search passed through, only to learn the segment's first offset (eight loads of about 240 KB at 128 sealed segments). Each sealed segment's `seg-<id>.ident` now also holds those first offsets, so the search reads them from the small file and loads only the index of the segment it lands in. The file is written when a segment is sealed, and, for an older segment, the first time its index is loaded. A hint that is missing, torn, or does not match the segment's file as it is now costs what it cost before: the index is loaded, and the hint is written again.
- **Upgrading and downgrading.** The hint has a second form (magic `DOSTIDN2`; the first form, `DOSTIDN1`, is what the engine wrote until now). A new engine reads both forms and writes the second. An older engine does not know the second form and takes it for no hint: it checks every sealed segment's filter in full at its next start (a correct result, one full check for each segment) and writes the first form back; the new engine then loads the indexes again once, and writes the second form. Nothing else changes, so a directory can be opened by either engine; the Go engine has no code that reads these files and leaves them where they are.

## 0.5.0 — Memory commands, contracts, workflow tests and a Rust engine begun (9 December 2026)

The first items below, the breaking change first, were listed as Unreleased after 0.4.0 and are the Go engine and client changes; the others had no entry. The rest of the engine changes are in the subsections that follow.

- **Breaking: upgrading a 0.2.x directory is explicit.** Until now `Open` marked such a journal on sight, after which 0.2.x refused it. `Open` now returns `ErrUpgradeRequired` and changes nothing; back up the directory, then run `dost-repair -data DIR -upgrade` (or call `UpgradeJournal`). Directories already opened by 0.3.0 or later, and new ones, are unaffected.
- **TypeScript/JavaScript native client: random request ids.** A server is now very unlikely to guess a request's id before receiving its header. The README states what remains.
- **Repairing a damaged journal.** `Open` still stops at a frame that does not verify. New: `InspectJournal`, `RepairJournal` and the `dost-repair` command, which truncate after the last good frame only when asked, keep a copy of what they remove, and refuse to discard good frames that follow the damage without a second flag. `Node.Truncated` reports the torn final frame that `Open` removes, and the gateway logs it. `Open` no longer cuts a final frame whose announced length hides frames that verify: it refuses, as for other damage.
- **A cap on the journal.** `Node.SetJournalCap` and the gateway's `-max-journal-mib` refuse publishes with `ErrJournalFull` (also `ErrLimit`) rather than let the file pass a size, with a reserve for commits so `Retain` can make room. Off by default. `Node.JournalSize` reports the size.
- **Rust client.** Sets `TCP_NODELAY`, so a request body is sent without waiting for the server to acknowledge the request head.
- **Faster open.** `Open` reads the journal in 1 MiB pieces and takes the topic, partition, offset and ID straight from a record frame it recognises, instead of building the whole record with `encoding/json`. It checks the same things as before: every checksum, and that each value and time decode. Anything unrecognised is decoded in full. Open time still grows with the history.
- **`wireserver` and `dostoevsky-server`.** A server for the [native wire protocol, version 1](docs/wire-v1.md): token handshake, TLS or loopback and unix sockets only, ordered publish and commit with queued publishes sharing a sync, read with bounded waiting, position, ping, per-connection window, server-wide request and reply budgets, connection limits and absolute deadlines. Standard library only. No speed or memory figure is claimed: none has been measured.
- **`Node.Await`.** Waits until an offset can be read, without reading it.
- **Memory commands.** `dostoevsky mem` is new in this release: `put` and `ids` (PR 134), then `get`, `chain`, `current` and `keys` (PR 135), a catalog with snapshot, reconcile, lookup and tree findings (PR 137), agent resume packets (PR 141) and a mail sync that copies one mailbox export into the store (PR 146), with `--close-lost` and a statement of what exit 0 covers (PRs 149, 150), and `mem get` reads the one record through the producer-ID index instead of scanning the log, and refuses a record stored under another key or ID, or whose content does not match its digest (PRs 153, 155). Every test of the memory command now takes a limit of time (PR 154).
- **Contracts.** The contract cases live under `contracts/v1` with workflows as the fourth area (PRs 130 to 132); a publish resent with its id after a lost connection is stored once, and the reconnect case closes the first connection only after the server has the publishes (PRs 140, 143).
- **Rust engine, begun** (PRs 110, 113, 116, 117, 123, 125, 126, 139, 145, 156 and 151, rows 0 to 13 in order). `rust/` holds a Rust workspace ported from the Go engine, checked against it by the conformance driver and a differential driver: rows 0 to 13 of `rust/PORT-NOTES.md` (wire codec, segment frames, indexes, journal, segmented store, node, retention, backup, upgrade and the repair and storage tools, the workflow log and store, the wire server with its `server` command without TLS, the mesh of peers, the HTTP API for clients and the `dostoevsky-gateway` command without TLS (PR 156), and the sketches), `Node::read_by_id` to read a record by its ID (PR 152), `make rust-install` to install the Rust `dostoevsky` command (PR 142). The Go engine is the reference; nothing here switches an application to Rust. `make rust-check` runs format, lints and tests; `make server-compare` and `make server-load` compare the servers of both engines, and `make gateway-compare` the gateways.
- **Documents and scripts.** A glossary, `-gen-token` in the client READMEs, scripts that put temporary directories under `$ZEO_ROOT/tmp`, a check for retired terms that also reads the diagrams under `docs/img`, and six planning notes removed from `docs/` (PRs 136, 138, 144, 147).

### sync the directory that was written

- With a `..` after a symbolic link in a data directory path, opening, repair and upgrade, segmented initialization and the workflow identity wrote their files in one directory and synced another, so the new entries were not confirmed durable. Where the other directory did not exist, they failed. They now sync the directory they write in.

### one armed point at a time

- The test seam refuses to arm a point while another is armed and not yet reported by disarm. No change to the engine.

### workflow kill and failure cases

- Added conformance cases that kill the workflow store at each commit point, or fail its append, and check what is there after reopening. No change to the engine.

### conformance requests for the test seam

- `dost-conform` can fix the clock and randomness and arm the named points; the runner can require that a request kills the driver. Five cases use them.

### named failure and kill points

- Added internal, test-only points in the write paths where a test can inject a failure or kill the process. Applications cannot reach them; unarmed they do nothing.

### test seam for stored inputs

- The clock and randomness that reach stored bytes now go through an internal package so that tests can fix them. Applications cannot reach it, and unset it is the standard library.
- Legacy retention, the legacy export of a segmented store and migration now write partitions and consumer groups in a fixed order (they followed Go's random map order). Contents are unchanged.

### workflow conformance cases

- Added workflow operations to `cmd/dost-conform` and cases for registration, starts, leases, outcomes, signals and a killed process. No change to the engine.

### workflow examples

- Added six examples under [examples/workflows](examples/workflows/README.md): one-shot reservation, task queue, webhook intake, saga, payment callback and text ingestion, each with a restart test. The format targets now include them.

### conformance suite, first set

- Added `cmd/dost-conform`, a driver that runs the engine from outside, case files, and `make conformance`. No change to the engine. The cases cover a first part of past recovery fixes; `cmd/dost-conform/README.md` lists what is not covered yet.

### durable workflow signal waits

- Added a named signal step and a durable, step-addressed Signal call. Waiting runs hold no leases or worker slots. A signal supplies the input to the next activity.
- Added replay, stale-signal, repeated-name and process-kill tests. Older readers reject the new transition format when a signal definition first appears.
- Added a Linux scale benchmark for 100,000 waiting runs and a 1,024-signal burst with one and 32 polling workers. Extended the existing three-activity workload to 30 activities and measured fresh-process recovery. See the [scale report](docs/workflow-wait-scale.md).

### workflow crash recovery

- Added a durable workflow commit boundary and per-store identity. Recovery verifies committed segments and repairs unacknowledged suffixes, including an interrupted rollover. It preserves committed corruption for inspection.
- Added strict adoption of existing segmented workflow stores, fencing of uncertain writes and reads, and bounded grouping of waiting workflow commands.
- Added process-kill, corruption, migration and payload-budget tests plus paired ext4 performance and reopen measurements. See the [recovery report](docs/workflow-commit-boundary.md).

### experimental embedded workflow lifecycle

- Added a separate segmented workflow store with immutable sequential activity definitions, exact-input StartOnce, leased Poll, successful or failed Finish, bounded attempts, fixed backoff and paginated History.
- Added bounded group validation, post-sync replies, replay and fail-closed handling of uncertain writes. Preserved independent stream-only builds.
- Added shared SQLite conformance cases, abrupt-exit and damaged-tail tests, a runnable Go example, development Make targets and per-completion measurements. See the [workflow guide](docs/workflow-lifecycle.md).

### fresh durable publishing

- Reduced allocation during segmented publication through bounded frame-buffer reuse, frame size reservation and fewer intermediate batch allocations.
- Added paired fresh-publish benchmarks, single-producer storage timing, a Linux sync comparison, and process-kill recovery tests for one and 32 segmented publishers. See the [benchmark report](benchmarks/fresh/README.md).

### review fixes for the workflow candidate

- An interrupted first initialization of a segmented or workflow directory can be started again.
- A workflow directory in the older format is converted only after its history replays.

### cache admission and hot-topic analytics

- Added optional frequency-based admission for verified sealed indexes, charged to the ID-table budget. FIFO remains the default. A duplicate receipt can reuse the index already decoded during lookup.
- Added a bounded time-decayed hot-topic tracker for Go consumers. Updates retain fixed-size names and probation fingerprints. Top-k queries use O(k) scratch space.
- Added reproducible comparisons with the original FIFO commit, three-way raw benchmark results and analytics accuracy and allocation measurements. See the [benchmark report](benchmarks/admission/README.md).

### review fixes for the council candidate

- `Open` syncs the parent of every directory it creates.
- `dostoevsky-server` refuses a unix socket path below a directory another user can rewrite.
- A segmented store refuses records it could not index (a segment checkpoint near 4 GiB) instead of acknowledging them.

### publishing with retained producer IDs

- Sealed segments now have optional per-segment Bloom filters for producer ID lookups. Full-record comparison still determines duplicate receipts and conflicts. Missing, damaged or mismatched hints fall back to the verified exact index. Retention removes expired hints.
- Added a 64 MiB budget for resident filter bits and an 8 MiB target for cached exact ID tables, with room for one oversized table. Retry lookups read directly from the matching segment.
- Added `PrepareIDFilters` and offline `dost-storage -mode prepare-ids`, deep-history publish and rollover measurements, and native-protocol peer benchmarks with identified messages and restart verification.

### segmented storage recovery

- Added opt-in segmented storage to the public Go node and native server, with format discovery on reopen and durable checkpoints for topology, offsets, floors and consumer groups.
- Added range validation for missing segment files, active-tail recovery, bounded index caching, index reconstruction and a sequential batch reader over sealed segments. Retention reclaims fully expired contiguous prefix segments.
- Added staged migration from existing journals, backward-compatible backup export, a full integrity scan and the offline `dost-storage` tool.
- Added recovery, missing-file, migration and rollback tests, public API scale and catalog benchmarks, an eight-producer process-kill check and development Make targets. See the [storage guide](docs/segmented-recovery.md).

### 27 November 2026 council recovery candidate

- Integrated the strict journal scanner from PR 81. Recovery verifies framing and checksums, extracts the fields needed to index canonical records, and falls back to the existing JSON decoder for other journal entries.
- Compressed physical locations for longer partitions. Each block anchors every 32 entries, bounding the number of entries decoded on a random read. Small partitions retain direct locations.
- Reduced memory for producer IDs by indexing process-keyed fingerprints. A hit reads the full producer ID from the existing journal. Collisions are chained and compared exactly before a publish returns an old receipt or a conflict.
- Preserved the journal format, acknowledgment boundary and public Go API. Added tests for packed-location boundaries and deliberate fingerprint collisions.
- Added a Linux history benchmark for separate seed, reopen and full payload readback processes, with optional decimal or 32-character producer IDs. Added native socket comparison, fresh-ready time, boot memory, and verified batched JavaScript trials. Kafka uses a record batch on one partition. Socket clients pipeline individually acknowledged records.

### Native transport staging

- Integrated the native server from PR 72 and native client source from PRs 62, 75 and 77 alongside the JavaScript/TypeScript client. Added native benchmark adapters for Python, Java, Rust and JavaScript.
- Limited concurrent read and position tasks across connections. Added CLI options for the read-task budget and optional journal byte ceiling. Added coverage for capacity recovery, writes while reads are saturated, and publication at the journal ceiling.
- Added a process-kill test with concurrent native publishers, byte-for-byte readback, and idempotent retry of every confirmed record. Added a matching peer crash harness that restarts JetStream, Redis and Kafka on their original storage and verifies every observed acknowledgment. Added the upstream hash for the pinned CPython 3.12 AMD64 Kafka benchmark wheel.

## 0.1.0 — Embedded topics, durable storage, and stream processing

- **Added an embedded Go module.** Reviewed the supplied Faust source and its word-count example, then implemented keyed streams and recoverable processor state in Go. A single-process application opens a data directory. Kafka, Flink, RocksDB, and a separately deployed broker are unnecessary.
- **Added topics, partitions, and replay.** Producers publish keyed records to named topics. FNV-1a maps a key to a partition. Each partition assigns contiguous, zero-based offsets. Consumers can read an exact offset, replay from the beginning, or wait for new data with context cancellation.
- **Made producer retries idempotent.** An optional message ID identifies a publication within its partition. Retrying the same key, ID, and payload returns the original offset and timestamp. Reusing the ID with conflicting content returns `ErrConflict`.
- **Built the durable journal.** Each node owns a checksummed, append-only file and acknowledges writes after file sync. An exclusive lock prevents two local writers from opening the same directory. Startup reconstructs indexes, truncates an incomplete final frame, and reports checksum corruption.
- **Added independent consumer groups.** Each group tracks its next offset and processor state per partition. `Commit` compares the expected cursor and writes the new state and cursor together. Competing commits against the same cursor produce one winner.
- **Added `Fold` and `Pipe`.** `Fold` runs a typed Go reducer and restores its state after restart. `Pipe` transforms one input into one output, publishes it, and checkpoints the input. A deterministic output ID makes retries safe across the failure window between publication and checkpointing.
- **Added distributed routing.** `Mesh` routes publish, read, position, and commit operations to a partition’s owner over an HTTP handler embedded in the application. Peer requests carry a bearer token, intended owner, and topology fingerprint. The configuration permits adding topics on reopen and protects existing partition assignments.
- **Shipped two runnable examples.** `examples/wordcount` preserves counts across process restarts. `examples/mesh` runs two application processes that publish to each other’s partitions. Both were exercised locally, including delivery in both directions.

## 0.1.1 — Development, release, and deployment commands

- **Added a top-level Makefile.** `make help` lists the commands. `make dev` checks formatting, runs `go vet`, tests with cgo disabled, runs the race detector, and builds the examples. Demo binaries and journals live under `.dev/`.
- **Added source release packaging.** `make release` produces a versioned tarball and SHA-256 checksum. `make release-check` verifies the checksum and reruns offline tests from an extracted copy.
- **Added deployment for applications embedding Dostoevsky.** `make deploy-build` builds a selected Go `main` package for Linux AMD64 or ARM64. `make deploy` installs the executable atomically into an explicit destination. The host application controls its journal, credentials, and restart.
- **Verified the deployment workflow with a separate Go application.** Built and ran the installed AMD64 executable, repeated the installation, and cross-compiled a statically linked ARM64 executable.

## 0.2.0 — Keyed notifications, batch reads, and storage interfaces

- **Added `Notifications[K]`.** A reader subscribes to a key before checking durable storage. After a successful commit, the writer signals that key and wakes the current subscribers. Channels are allocated lazily, active subscriptions are capped, and releasing the last subscriber removes the key. This supports database-backed readers without constant polling.
- **Added `Node.ReadBatch`.** Readers request a page with both record-count and byte limits and receive its resume cursor. A waiting read returns as soon as the first record is available and collects whatever else is ready. An oversized first record returns `ErrLimit`, allowing a retry at the same cursor.
- **Split storage capabilities into small Go interfaces.** Added `Publisher`, `Reader`, `Checkpointer`, `BatchReader`, and `BatchCheckpointer`, while preserving the combined `Store` interface. An application can supply its own batch reader and retain SQLite as its durable store.
- **Added `ConsumePages` and `Node.CommitBatch`.** A page consumer receives the expected prior cursor and the page’s next cursor. A SQLite adapter can commit projection output and cursor advancement in one transaction. Journal-backed consumers can advance several offsets and replace processor state in one conditional commit.
- **Added recovery and concurrency tests.** Covered subscription caps, shared wakeups, idle-key cleanup, byte and count boundaries, stale checkpoints, cancellation, and recovery of a multi-record checkpoint after reopening.
- **Added `make dev-bench-notify`.** On the tested Linux AMD64 host, repeatedly signaling a key with eight already-notified subscribers measured **13.00 ns/op and zero allocations**. This measures the signaling operation alone. End-to-end delivery latency and durable publish throughput require separate measurements.

## 0.2.1 — Public Go terminology and onboarding

- Replaced internal organization-specific terminology throughout the source, tests, benchmarks, and README. The documentation distinguishes a *consumer* that reads records, a *consumer group* that owns a checkpoint, and a *subscriber* that waits for a notification key.
- Reorganized the README around a runnable word-count example, followed by topics, keys, partitions, offsets, replay, and checkpoints.
- Added a tested Go documentation example showing how to subscribe to partition changes before checking storage.
- Rewrote the batch benchmark guidance around a portable workload: one consumer drains a backlog while another waits at the end of its partition. This was a source-compatible patch.

## 0.2.2 — OpenAI streaming and offline replay examples

- **Added a model-stream example.** `make dev-openai-text` uses Go’s `net/http` to call `POST /v1/responses` and append streamed JSON events to a Dostoevsky topic.
- **Added a hosted-agent example.** `make dev-openai-agent` calls `POST /v1/agents/sessions` directly, supplies the Agents API beta header, and records a hosted sandbox task through turn completion. Both examples use the standard library without an OpenAI SDK.
- **Added offline replay.** `make dev-openai-replay` reads recorded events from offset zero without credentials or another billable API request. An interrupted stream leaves a replayable prefix and reports incomplete termination.
- **Verified the HTTP behavior with local fixtures.** Tests cover both request paths, streamed event parsing, and a disconnect before completion. **Live OpenAI execution remains unverified.**

## 0.2.3 — Durable background task queue example (22 November 2026)

- **Added `examples/taskqueue`** with `make dev-task-enqueue`, `make dev-task-drain`, and `make dev-task-inspect`. A producer can submit a named job and exit. A later worker process drains the durable queue.
- **Demonstrated partitioned workers and acknowledgments.** Four partitions share one consumer group, with one worker goroutine per partition. The worker publishes a result, retry, or dead letter before committing the input offset.
- **Demonstrated three job outcomes end to end.** A SHA-256 task succeeds on its first attempt. A simulated transient failure succeeds on attempt two. A persistent failure produces a dead letter on attempt three with the original input and failure reason. Unknown tasks go directly to dead letters.
- **Tested the critical restart window.** After outcome publication and before acknowledgment, an interruption causes the handler to run again on restart. Stable IDs deduplicate the example’s retry and result publications. External effects such as sending email still require idempotency at the destination.
- **Module path is now `github.com/rodriveracom/dostoevsky`.** Dostoevsky is a standalone community project. Update your import paths and `go.mod`; GitHub redirects the old repository URL.
- README: added install and contribute sections.

## Verification and operating limits at 0.2.3

The final source package passed `make release` and `make release-check`, including formatting, static analysis, unit tests, race detection, checksum verification, and offline tests from the extracted release. The full ZIP’s SHA-256 is `589e885ab11a813ceb0b8120efef7d33796a15c11c8fc31367226d322ce131ea`.

| Area | Current boundary |
|---|---|
| Availability | Each partition has one statically assigned owner and one durable copy. An owner outage makes its partitions unavailable. Disk loss requires restoring a backup. |
| Storage growth | The journal retains history indefinitely. Startup scans it to rebuild indexes, and writes are serialized per node. |
| Consumer coordination | Applications assign workers to partitions. The task queue example implements immediate retries. Dynamic balancing, worker leases, and scheduled delivery remain outside its scope. |
| Batch transport | `Node.ReadBatch` and database-backed `BatchReader` implementations support pages. `Mesh` uses the single-record peer protocol. |
| Performance evidence | The proposed **100 durable publishes/s for one hour** test, with two checkpointing consumer groups, remains an acceptance target. This changelog records no completed run of that benchmark. |

## 0.3.0 — Burst publishing, dynamic topics, retention and telemetry (23 November 2026)

- Documented durable claims, recipient batching, retry scheduling and separate body storage in `docs/delivery-workload.md`.
- Added a mergeable, fixed-memory latency histogram. The burst harness now reports percentile upper bounds using worker-local counters and avoids retaining and sorting every batch latency.
- Added `Node.PublishBatch` for up to 1,024 local-owner records and a 4 MiB budget. New journal frames share a sync. Stable IDs support retry after a partially written batch. Success does not provide an atomic multi-record transaction.
- Added opt-in dynamic topic names through a wildcard manifest, with independent partition offsets and topic-hashed placement. The mode is exclusive with named-topic declarations.
- Reduced per-stream allocations by creating wake channels and checkpoint maps lazily and storing the first producer ID inline. Added concurrent read locking.
- Added a reproducible burst, topic-cardinality, checkpointing and recovery workload through `make dev-burst`. Local measurements and limitations are recorded in `docs/burst-results.txt`.
- Added a mergeable, versioned HyperLogLog sketch with configurable precision and binary serialization for approximate distinct-count telemetry.
- Added `Node.Backup`, which copies and syncs a consistent journal into a new directory while holding the node lock.
- Added explicit per-partition `Node.Retain` with checks against existing consumer checkpoints, absolute offset floors, `ErrExpired` for old reads and stable directory locking. Retention rewrites and atomically replaces the journal. Producer IDs expire with deleted records.
- Added recovery of retained offsets and consumer state on reopen. Recovery scans the retained journal. Independent startup snapshots, an on-disk index, automatic retention scheduling, leases and delivery scheduling remain future work.
- Added tests for sketches, backup, batch retries, partial frames, notifications, concurrent access, retention, consumer checkpoints and reopening.
- **Storage-format and upgrade notes.** `Retain` replaces `journal.v1` with a new file. 0.2.x locks only `journal.v1` and does not know the replacement protocol, so as a second line of defence, while a 0.3.0 node runs, the replaced file stays open and locked (cut to one complete `DOST0002` fence frame, so its space is released and a stale 0.2.x descriptor reads a header it rejects) until the next `Retain` or `Close`, so a 0.2.x process that opened the old file just before a replacement cannot lock it. Upgrading is one way; keep a `Backup` taken by the old version before first running `Retain`.
- **Mixed-version limits.** Peers speak the single-record wire protocol, and a peer running 0.2.x does not know `ErrExpired`: a read below a retention floor reaches it as an unrecognised error rather than a distinct expiry. Upgrade all peers before enabling `Retain`, and treat `ErrExpired` as end of history, not as a transient error.
- **0.3.0 directories cannot be opened by 0.2.x.** New frames carry the signature `DOST0002`, which 0.2.x rejects with `invalid journal header` without modifying the file. A 0.2.x journal gets a marker frame the first time 0.3.0 opens it. Downgrading means restoring a backup taken before the upgrade. `sh scripts/fence-check.sh` proves this with an unmodified 0.2.3 binary.
- **Fail-closed journal.** A failed directory sync after a retention swap, or a failed write, stops further writes until the node is reopened. Recovery now always syncs the journal before serving.

## 0.4.0 — Publishing throughput, memory, an HTTP API and clients (26 November 2026)

Integrates the post-0.3.0 publishing work (ZIP SHA-256 `fb422713f1b5550fa8c30ae9d0265f13de4f6011b562ee4325a39608f9ad0ef6`, baseline candidate `cf0ed72c`) onto the reviewed 0.3.0 line. The journal format and the root package's exported API are unchanged from 0.3.0; 0.4.0 directories open exactly where 0.3.0 directories do. `clienthttp` and `wire` are new packages.

- **Group commit for concurrent `Node.Publish`.** An idle node writes inline. Calls that arrive during a write join a bounded queue (64 calls, 1 MiB of topic, key, ID and value bytes) and share one write and one sync. Every caller returns only after the sync that covers its record; overflow callers wait on the node lock. Per-call errors, cancellation before the write, conflicting retries and independent result buffers are tested. A crash can persist a prefix of a group; retry with the original IDs.
- **Gathering.** After a group is released, the drainer waits up to 100 microseconds for the callers it released before it takes the next group, so many producers keep sharing syncs. A lone producer never waits.
- **Linux `fdatasync` for journal appends.** `EINTR` is retried and an unsupported call falls back to a full `fsync`. File creation, compaction, backup, recovery and directory syncs keep full sync. Other platforms use `File.Sync`.
- **Lower memory per stream.** The first record location and producer ID are stored inline; the tail index, waiter and checkpoint state are allocated on demand. Single-owner and single-partition nodes skip owner and key hashing. Recovery reads through a bounded buffer and reuses its decode buffer; batches encode into one output buffer; single appends reuse a frame buffer capped at 16 KiB.
- **Retention rebuilds the index while copying.** Offsets and producer IDs are rebuilt from the replacement journal; there is no second read pass.
- **HTTP client API and gateway.** `clienthttp` is a standard-library `http.Handler` over a `Store` (publish, read with bounded long polling, position, commit) with binary payloads, bearer-token auth and typed status codes; `cmd/dostoevsky-gateway` serves one embedded node with it: loopback by default, a non-loopback address is refused unless TLS (`-tls-cert`, `-tls-key`) is set, and `-gen-token` prints a 32-byte random token. Clients for other languages are in the next entry.
- **Clients for five languages in four packages.** Python, JavaScript with TypeScript types (one package), Java and Rust clients (each dependency-free) with runnable examples, `make dev-client-*` targets, `make dev-client-interop` (all clients against one gateway across a restart), and `docs/clients.md` with a quickstart per language.
- **Benchmarks.** `make dev-bench-embedded`, `dev-bench-publish` and `dev-bench-publish-gate` run an isolated `benchmarks/embedded` module against embedded JetStream (Linux only). nats-server v2.15.3 and nats.go v1.56.0 appear only in that module's `go.mod`; the runtime module stays standard-library only. The release tarball includes the benchmark module. Results from a shared AMD64 host and from an ARM64 host (production-03) are in `docs/`. The benchmark module also gained further engines, per-language client workers, a gateway control and a fixed-window sustained mode; these are measurement tools and change nothing in the library.
- **Wire protocol codec; no server.** `docs/wire-v1.md` describes a native binary protocol, still a draft. The new `wire` package encodes and decodes version 1 for both sides within the protocol's bounds, with vector tests and fuzz targets. Nothing in this release serves the protocol.
- **TypeScript/JavaScript native client (preview).** `dostoevsky-client/native` speaks the wire protocol over TCP, TLS or a unix socket, with pipelined requests and client-side limits, and does not retry or reconnect. No released server speaks the protocol, so it is tested only against the spec vectors and a scripted server.
- **Known limits to weigh before production use.** One durable copy per partition. The journal and its in-memory index grow with retained history, and open replays it all. A crash can leave a frame that fails its checksum (out-of-order page writeback); `Open` then stops with the offset instead of truncating, there is no repair tool, and the way back is a backup. A torn final frame is truncated as before.
- **Integration notes.** Reviewed fixes from the 0.3.0 line are preserved on the new code paths: canonical journal path for repeated `Retain`, post-rename fail-closed journal, retired-inode fence frame, `DOST0002` signature and Fence marker, split retention seed frames and seed merging (`stream.seeded`), recovery sync of a clean tail, torn-V2-fence handling, hidden-sibling `Backup` and the `ErrIncompleteBackup` guard.
