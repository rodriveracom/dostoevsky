# Release benchmark suite

One manifest and one command, run for every release.

```sh
make bench-release SUITE=streams TAG=v0.6.0                      # verify pins, build, run, summarize
make bench-release SUITE=streams TAG=v0.6.0 ARGS=--verify-pins   # only fetch and verify the pinned archives
make bench-release SUITE=streams TAG=v0.6.1 ARGS="--previous v0.6.0"
```

To measure a released program with a suite newer than the release, first record its digest in `manifest.lock.json`,
under `releases`, taken from the release's published checksum file, in a reviewed change:

```json
"releases": {"v0.6.0": {"linux-x86_64": {"sha256": "…", "checksum_source": "https://…"}}}
```

```sh
make bench-release SUITE=streams TAG=v0.6.0 ARGS="--binary /path/to/dostoevsky"
```

The tag must exist; the checkout need not be it. A program that is not the recorded one is refused. The suite runs a
private copy and checks it again after the trials. The clients and the harness still come from the checkout, and the
result records both commits, the digest and its source.

## What is here

| Suite | State |
|---|---|
| `streams` | Runs: Dostoevsky (native and gateway), Kafka, NATS JetStream and Redis Streams, through `benchmarks/clients` with the Rust worker. Iggy, Redpanda and Valkey are listed as `NOT RUN`. |
| `retrieval`, `vector`, `memory`, `workflow` | Not implemented. Asking for one, or for `all`, fails. |

**No publishable run exists.** Untagged rehearsals have run the timed trials on Linux aarch64 and x86_64, and the
sync traces on x86_64. They show that the runner works; none of their figures describes a release. Parsing, summaries,
the delta table and the refusals are also tested offline (`make release-suite-test`).

## Requirements

Linux (x86_64 or aarch64), Python 3.12 or later, the repository's Rust toolchain with the crates of both
`benchmarks/clients/rust` workspaces already fetched, a C toolchain and `make`. Nothing is installed on the host:
archives are unpacked under `.dev/release-suite/work` and removed afterwards.

## Sync traces

`ARGS=--trace` takes no timed trial. For each engine it starts the server under `strace`, runs one short trial at each
producer count and saves `benchmarks/syncproof`'s report on every trace. Read the reports against the record count, as
that tool's README says; the runner does not judge them. Engines with no adapter are listed as `NOT RUN` and keep the
trace run incomplete. An engine is marked
incomplete when its trial run or a report fails or a trace is missing.

## Recovery after SIGKILL

`ARGS=--recovery` takes no timed trial. It runs `benchmarks/recovery` against each server: kill it with publishes in
flight, restart it on the same files, read every acknowledged record back. A process kill leaves the page cache intact,
so this says nothing about power loss. The clients come from a virtual environment holding
`benchmarks/clients/python/requirements.txt`, installed with `--require-hashes`, at `.dev/release-suite/venv` (or
`--python`). An engine whose client is not the pinned version is `NOT RUN`. The version is checked and recorded; which file it was
installed from is not, so the environment's hashes rest on whoever built it. An engine whose client is absent is `NOT RUN`. The file pins `confluent-kafka`
wheels for CPython 3.12 and 3.14 only, on macOS arm64 (11.0 or later for 3.12, 13.0 or later
for 3.14) and on Linux x86_64 and aarch64 (glibc 2.28 or later).

After each kill test the runner kills whatever it left running, and keeps the work directory if it cannot confirm that
nothing is left. On Linux it adopts orphans, so it can find them; on macOS one orphaned early is missed. A process is
identified by its id and start time, so a reused id is left alone, and if a start time cannot be read the work directory
is kept. On macOS start times are whole seconds and an id could be reused between the check and the signal.

## Consumer catch-up

`ARGS=--catchup` takes no timed trial. For each server it publishes the trial's record count, then times a new reader
taking all of them from the first, five times, checking every value. Each engine reads the way its client offers:
Kafka, NATS and Redis in batches of up to 500. Dostoevsky's native client does the same where it has `read_batch`
(pipelined, one request per record on the wire), and otherwise reads one record per request, as the gateway client
does. The report names the way beside each time.

## Batched publish

`ARGS=--batch` takes no timed trial. For each server one producer publishes the trial's record count in batches of 500,
five times, waiting for every acknowledgement of a batch before the next, then reads each record back untimed. Each
client batches its own way (pipelining, queued publishes with producer batching on, or one request per record for the gateway client), and the
report names it beside the time. How many batches the Kafka client really sends is not measured.

## Warm reopen

`ARGS=--reopen` takes no timed trial. For each engine it publishes the workload's record count, stops the server with
`SIGTERM`, then five times starts it on the same files and times from the start of the process to the first successful
read of the last record (`benchmarks/recovery/reopen.py`). The operating system's file cache is not dropped, so these are
not cold starts. No client is made until the port accepts; from there, the client's own connection setup and its
retries are part of each time. A reopened server that exits before it is asked to, or ends with an error on
`SIGTERM`, fails its engine. The first server belongs to the server driver, so only that it is still running is
checked. It uses the same client
environment as `--recovery`.

## Disconnect fault

`ARGS=--disconnect` takes no timed trial. For each engine a proxy delivers one publish to the server, drops the reply
and cuts the connection (`benchmarks/recovery/disconnect.py`). A cell is `ok` only if the client reports that publish as
failed and the server holds exactly one copy afterwards. It is one publish on one connection, cut after the server has
answered: it does not cover a cut before the request arrives, a stalled connection, or Kafka, whose client reconnects
around the proxy.

## What it refuses

- a pinned archive or harness file whose digest differs from `manifest.lock.json`;
- a working tree with uncommitted changes, or a `HEAD` that is not the tag's commit when the tag exists (unless a released program is given);
- a work directory that is not ext4 on a block device (partitions and device-mapper or md members are followed to the disks; loop, RAM and network
  devices are refused; whether the disks are NVMe is recorded, not required: virtual block disks are accepted on the designated runners, and
  `runners` in the manifest must cite each one's provider storage class, as `{"class": …, "source": …}` under its host name);
- a work directory with less than 3 GiB free when the run starts (other jobs can still fill the disk during a run);
- a tag that does not exist, unless `ARGS=--untagged` marks the run as a rehearsal;
- overwriting earlier results.

A failed or missing trial makes its cell `FAILED`, stays in `receipt.log` and `trials.jsonl`, and is never retried.
A delta table gives no percentage for a cell that is not `ok` in both releases, when the venue, workload, harness or
methods differ, when the recorded storage class differs or is missing, for an untagged run, or for a competitor whose version changed.

## What the figures mean

Percentiles are per trial (the upper edge of a 1% histogram bin) and a cell is their median. Memory is the client's peak
plus the sum of each server process's sampled peak. Every trial starts a new server process; the file cache is not dropped.
A durability setting here is configured, not proven: no trace has tied an acknowledgment to the sync of its record.

The NATS worker retries only its initial connection (`retry_on_initial_connect`), before the timed part and after the
server has passed its readiness check. The adapter code retries no publish, and `send_publish` in the pinned `async-nats`
0.52.0 source sends one request with no retry loop; its reconnect restores subscriptions and replays no publish it had
already processed. A publish still queued inside the library can be sent for the first time after a reconnect, and the
outcome of one in flight can be ambiguous. `ARGS=--disconnect` tests one case, a reply lost after the server answered;
neither of those two is covered, so do not claim zero silent retries from it.

Connection setup differs: the Kafka, NATS, Redis and native adapters connect before the timed part, while the gateway client
fills its connection pool during timed publishing. This counts against the gateway rows; there is no steady-state band yet.

## Publication

Every result is written with `"publishable": false`. Publication needs a one-record sync proof for each engine, a
disconnect fault test and an independent audit of checksums, traces and recomputed medians. `ARGS=--trace` collects
traces; it does not show that an engine passed, and the runner does no audit.

The `streams` suite does not yet cover cold reopen or `SIGKILL` recovery
(the separate `--reopen` run times warm reopens only).
The manifest lists these under `not_covered` and every summary repeats them.

## Changing a pin

Take the digest from the vendor's checksum file, record that file's address as `checksum_source`, and update the
manifest in a reviewed change. A change to `run.sh`, the server settings or the worker's lock file also needs its
`harness_files` digest updated.
