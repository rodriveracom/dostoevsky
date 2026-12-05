# The differential test

`scripts/differential.py` sends one trace of requests to two or more engines and compares what they wrote, byte for
byte. It is the check behind "the same on-disk bytes" in phase 1.

```sh
make differential
python3 scripts/differential.py --engine go=GO_DRIVER --engine rust=RUST_DRIVER [--trace NAME] [--format legacy]
python3 scripts/differential.py --engine go=GO_DRIVER --engine again=GO_DRIVER --without-seam   # an engine against itself
```

Linux, Python 3.10 or later, standard library only. The engines are driven through their conformance drivers
(`cmd/dost-conform/README.md`), so nothing is translated twice.

## How it works

- **One request at a time.** Group commit under concurrency depends on timing. Concurrent behavior belongs to the
  conformance suite, which compares state, not bytes.
- **The same request bytes for every engine.** Each engine runs a trace in its own new directory, which is also its
  working directory, and a trace names its stores by relative paths (`store`, `copy`). A trace with `below` starts its
  drivers in a directory of that name inside the engine's own, so that it can name paths that go up from it. An
  absolute path, and a path that leaves the engine's directory, are refused.
- **Fixed inputs.** Before the trace, the runner sends `fix_inputs`, which sets the engine's clock and random source
  (the test seam). `--without-seam` leaves that out, for a driver that has no seam yet; then even one engine run twice
  differs, in every record time at least.
- **Refusals that may differ in code.** A request marked `"refuses": true` in a trace is one where engines may report
  different error codes: retention given several invalid floors may report any one of them. For it the runner requires
  that every engine refuses, with `"ok": false` and a non-empty error code, and that the refusal leaves the engine's
  own directory unchanged.
- **What is compared,** against the first engine named:
  - the bytes of each reply line. One thing is masked first: the text of the top-level `message` member, when it is a
    string, because the suite compares error codes and never their text. Nothing is parsed into numbers, booleans or
    maps, so `true` against `1`, the order of members, the escaping of a string and a member given twice all count as
    differences. The number of lines identical without the mask is reported beside it;
  - the two directory trees: the set of paths, each file's bytes, each symbolic link's target;
  - for a stream (below), the exit status of each driver.
- **A deadline on every read and write.** A driver has `--deadline` seconds (120 unless given) for each reply, for
  taking each request, and for its exit. One that does not answer or does not read in time is killed and the
  comparison is reported as broken.
- **Exit status:** 0 identical, 1 different, 2 anything else: a driver that could not run a trace, a trace that is not
  well formed, a format a trace names but has no request for, a missing trace, wrong arguments.
- `--receipt FILE` writes the counts of every comparison as JSON. `--keep DIR` keeps the directories for inspection.
  `--traces DIR` reads traces from another directory.

- **What a driver wrote to standard error** is kept, and its end is quoted when the driver breaks a comparison.
- **A trace or format left out by `--format`** is reported as skipped and counted in the last line.

`scripts/differential_selftest.py` runs the runner against stand-in drivers whose replies are known and checks the
status it ends with, in 80 cases: six of a trace's `below` and of paths that leave the engine's directory; 13 kinds of reply pair that must or must not count as a difference; a driver that
hangs, stops, stops reading, writes bytes that answer no request, exits with a nonzero status after its replies, or
refuses `fix_inputs`; seven replies to a request that must be refused; seven ways a request to die at can go (both
drivers die and go on, kill lines that differ, a driver that answers, one killed without a kill line or after other
words, one that exits, a malformed mark); four trees with a retention's staging file and four with a backup's
hidden directory, whose names end in a random number and which are compared by content; five of the workflow format's inputs; every malformed trace; paths that cannot be
written; and what the runner says about a driver's standard error and a skipped trace. `make differential` runs it
first.

## Traces

`traces/*.json`, in one of two forms.

**Requests:** `about`, `formats` (`legacy`, `segmented`, `workflow`), `requests` and at most `below`. A request is a
driver request, with the same conveniences as the conformance case files: `open` gets a default directory, format,
node and topics, and `wf_open` a default directory; `value` and `state` are written as text; `input` and `failure` as
text, or as `{"base64": ...}` for bytes that are not text; `input_size` stands for a JSON string of that many bytes;
`topic` defaults to `events`. `only` limits a request to one format; a format left with no request is refused. A
trace of the `workflow` format opens its store with `wf_open`, and names the token a poll returned in the requests
that need it: with the inputs fixed, the tokens are the same in every engine and every run.

A request marked `"dies": true` is one at which every engine must be killed by a point the trace armed just before.
The driver must write its kill line as the last line of its standard error and end by SIGKILL without a reply. The
kill line, which names the point and the pass, stands where the reply would and is compared like one. The requests
after it go to a new driver on the same directory, whose clock starts 1,000 seconds after the last one's.

**Streams:** `about` and `streams`. Each stream has `about` and `input`: the exact text one new driver process
receives. Nothing is added to it, not even `fix_inputs`, so it can hold what a request written as JSON cannot: a key
given twice, a name in another case, a value with no newline after it. `replies_before_end` is the number of replies
the runner waits for while the driver's input is still open; a driver that waits for more input before it answers
runs into the deadline.

| Trace | Requests (legacy, segmented; or the one format) | What it exercises |
| --- | ---: | --- |
| `publish-read-commit` | 24, 25 | every record field, a repeated ID, a batch across topics, reads, commits with state, a reopen |
| `retention` | 16, 16 | retention refused above a group's position, retention with two invalid floors, retention twice, an ID reused after retention, a reopen |
| `backup-and-migrate` | 16, 11 | a backup, a backup onto an existing directory, migration to the segmented format, inspection |
| `store-kills` | 28, 42 | a process killed at a named point, the store opened again and used again: a segmented store's first initialisation, a publish between its write and its sync and before its write, a commit, a batch, and segmented retention before the range file is replaced and before the directory sync after it. Four deaths in the legacy format, seven in the segmented one |
| `backup-kills` | 122, 79 | a backup that fails at the copy, the rename, a directory sync and the sync of the parent, and is killed before the copy, the rename and the sync of the parent; a migration of a legacy store that fails at those four points and at a segment's write, a segment's sync and the publication of `RANGE`, and is killed before the copy, before the rename, at a segment's sync and before the sync of the parent, with the directory the last kill leaves opened and read; destinations that exist; a backup of each format opened, migrated, verified, retained and backed up in turn; inspection, repair and upgrade of sound stores of every kind |
| `relative-destination` | 15, 11 | backup and migration to destinations that go up from the working directory, and what was written there opened again |
| `retention-kills` | 87 (legacy) | retention of a legacy journal at each of its steps: a failure at the write, the sync and the rename, which changes nothing; a process killed at the write, the sync, the rename, the directory sync and the release of the old file; a journal that begins with seeds rewritten in turn; a failure after the rename, which stops the node until it is opened again |
| `node-edges` | 105, 113 | configurations the node refuses, two nodes sharing partitions, limits, message IDs given again with the same and with other content, pages bounded by count and by bytes, commits that do and do not follow, a store opened with another layout and with a topic added, a wildcard topic |
| `workflow` | 206 (workflow) | the workflow store one request at a time: definitions kept and refused; runs started once, again and in conflict; activities leased, finished, failed, retried after their backoff and timed out with and without a retry left; signals early, late, repeated and in turn; a failure that is not UTF-8; histories whole and in pages; every request with arguments that are refused; the store closed and opened again from its log; and stores of other kinds opened as a workflow store: a node's journal, an older segmented store that replays and is adopted, and ones whose records are no transitions, are of a format not known, or do not apply |
| `workflow-kills` | 186 (workflow) | the store killed, and failed, at each point of a write: before the append, in the middle of it, after the segment is synced and before the witness, after the witness and before the reply, at the segment's own write and sync, and at the sync of the directory the witness is renamed in. Each kill ends a start and then a poll that stages an expiry and a lease together, and the store is opened again and asked what it holds; each failure leaves a store that refuses every request until it is closed and opened again |
| `workflow-rollover` | 140 (workflow) | the same while a write starts a second segment: 34 large runs nearly fill the first; the next start is killed, and then failed, before the append, in the middle of it, after the segment's sync, at the new segment's write and sync, at the publication of `RANGE` and at the directory sync of the roll, the run absent and the successor gone each time; last it is killed after the witness, and the run is there, in the second segment |
| `seam-requests` | 12 (one format) | the seam requests themselves, with nothing open: arming a point that exists and one that does not, a negative skip, what `disarm` replies. Each point is armed only after `disarm` reported the one before |
| `seam-rearm` | 10 (one format) | arming while a point is armed: an unknown name first, then the refusal for another point and for the same one, arming again after `disarm`, and a name with a control character and quotes. It needs drivers that refuse a second `arm` |
| `request-binding` | 22 streams | how a driver reads its input: bytes as numbers, folded names, `null` for a request and for elements, a key given twice (text, lists, bytes, maps, two cases), what ends the driver with status 1, and two requests answered with no newline while the input stays open |

Requests that must fail (an unknown topic, a stale commit, a read past the end) are part of the traces: the error codes
are compared too.

## Limits

- It compares stores and driver replies. Comparing wire bytes needs the server and is not built.
- The two command-line tools are not driver requests. `scripts/cli_compare.py` compares them with Go's, and
  `make tools-compare` runs it.
- The traces are a start, not coverage. Each row of the port adds traces for what it ports.
- A driver without `fix_inputs` stops at it; run such a driver with `--without-seam`.
