# Port notes

Phase 1 of the Rust engine is a faithful port of the Go engine: the same on-disk bytes, the same wire bytes, the same
error codes, the same results on the conformance suite. This file records how the Rust code maps to the Go code, each
Go behavior the port keeps on purpose, each it changes, and what is not yet known.

## State

| Row | What | State |
| ---: | --- | --- |
| 0 | Workspace, layout, JSON as Go writes and reads it, the test seam, the conformance driver, the differential driver | Done |
| 1 | Wire codec | Done |
| 2 | Segment frames, checkpoints, the record scanner | Done |
| 3 | Index sidecars and ID structures | Done, except what acts on the segment layer or the stream (note 24) |
| 4 | The journal, the log state, the sync primitives, the replayer | Done |
| 5 | The segmented store's files: segments, their scan, the segment log, the index and filter hints, the `RANGE` file | Done |
| 6 | The node: opening, publishing, reading, committing, the publish queue, the size cap, and the node's half of a segmented store with its retention | Done |
| 7 | Retention of a legacy journal | Done |
| 8 | Backup, verification, migration, inspection, repair, upgrade, and the two command-line tools `dost-repair` and `dost-storage` | Done |
| 9 | The workflow log | Done |
| 10 | The workflow store | Done |
| 11 to 14 | The server and everything after it | Not started |

Every request of the driver works, the `wf_` requests among them. All 176 conformance pairings pass
(`rust/receipts/row-10/conformance.txt`). The differential agrees with Go at every comparison, 42 of them, and every
reply in it is the same bytes in both engines. The two tools agree with Go's on each of 275 command lines
(`rust/receipts/row-10/tools-compare.txt`).

## Map from Go to Rust

One Rust module per Go file, with the same name, so the two can be read side by side. A module that is still a stub
says so in its first line and names its row.

| Row | Go | Crate | Module | State |
| ---: | --- | --- | --- | --- |
| 0, 6, 8, 10 | `cmd/dost-conform/main.go`, `workflow.go` | `dostoevsky-cli` | `conform`, binary `dost-conform` | ported |
| 0 | `internal/seam/seam.go` | `dostoevsky-core` | `seam` | ported |
| 0 | `internal/seam/points.go` | `dostoevsky-core` | `seam` (`POINTS`, `arm`, `disarm`, `due`, `fire`, `at`) | ported; the points of rows 9 and 10 are not reached yet |
| 0 | the sentinel errors in `node.go` and its neighbours | `dostoevsky-core` | `errors` | ported |
| 0 | `encoding/json` as the engine uses it | `dostoevsky-format` | `gojson`, `base64` | ported for strings, integers and bytes |
| 0 | `strconv.Quote`, as `%q` in error texts | `dostoevsky-format` | `goquote` | ported, for text and for bytes that are not UTF-8 |
| 0, 4 | `encoding/json` binding a value to a struct | `dostoevsky-format` | `gobind` | ported for the driver's request and the journal's entry |
| 1 | `wire/wire.go` | `dostoevsky-wire` | `wire` | ported |
| 2 | `frame3.go` | `dostoevsky-format` | `frame3` | ported |
| 2 | `checkpoint3.go` (format half) | `dostoevsky-format` | `checkpoint3` | ported |
| 2 | `recordscan.go` | `dostoevsky-format` | `recordscan` | ported |
| 2 | `crcTable` in `journal.go` | `dostoevsky-format` | `crc32c` | ported |
| 2 | `Time.UnmarshalJSON` | `dostoevsky-format` | `gotime` | ported (reading) |
| 3 | `admission.go` (the sketch) | `dostoevsky-core` | `admission` | ported |
| 5 | `admission.go` (admission and eviction) | `dostoevsky-core` | `seglayer` | ported |
| 3 | `id_index.go` (the index) | `dostoevsky-core` | `id_index` | ported |
| 6 | `id_index.go` (`storedID`) | `dostoevsky-core` | `node` (`Stream::stored_id`) | ported |
| 3 | `idfilter.go` (the filter) | `dostoevsky-format` | `idfilter` | ported |
| 5 | `idfilter.go` (the cache, the `.bloom` file, `PrepareIDFilters`) | `dostoevsky-core` | `seglayer` | ported |
| 3 | `location_index.go` | `dostoevsky-core` | `location_index` | ported |
| 3 | `segindex.go` | `dostoevsky-format` | `segindex` | ported |
| 4 | `journal.go`; `frameAt` and `laterFrames` of `repair.go` | `dostoevsky-core` | `journal` | ported |
| 4 | `entry` and the types it points to (`journal.go`, `node.go`, `retention.go`) | `dostoevsky-core` | `entry` | ported |
| 4 | `logstate.go`; `startNextOf` of `segindex.go` | `dostoevsky-core` | `logstate` | ported |
| 4 | `sync_linux.go`, `sync_other.go`; `syncDir` of `backup.go` | `dostoevsky-core` | `sync` | ported |
| 4, 5 | `os.MkdirAll`, `os.ReadDir` and `os.RemoveAll` as the engine uses them | `dostoevsky-core` | `goos` | ported (note 111) |
| 5 | `seglayer.go` | `dostoevsky-core` | `seglayer` | ported |
| 5 | `segmented_node.go` (the `RANGE` file, the abandoned first initialisation) | `dostoevsky-core` | `segmented_node` | ported |
| 6 | `segmented_node.go` (the methods of the node) | `dostoevsky-core` | `segmented_node` | ported |
| 6 | `batch.go` | `dostoevsky-core` | `batch` | ported |
| 6 | `cap.go` | `dostoevsky-core` | `cap` | ported |
| 6 | `node.go` | `dostoevsky-core` | `node` | ported |
| 6 | `notify.go` | `dostoevsky-core` | `notify` | ported |
| 6 | `publish_batch.go` | `dostoevsky-core` | `publish_batch` | ported |
| 6 | `publish_queue.go` | `dostoevsky-core` | `publish_queue` | ported |
| 6 | `stream.go` | `dostoevsky-core` | `stream` | ported |
| 7 | `retention.go` | `dostoevsky-core` | `retention` | ported |
| 8 | `backup.go` | `dostoevsky-core` | `backup` | ported |
| 8 | `migration.go` | `dostoevsky-core` | `migration` | ported |
| 8 | `repair.go` | `dostoevsky-core` | `repair` | ported |
| 8 | `upgrade.go` | `dostoevsky-core` | `upgrade` | ported |
| 9 | `workflow_log.go` | `dostoevsky-core` | `workflow_log` | ported |
| 10 | `workflow/store.go` | `dostoevsky-workflow` | `store` | ported |
| 11 | `wireserver/conn.go` | `dostoevsky-server` | `conn` | stub |
| 11 | `wireserver/pool.go` | `dostoevsky-server` | `pool` | stub |
| 11 | `wireserver/sequencer.go` | `dostoevsky-server` | `sequencer` | stub |
| 11 | `wireserver/server.go` | `dostoevsky-server` | `server` | stub |
| 12 | `clienthttp/handler.go` | `dostoevsky-server` | `clienthttp` | stub |
| 12 | `peers.go` | `dostoevsky-core` | `peers` | stub |
| 13 | `sketch/hll.go` | `dostoevsky-core` | `sketch::hll` | stub |
| 13 | `sketch/hot_topics.go` | `dostoevsky-core` | `sketch::hot_topics` | stub |
| 13 | `sketch/latency.go` | `dostoevsky-core` | `sketch::latency` | stub |
| 4 | `checkpoint3.go` (the replayer) | `dostoevsky-core` | `replay` | ported |
| 8 | `cmd/dost-repair`, `cmd/dost-storage` | `dostoevsky-cli` | binaries of the same names (`repair_tool`, `storage_tool`, `goflag`) | ported |
| 11 | `cmd/dostoevsky-server` | `dostoevsky-server` | binary of the same name | not started |
| 12 | `cmd/dostoevsky-gateway` | `dostoevsky-server` | binary of the same name | not started |
| 14 | (none) | `dostoevsky-py`, `dostoevsky-node` | | empty |

`peers` and the `sketch` package are in `dostoevsky-core`. `clienthttp` and the gateway binary are in
`dostoevsky-server`. Not ported in phase 1: `cmd/plots`, `cmd/sketchreport`, `examples/`, `benchmarks/`, the existing
clients. `benchmarks/rustcore` is a frozen record of an earlier prototype: it lies outside `rust/`, is not a workspace
member, and the gates do not touch it.

Where a Go file mixes encoding with file access, the encoding goes to `dostoevsky-format` and the file access to
`dostoevsky-core`. The placement of the row 4 files in the table is provisional until they are ported.

## What Go does, and what Rust does

### The JSON encoding

1. **The format is the output of Go 1.27.0's `encoding/json`.** Go writes `<`, `>` and `&` as `\u003c`, `\u003e`,
   `\u0026`; U+2028 and U+2029 as escapes; control bytes as `\b`, `\f`, `\n`, `\r`, `\t` or `\u00XX`; struct fields in
   declaration order and map keys sorted by bytes. Rust (`gojson`) writes the same bytes. Checked against 2,075 strings
   written by Go 1.27.0.
2. **Invalid UTF-8.** Go 1.27.0 writes each invalid byte as the three bytes EF BF BD; earlier releases wrote the six
   characters `\ufffd`. Rust writes the 1.27.0 form and reads both. Go replaces one invalid byte at a time; Rust's own
   lossy conversion replaces a whole invalid sequence at once, so `gojson` does not use it.
3. **What Go's decoder accepts.** Invalid UTF-8 inside strings, unpaired surrogate escapes (replaced by U+FFFD, and what
   follows read again on its own), duplicate keys (the last wins), and nesting up to 10,000. Rust accepts the same and
   refuses the same. Checked against 1,595 inputs through Go 1.27.0's decoder.
4. **Nesting to 10,000 must not overflow the stack.** Go's stacks grow; a Rust thread's does not. The reader, the
   writer and the destructor of `gojson::Value` keep their own stacks.
5. **A nil byte slice and an empty one differ on the wire.** Go writes a nil `[]byte` as `null` and an empty one as
   `""`. Rust carries such fields as `Option<Vec<u8>>`, and each ported function returns the same one of the two as Go.
   Checkpoints turn an empty group state into nil (`cloneState`); `CpGroup3::state` is `None` for empty.
6. **Times.** Go's `Time.UnmarshalJSON` accepts more than RFC 3339: an hour of one digit, a comma before the fraction
   of a second, a zone offset of up to 24 hours and 60 minutes. The stricter checks in the Go source are switched off.
   Rust (`gotime`) accepts exactly the same inputs. Checked against 5,318 inputs. Writing times, and floating-point
   numbers, are added in the row that first needs them.

### The driver

7. **Requests are bound as Go's decoder binds the request struct,** and that is more than "the last value wins".
   - A key matches a field by exact name, else by its folded name: ASCII letters without regard to case, and also
     U+017F (long s) for `s` and U+212A (the kelvin sign) for `k`, which share a case-folding orbit with them.
   - `null` leaves a field as it is; for a slice or a map it makes the field nil. `null` for the whole request gives
     the zero request, which is then run and answered like any other.
   - A `[]byte` field takes base64 text or an array of numbers from 0 to 255.
   - A key given twice is bound twice, onto what the first left. Go decodes an array into the slice the field already
     holds, element over element, without clearing them, and cuts the slice to the new length without dropping what
     lay beyond. So in `{"nodes":["a","b","c"],"nodes":["z"],"nodes":[null,null]}` the field ends as `["z","b"]`. A
     map keeps its earlier entries; each new value starts from zero. `conform::Slice` carries the elements beyond the
     length for this.
   - Base64 text given to a `[]byte` field that already has bytes is written over the start of them, and the field is
     cut to the decoded length. What lay beyond stays and comes back with a later `null` element:
     `{"value":"aGk=","value":"","value":[null]}` binds `value` to the one byte `h`. This is Go 1.27.0. Go 1.24.7 made
     a new array there and the answer was a zero byte; 23 of the 7,621 rows differ between the two releases, all of
     this kind.
     Text longer than the bytes the field holds at that moment is written the same way: over the array, when the
     array once held that many bytes, so that older bytes beyond the text remain; into zeros otherwise. The last four
     rows hold Go 1.27.0's answers for this.
   - An unknown field, a value of the wrong type, a number outside the field's type, or an integer written with a
     fraction or exponent ends the driver with status 1 and no reply.
   - A request needs no newline: it is answered when its value is complete, and one may span lines.

   `rust/testdata/driver-requests-go.txt` holds the Go driver's own binding of 7,625 inputs, written by Go 1.27.0
   (`driver_vectors_test.go.txt`), and the Rust driver reproduces every row.
8. **A Go error can wrap several sentinels,** and the Go driver reports the first match in a fixed order. Rust's
   `errors::Error` carries every kind it wraps and `Error::code` applies that order. The three workflow codes
   (`start_conflict`, `stale`, `missing`) join with the workflow layer.
9. **`fix_inputs` must come before anything is opened.** Go's `seam.Fix` is not safe while a node or store is in use.
   The Rust driver refuses `fix_inputs` once a node or store is open.

### The seam

10. **Clock and random source follow Go's `internal/seam`.** The k-th reading after `fix` (k from 0) is
    `start + k * step`; `advance` moves the clock without counting as a reading; random bytes are
    SHA-256(seed || counter) blocks with seed and counter as 8 bytes little-endian, and what is left of a request's last
    block is not used again. Checked against 20 readings and 32 requests made of the Go package.
11. **Write order.** Where Go writes partitions and consumer groups it holds in maps (legacy retention, the legacy
    export of a segmented store, migration), it writes partitions ordered by topic and then number, and groups by name.
    Checkpoints order partitions by their stored identifier. Rust must write in these orders; a Go map written in map
    order anywhere else is a defect to report, not a behavior to copy. Nothing ported so far writes from a map.
12. **Named points.** Go's `internal/seam/points.go` lists 18 points. `Arm` refuses a name that is not in the list. An
    armed point fires exactly once, the first time it is reached after `skip` earlier times; `skip` is signed, and with
    a negative value the point never fires. `Disarm` reports whether the point fired. A point that does work before it
    fires calls `Due`, then `Fire`; every other point calls `At`. Rust's `seam` carries the same list and the same
    functions (`due`, `fire`, `at`), and the driver's `arm` and `disarm` reply as Go's do. Each ported module must
    reach each point at the boundary its Go counterpart does; nothing ported so far contains one.

    Two more rules of the point contract:
    - **A kill point writes one line to standard error before the process dies:** `seam: killing at <point>, pass <n>`,
      with n = skip + 1, then SIGKILL. `seam::kill_line` builds it, and a test starts a process that dies this way
      and checks the line and the signal.
    - **A point stays armed until `disarm`,** whether it has fired or not, and `arm` is refused meanwhile. The order
      and the texts are Go's. A name that is not a point is refused first: `seam: no point is named "<name>"`. Then
      the armed point refuses: `seam: point "<armed>" is armed and disarm has not reported it`, which names the point
      that is armed, not the one asked for. Both are the error `other`; only the code is compared between engines.
13. **The system's random source.** Unset, Go reads `crypto/rand`; Rust reads `/dev/urandom`. Platforms without that
    file need another source before the workflow layer can run there.

### The wire codec

14. **Names, keys and message IDs are bytes.** They are Go strings, checked for UTF-8 only where the protocol says so.
    Rust uses byte slices for the same reason. A decoder returns what it decoded together with its verdict, as the Go
    functions do: a refused request still carries the ID its ERROR must answer.
15. **`io.ReadFull` tells an input that ended before a part of the HELLO from one that ended inside it.** Rust's
    `read_exact` does not, so `read_hello` reads in its own loop and reports `Eof` or `UnexpectedEof` as Go would.

### Frames and checkpoints

16. **`checkpoint3.go` is split.** Its encoding (frames, the builder, `readCheckpoint3`) is in `dostoevsky-format`. Its
    replayer applies frames to the log state, so it is ported with `logstate`, in `dostoevsky-core`, in row 4.
17. **Record times.** Go carries a `time.Time` and converts at the frame, refusing an instant outside what an i64 of
    nanoseconds holds. Rust carries the nanoseconds, so such a time cannot be formed and there is nothing to refuse.
    `i64::MIN` stands for Go's zero time, as in the frame.
18. **The scanner's integer reader wraps on overflow.** Go's `canonicalUint` multiplies before it checks the digit
    count, and Go integers wrap. Rust uses wrapping arithmetic there; ordinary arithmetic panicked on a 19-digit number.
19. **Error texts.** Only error codes are compared between engines. The frame and checkpoint errors nevertheless carry
    Go's texts word for word, and the vectors check them.

### The build

20. **The source release copies `rust/` as it stands** (`scripts/release.sh`; a test requires every top-level directory
    to be listed). Cargo's build output therefore goes to `.dev/rust-target`, outside `rust/`.
21. **Fuzz targets.** `wire_test.go` and `frame3_test.go` have Go fuzz targets. Rust has none yet. In their place the
    tests replay the Go functions' own results on inputs damaged in many small ways (7,998 wire frames; 4,018 frame
    rows; 535 checkpoint streams; 801 segment index rows), and its results on large inputs and at the limits
    (`wire-more-go.txt`, `driver-requests-go.txt`, `frametime-go.txt`).

## Observed in the Go engine

22. **Without the seam, two runs of the Go engine differ in more than record times.** The differential driver, run
    with the Go engine against itself, shows differences in the legacy journal and the segment logs, and also in the
    `.idx` and `.bloom` sidecars and in a backup's `journal.v1`. **With the seam fixed they all vanish:** with a Go
    driver that serves `fix_inputs`, the Go engine against itself is identical in every trace, replies and files, in
    six runs out of six (`receipts/seam/`).
23. **A case without a `switch` step never runs its second engine.** The runner counts a case once per ordered pair of
    engines, and uses the second only after a `switch`. `incomplete-backup-directory` has none, so its pairing "Go then
    Rust" is the Go engine alone and passes whatever the Rust driver does. Two of the 28 passes of a run with both
    drivers are of this kind (`receipts/seam/conformance-pairings.txt`).

47. **`checkpointFollows` and a partition the checkpoint lacks.** Go at `c194afd` dereferenced a nil part there and
    stopped the process, when this state's partition ID is missing from the checkpoint's state and its name is the
    zero partition. Since `main` `f6816266` Go returns an error, `partition id N (name) is not in the checkpoint`,
    which is the text Rust returned from the start. `logstate-go.txt` has five steps that reach it.
## Index structures

24. **Three of the five files are split.** `segindex.go` and `location_index.go` are ported whole, apart from
    `startNextOf`, which reads the log state and comes with it. Of `idfilter.go` the filter is ported; its cache, the
    `.bloom` side file and `PrepareIDFilters` are methods of the segment layer and come with it. Of `id_index.go` the
    index is ported; `storedID` reads the journal and comes with the stream. Of `admission.go` the sketch is ported;
    admission and eviction act on the segment layer's cache and come with it.
25. **The ID table visits entries in Go's order.** A lookup stops at the first entry the caller confirms, so the order
    in which equal hashes are visited is behavior. Rust uses Go's slot function, growth rule and probe order; `each`
    and `lookup` are checked to visit in the same order as Go's.
26. **Partitions are held in maps and written sorted.** Go's index holds partitions in maps and sorts the keys when it
    writes the idx file. Rust holds them in ordered maps. The bytes are the same.
27. **The producer-ID fingerprint is seeded per process in both engines.** Go uses `maphash.MakeSeed`; Rust seeds its
    hasher once per process. The fingerprint is never stored, so the two need not agree.
28. **The location index stores a negative gap as a large unsigned number,** and adding it back wraps to the right
    address. Rust uses wrapping arithmetic there, as Go's integers do.

29. **The time field of a frame.** Go carries a `time.Time` and converts at the frame (`timeToNanos`,
    `nanosToTime`): the zero time is the reserved value, the smallest i64; an instant outside what an i64 of
    nanoseconds holds is refused. Rust carries the nanoseconds and converts where a time arrives as text, with
    `frame3::time_to_nanos` and `nanos_to_time`. `frametime-go.txt` holds Go's answers at both ends of the range, one
    nanosecond inside and outside, and for 900 other instants.
30. **`seal_frame3` checks its slice.** Go's `sealFrame3` is unexported and panics when fewer than 14 bytes follow
    `start`. The Rust function is public: it writes nothing and returns false.
31. **The handshake compares digests with the `subtle` crate.** Go uses `subtle.ConstantTimeCompare`; Rust uses
    `ConstantTimeEq` from `subtle` 2.6.1, the workspace's one outside crate (`DEPS.md`).
32. **Encoders leave the destination alone when they refuse.** Go's `AppendRequest`, `AppendReply` and `AppendHello`
    return `dst` unchanged with the error. The Rust ones append nothing. `wire-more-go.txt` holds Go's verdict and
    bytes for 5,577 calls of the three, and for 2,968 large inputs to the decoders, up to a body one byte beyond the
    maximum.

33. **Names in error texts are quoted as Go's `%q` quotes them.** Go writes a control character as `\x01` and a line
    end as `\n`; Rust's `{:?}` writes `\u{1}`. `dostoevsky-format::goquote::quote` is `strconv.Quote` for valid UTF-8.
    Which characters beyond ASCII are printed as they are comes from a table Go writes (`goquote_table.rs`, by
    `rust/testdata/quote_table.go`): the standard library's own notion differs, it escapes combining marks. The table
    follows the Unicode tables of the Go release that wrote it.
34. **CRC-32C says which implementation it uses.** `crc32c::backend` returns `sse4.2`, `armv8-crc` or `table`, by the
    same checks as `update`. The test that replays Go's CRC rows prints it.
35. **A decoded segment index carries its footer.** Go's `decodeSegIndex` returns the footer beside the index, and the
    loader assigns it to the index after one more check. Rust's `decode_seg_index` sets it on the index it returns,
    so no decoded index holds an empty footer.
36. **The ID table loses the largest offset, in both engines.** It stores an offset plus one and reads zero as an
    empty slot, so an offset of 2^64 - 1 wraps to zero: the entry is counted and never found. Go's integers wrap;
    Rust uses wrapping addition there, and 19 rows of `idtable-go.txt` hold Go's answers for such tables. A record
    offset cannot reach that value in a real store (offsets fit an int64).

## The journal, the log state and the replayer

37. **The log state reports the first fault in ascending order,** in both engines: the first partition ID, then the
    first group by name. Go kept partitions, groups and floors in maps and reported whichever its map order reached;
    since `main` `f6816266` it walks them in order (`order.go`), as Rust's ordered maps always did. The Go rows for
    these steps still hold only what did not depend on the order; the writer can say more when the rows are next
    written.
38. **A step that fails leaves the log state as it was,** in both engines. The Rust test checks it after every
    failing step of the 19,276.
39. **`ensure` with an error.** Go returns an ID and "created" beside the error (`pid, true, err`) when the ID it
    picked cannot be defined; they mean nothing. Rust returns the error alone.
40. **Texts with a topic that is not UTF-8.** Go's texts hold a topic's bytes as they are. Rust's texts are strings,
    so such a topic shows U+FFFD there. A group name is quoted with `%q` in both and reads the same.
41. **The replayer returns what it applied** (`Applied::Record`, `Applied::Commit`, `Applied::Checkpoint`) where Go
    calls `OnRecord` and `OnCommit`. The order is the same: the state is advanced first.
42. **A journal entry is written and read as Go's JSON writes and reads it** (`entry.rs`, note 7 for the reading).
    Unknown keys are ignored, as `json.Unmarshal` ignores them. A time is a string like any other: its escapes are
    decoded, and the result is read as RFC 3339. That is Go 1.27.0. Go 1.24.7 read the text between the quotes as it
    stood and so refused a time written with an escape, such as `"2026-11-28T10:00:00\u005a"`; that is the one row of
    `journal-entries-go.txt` on which the two releases differ.
43. **The zone of a record's time is carried only where it must be.** A time is moved to UTC when it is read, as
    long as its year in UTC is within 0 to 9999. Both engines stamp records in UTC, so their own journals hold `Z`
    only. A time whose year in UTC falls outside those years cannot be written in UTC:
    `0000-01-01T00:00:00+00:01` is in year -1, `9999-12-31T23:59:59-00:01` in year 10000. Such a time keeps the zone
    it was written with, in Go and in Rust, and is written back with it: `Record::zone` holds the offset, and is
    zero for every other time. 14 rows of `journal-entries-go.txt` are of this kind ("ok zoned"), at both edges, a
    nanosecond and a minute to either side; Rust writes each back byte for byte, and `retention-go.txt` has whole
    journals that hold such times, before and after a retention (note 83). The rule is Go's `decodeEntry`, which
    the writer of the rows calls.
44. **Journal errors.** `JournalError` has a variant for each thing Go's callers tell apart (`ErrIncompleteBackup`,
    `ErrJournalFull` and `ErrLimit`, the lock, an injected failure) and Go's text for what recovery finds. Two kinds
    of text differ: an error of the system has Rust's wording (`No such file or directory (os error 2)` where Go
    says `open x: no such file or directory`), and a payload that verifies but does not bind has Rust's reason where
    Go has its JSON decoder's words. Recovery puts `frame at N: ` before that reason and `read` does not, as in Go.
45. **Go's replaceable functions are not ported.** `syncParent`, `syncFile`, `syncData`, `oneIdentity` and
    `replayChunk` are variables that Go's tests replace. Rust has the named points for the first three
    (`dirsync`, `journal.write`, `journal.sync`), a field for the last (`Journal::replay_chunk`), and no stand-in for
    a set-user-ID process.
46. **`close`.** Go joins the errors of closing the two descriptors. Rust closes them when the journal is dropped
    and reports nothing; there is nothing to do about such an error at that point.
48. **A journal that holds frames refuses writes until it is recovered.** `open_journal` leaves `end` at 0, as Go's
    `openJournal` does, and `recover` moves it to the end of the last frame that verifies. Go's journal is internal
    and its one caller recovers before it writes. Rust's is a public type, so it guards itself: its state is private
    (`end()`, `fenced()`, `torn()`, `path()`), and `append`, `append_within` and `write_frames` on a journal that
    held bytes when it was opened return `NotRecovered` until a `recover` has succeeded. An empty journal can be
    written at once. A `recover` that fails leaves it refusing.
49. **A journal that ends before its measured size.** `recover` measures the file and then reads it. A read that
    finds no bytes where the size said there were some is an error in both engines (`EOF`, with `frame at N: `
    before it when a frame's body is what is missing), and the file is left alone. A read that returns some bytes
    and fewer than asked for is a torn tail, which is cut.

## The segment layer

50. **No file-system interface.** Go reaches the file system through `fsys` and `fsFile`, which its tests replace to
    make a write, a sync or a rename fail. Rust calls the standard library, and the named points (`segment.write`,
    `segment.sync`, `workflow.mid_append`, `range.publish`, `dirsync`) are where a test makes them fail. A failure
    of a rename or of the sync of a segment's directory cannot be injected in Rust for now; the code paths for them
    are ported and are not exercised by a test.
51. **One owner instead of two mutexes.** Go guards the sealed IDs, the index cache and the pins with `mu`, and loads
    cold indexes under `indexLoad`, so that readers can run beside the writer. `SegLog` is one value with exclusive
    access; the node that owns it supplies the locking when it is ported. A sealed index is shared as an `Arc`.
52. **The index file of a sealed segment is written before `roll` returns.** Go does that when `sealAsync` is off,
    which is how its tests run; the engine turns it on and writes the file in the background, waiting for it on
    close. The file is a hint that is rebuilt when missing, so what a store holds after `close` is the same.
53. **The log's state is private,** read through `ids()`, `active()`, `state()`, `counters()`, and a segment's through
    `id()`, `end()`, `torn()`, `last_frame()`. Only the log appends to a segment, so that a failed write always
    stops the log. Go's `publishBuf` and `bytes` are fields of the log here too, for the node's write path.
54. **`segmented_node.go` is one module.** `rangeBytes`, `readSegmentRange`, `checkSegmentRange`,
    `ensureSegmentRange`, `writeSegmentRange`, `partialMarker`, `clearAbandonedInit` and `abandonedFirstInit` came
    with row 5. The methods of `Node` (`openSegments`, `segmentRecord`, `segmentPrior`, `segmentRoll`,
    `segmentAppend`, `segmentBatch`, `segmentCommit`, `segmentRetain`, `readSegmentPage`) came with row 6, as
    methods of the node's state that take the segment log beside it.
55. **`PrepareIDFilters` for the log.** `SegLog::prepare_id_filters` is the body of the Go method after the node's own
    checks (closed, not segmented). Go stops between segments when its context is cancelled; the log asks its
    caller before each segment, and the node answers from its context.
56. **Errors.** `SegError` has `Corrupt` for Go's `CorruptLogError`, `CorruptLog` for `ErrCorruptLog` with other
    words, `Uncertain` for `errSegUncertain`, `Write` for "segment write: ", and `Failed` for the error a stopped
    log repeats. Texts are Go's, with Rust's wording where the system's own words appear.

## The node

57. **The node is shared behind an `Arc`.** Go's publish queue drains on a goroutine that outlives the call that
    started it. Rust's drains on a thread, which needs the node to outlive the call too, so `Node::open` returns
    `Arc<Node>` and `publish` is called on it. Every other method takes `&self`.
58. **One condition wakes every waiter.** Go's stream holds a channel that the next change to its partition closes.
    Rust keeps a count of changes for the node and a condition: any change wakes every waiter, and each looks at
    its partition again, as Go's waiters do after their channel closes. A waiter never misses a change: it reads
    the count while it holds the node's lock.
59. **`legacyOnly` came with the node.** `openNodeFormat` calls `legacyOnly` and `upgradeRequired` (`upgrade.go`) before
    it recovers a legacy journal, so both were ported with row 6. `UpgradeJournal` came with row 8.
60. **Go's context is a deadline, a flag, or neither** (`node::Context`). Go's waiter wakes the moment its context
    ends. Rust's sleeps until the deadline, and one that can be cancelled looks at the flag every 2 milliseconds,
    because a cancellation cannot reach the node's condition. `ctx.Err()` is `Context::err`, with Go's two texts.
61. **`Await` is `wait_for`.** `await` is a reserved word in Rust.
62. **A stream exists once it holds something.** Go's `stream` makes an empty entry for any partition asked about
    and removes it again in four places when it is still empty. Rust makes the entry when a record, a group or a
    retention seed goes into it, so there is nothing to remove. For a segmented store Go keeps a pointer from the
    stream to the partition's state in the log; Rust reads that state where Go follows the pointer.
63. **A key or an ID that is not UTF-8.** Go's `Publish` refuses it with `ErrInvalid`. Rust takes `String`, which
    cannot hold one, so the check has nothing to refuse. The driver never passes one in either engine: decoding the
    request replaces such bytes first.
64. **Where Go's map order decides, Rust goes by name.** Three places: which topic a reopened journal reports as
    "removed or resized", which group of a retention seed is found to be there already, and which floor's fault
    `Retain` reports. Go's answer there changes from run to run; the differential marks such requests `refuses`.
65. **A frame refused during replay keeps its kind.** Go wraps the callback's error (`replay at N: %w`), so opening a
    journal whose frame conflicts answers `conflict`. `JournalError::Replay` carries text only; the node keeps the
    error its callback returned and gives its kinds to the error it reports.
66. **`topology` is not computed.** Go's `Open` stores the SHA-256 of the configuration without the node's own name.
    Only `peers.go` reads it (row 12), which brings it.
67. **A segment is retired in one step, by the node alone.** In Go, `segLog.retire` forgets any segment and unlinks
    its side files, and the loop in `segmentRetain` is what checks that a segment may go and moves the range file
    first; nothing but the node's lock stands between another caller and those functions. In Rust everything in
    the segment layer that changes a file is internal to the crate (`open_seg_log`, a scan that may truncate,
    `create_segment`, the log's `start`, `append`, `roll`, `retire`, `write_segment_range` and the rest), and
    `segmented_node::retire_segment` is one pass of that loop as one function: the oldest sealed segment, every
    record below its floor, the range file moved and durable, the file removed, the directory synced, and only
    then the log's `retire`. Asked for any other segment it changes nothing.
    **What a stopped log still writes.** After a failed append, roll, range publication or directory sync the log
    refuses every further append, commit, roll and retirement until the store is opened again: no log frame, no
    range file and no deletion. One kind of write is still made, as in Go: a sealed segment's index file and filter
    file are caches of what the segment holds, and whoever needs one and finds no valid file rebuilds it from the
    segment and writes it. A read of a sealed segment does that on a stopped log, and `retire_segment` does it for
    the oldest segment before it looks at the floors, so a refusal can write an index file too. A test removes the
    file and requires the same bytes back and nothing else changed, in both cases.
68. **The visitor of `find_ids` gets a reader.** Go's visitor in `segmentPrior` calls `readLocatedRecord` on the log
    it is being called from. Rust's log is borrowed for the visit, so the visitor is handed a `SegReader` that
    reads from the active segment or opens a sealed one. No pin is taken: nothing can retire a segment during the
    visit.
69. **Where Go would stop the process.** `Read` dereferences the record of the entry at a location, and
    `segmentRetain` indexes the log's states with a partition ID from a sealed index. An entry that is not a
    record, or an ID the log does not define, is a nil dereference in Go. Rust returns an error for each.
70. **`Fold` takes a codec.** Go's `Fold` is generic over the state and uses `encoding/json` on it. Rust's takes two
    functions, one that writes the state and one that reads it. `Pipe` is as in Go.
71. **`Notifications` hands out a subscription.** Go returns a channel and a release function. Rust returns a
    `Subscription` with `fired`, `wait` and `release`; dropping it releases it, and a second release does nothing,
    as Go's `sync.OnceFunc` makes sure of.
72. **The publish queue's test hooks are not ported.** Go's queue has `now` and `yield`, which one of its tests sets
    to drive `gather` without the clock. Rust's `gather` reads the clock and yields the thread. `write_queued`,
    which decides how a group is written, is tested directly.
73. **`close` returns no error.** Go joins the errors of closing the segment log, the journal and the journal file
    the last retention replaced. Rust closes them by dropping them, which reports nothing.
74. **A journal file that holds only a marker is not "unrecovered".** A segmented store keeps its format marker in
    `journal.v1` and never replays it. `Journal::check`, which `Retain` and a legacy batch ask as Go asks
    `j.failed`, reports a failed write and nothing else. The first version reported note 48's refusal too, and
    retention on a reopened segmented store was refused; the `store-kills` trace found it.
75. **The zone of a time at the year edge** is kept since row 7 (note 43), which brought the first path that writes
    again a record it read.
76. **`verify` is row 8.** `VerifySegments` is in `backup.go`. The driver named row 5 for it before.

## Retention of a legacy journal

77. **The staging file.** Go's `os.CreateTemp(dir, ".retention-*")` makes a file for its user alone under a name that
    ends in a random number. Rust makes `.retention-<number>` the same way, with a number from the clock and the
    process ID, and tries another when the name is taken. The name is never read back: the file is renamed over the
    journal, or removed when retention fails. A process killed during retention leaves it, in both engines, and
    nothing removes it. The differential compares such a file by its content (`scripts/differential.py`, `tree`).
78. **One journal, with its file replaced.** Go builds a second `journal` on the staging file and hands it the lock
    of the first. Rust keeps the one `Journal` and gives it the new file and its end (`Journal::replace`), which
    returns the old file. The old file stays open, cut to one fence frame, until the next retention or the close.
79. **A failure after the rename** stops the journal with Go's two texts, without the words a failed write gets:
    `JournalError::Replaced`. Go joins that error with the error of closing the file an earlier retention replaced;
    Rust's close of that file reports nothing (note 73).
80. **The streams are replaced as a whole.** Go copies each rebuilt stream into the stream object the node already
    holds, because waiters hold it. Rust's waiters hold nothing of a stream (note 58), so the map is replaced and
    every waiter is woken once.
81. **Receipts are bound to their inputs and fail closed** (`scripts/rust_receipts.sh`). `environment.txt` names
    the commit, its tree, whether the working tree was clean, whether `Cargo.lock` is the committed one, and the
    versions of Go, Rust and `subtle`. `drivers.txt` has the SHA-256 of the two drivers the comparisons ran, and
    `still-clean.txt` checks after every other part that no tracked file changed and no new one appeared. Every
    cargo command runs with `--locked`. `status.txt` has the exit status of every part; the Go driver against
    itself counts each of its six runs, and both streams of every part are kept. Each file is staged, copied into
    place and compared, and ends with a line naming itself; a file that cannot be written or does not read back
    ends the run with status 3. Otherwise the script exits 0 only when every part passed and nothing is NOT_RUN,
    so on a machine without the pinned Go, and for as long as a pairing of the two engines differs, it exits 1 and
    says where.
82. **Why an example does not compile** (`scripts/rust_private_calls.py`). rustdoc accepts a `compile_fail` example
    that fails for any reason. Each of the 21 examples of `lib.rs` names, in its first line, the private item it
    calls. The script builds them as one new file and requires for each example exactly one error within its lines,
    a privacy error, naming that item. It creates its file under a name nothing else has and refuses to start while
    a file of an earlier run is there.
83. **A foreign journal is rewritten as Go rewrites it** (`retention-go.txt`, 34 rows). A record time in another
    zone is written back in UTC; one at either edge of the years keeps its zone (note 43). Go on `main` `f6816266`
    does both when it reads a journal, and Rust leaves the same bytes for every row.

## Backup, migration and the tools for a closed store

84. **A result together with an error.** Go's `InspectJournal`, `RepairJournal` and `UpgradeJournal` return a value
    and an error at once: a refused repair still reports what it found, and a failed upgrade still names the copy
    it made. Rust's return a pair, the report or the copy's name and a `Result<()>`.
85. **The hidden sibling's number.** Go's `os.MkdirTemp(parent, "." + name + ".backup-")` ends the name in a random
    number. Rust ends it in a number from the clock and the process ID and tries the next when the name is taken
    (as for retention's staging file, note 77). A process killed during a backup or a migration leaves the
    directory, in both engines, and nothing removes it. The differential compares it by content.
86. **What a scan's visitor refuses.** The scan of a segment reports a visitor's refusal as text. `scan_retained`
    keeps the error itself beside the scan, so that a context that ended and a corrupt log keep their kinds (as for
    replay, note 65).
87. **The migration writes through the destination's own node.** Go opens the destination with `OpenSegmented` and
    reaches into its segment log. Rust does the same through the node's lock: the source's records, floors and
    groups go in through `segment_append`, `apply_record` and `observe`, and the log is rolled before and after.
    A group's empty state becomes no state, as it does whenever the log state stores one (note 5).
88. **The text of a system error.** Go prints the system's reason in lower case with nothing after it, and
    where the `os` package made the call, the operation and the path before it:
    `stat nowhere/journal.v1: no such file or directory`. Rust's own text for the same error is
    `No such file or directory (os error 2)`. `errors::go_io_text` takes the number off and lowers the first
    letter, and `errors::named` puts the operation and the path in front. Every error of the journal and of the
    segment log is printed with the first. The second is used where a comparison with Go reaches: the journal
    file's open, the directory's own open for its sync, the journal an inspection looks for, the staging directory of a backup or a migration (whose
    missing parent is reported as `os.MkdirTemp` reports it), `RANGE` and the segments it names, the files of the
    workflow log, each step of writing `RANGE` (its rename with both paths, as Go's `*LinkError`), every removal, and
    the configuration file of `dost-storage`, and every sync, truncation and rename (note 104). Elsewhere an
    error of the system has Go's reason and no path. No reply of any differential trace differs between the engines as bytes: `backup-kills`, which
    had five such replies in each format, has none.
89. **Inspection, repair and upgrade are compared with Go on 461 journal files** (`repair-go.txt`, 1,844 rows): the
    report, the refusals, the journal afterwards and the file left beside it, byte for byte.
90. **A copy that ends early.** `copyDurably` uses `io.Copy` on a section of the journal, which copies what there
    is if the file is shorter than its size said. Rust's loop does the same.
91. **The two command-line tools.** `dost-repair` and `dost-storage` are binaries of `dostoevsky-cli`; what they do
    is in `repair_tool` and `storage_tool`, which take the arguments and the streams, so the tests call them.
    `goflag` reads flags as Go's `flag` package does: one or two dashes, `-name=value` and `-name value`, a
    boolean that takes no value unless it is given with `=`, `--` and the first argument that is not a flag ending
    the flags, Go's messages for a flag that is not defined, a value that is missing and a boolean that does not
    parse, and Go's usage text. `dost-repair` ends with 0, 1 or 2 as Go's does; `dost-storage` with 0 for `-h`, 2
    for a flag it cannot read and 1 for every other failure. `scripts/cli_compare.py` runs each tool beside Go's,
    from a link of the same name and each on its own copy of the same directories, over 275 command lines: 123
    for `dost-repair` and 152 for `dost-storage`. It compares the exit status, standard output, standard error and
    every file left anywhere in the engine's own directory, the working directory and what a case writes beside
    it. The numbered names (`journal.v1.damaged-N`, `journal.v1.pre-upgrade-N`, `.NAME.backup-N`) are matched by
    what they hold, and two of them in one directory stay two. The cases with names that are not UTF-8 are skipped
    only where making such a name fails with `illegal byte sequence`; the last line then says they are not
    covered, and `--all-cases`, which the receipts pass, makes that a failure. `make tools-compare` runs it, on the binaries Cargo
    reports it built, and it is a part of the receipts. The upgrade diagnostic says
    `dost-repair -data DIR -upgrade`, as Go's does, and this build has that tool.
92. **Signals in `dost-storage`.** Go ends the context of the work on an interrupt or a termination signal
    (`signal.NotifyContext`), so a long scan stops where it looks at the context, the staging directory is removed
    and the node is closed. Rust installs a handler for the same two signals that sets a flag, and a thread that
    looks at the flag every two milliseconds and cancels the context. What each signal did before is kept and put
    back before the node is closed, as Go's `stop` runs before its `Close`: a signal that was ignored is ignored
    again, which is what Go's runtime does with one that was ignored when the process began. Go's runtime cannot
    fail to take a signal. The system call can: then the signals already taken are given back, the node is closed
    and the tool ends with 1 and `watch for signals:` and the system's reason, words Go has no occasion for. The
    test is alone in `tests/signals.rs`, so in a process of its own. `tests/signal_cleanup.rs` starts the built
    tool on a legacy store of 32 records of a megabyte, for a migration and for a backup, and stops it at once (`SIGSTOP`). It lets the tool
    run a quarter of a millisecond at a time and looks at the directory each time the tool is stopped again. When
    the hidden directory of the destination is there and holds less than half of the source's bytes, the tool is
    held inside a copy with more than half of it to do, and the copy looks at its context before every record or
    every 128 KiB; the signal is sent to the stopped tool and it is continued. The tool ends with 1 and
    `context canceled`, and neither the destination nor the hidden directory is left. If the tool went past the
    half, or finished, within one such while, the work is begun again with a while a quarter as long, twelve
    times at most. The tool is changed in nothing for this: it has no point at which it waits to be told to go
    on, and neither has Go's. The test kills the tool if it has not ended and waits for it however the test
    leaves; a tool that ends on its own without a finished destination fails the test at once, and no wait lasts
    more than a minute. Go's tool does the same, run by hand on the same store. The comparison of the
    tools sends no signal: when one arrives relative to the work is timing.
93. **The words of a JSON error are go1.27.0's.** A text that is not JSON is refused in the words of that release's
    `json.Unmarshal`: the character that was not expected and where the scanner was
    (`invalid character 'x' looking for beginning of value`, `... in literal null (expecting 'l')`,
    `... in numeric literal`, `... in string`), the escape that is not one (``invalid escape sequence `\q` in
    string``), `exceeded max depth`, or `unexpected end of JSON input` for any text that ends early, whatever it
    ends in. A byte above 0x7F is spelled `'\xNN'`. An escape is shown between backquotes as it stands, or quoted
    as `strconv.Quote` quotes it when it holds a backquote, a space, U+FFFD, or anything that does not print or is
    not UTF-8; for `\u` it is the six bytes from the backslash, or as many as the text has. A value of the wrong
    kind is refused with a path: the type the text is bound to, then each name on the way as the text wrote it,
    with a member's key or an element's place among them and without the embedded structs
    (`json: cannot unmarshal string into Go struct field entry.Record.Number of type int`,
    `... into Go struct field entry.Seed.Groups.g.Next of type int64`). An element of a list is not called a
    struct field (`... into Config.Nodes.0 of type string`), and a text that is not an object is refused with the
    type alone (`... into Go value of type dostoevsky.entry`). Go 1.24.7 worded 3,785 of the 14,186 rows of
    `json-errors-go.txt` otherwise; the file holds go1.27.0's, and `tests/json_error_vectors.rs` replays every
    one. Two things keep other words. An error from a field's own decoder, a time or base64 text, is Rust's. And
    the conformance driver's requests are bound with the same helpers but under the field's bare name and a
    general type, as before: no case and no trace compares those words.
94. **The workflow log.** `WorkflowLog` holds the node and, under a mutex, the witness in memory, the running
    digest and the function that makes a new witness durable. Go keeps those three in the log and writes them
    under the node's lock; Rust takes the node's lock first and the mutex inside it, in `publish_batch` and at the
    end of opening, and nowhere else. Go's `persist` field, which its tests replace, is a boxed function that the
    tests inside the crate replace. Go keeps a 32 KiB scratch array in the log for hashing; Rust allocates it for
    each call. The digest is `dostoevsky-format::sha256::Hasher`, written to in pieces, whose `sum` does not end
    it, as Go's `Sum(nil)` does not. The names of the segment directory are read and sorted, which is the order of
    Go's `os.ReadDir`; a name that is not valid UTF-8 is no segment's name in either engine. `Inner::bare` and
    `Node::over` build the node the log holds, and `write_range` writes `RANGE` for a given last segment where Go
    builds a segment log by hand to pass to `writeSegmentRange`.
95. **The workflow log is compared with Go on 1,240 directories** (`workflowlog-go.txt`): each row holds a
    directory, the steps done to a log on it, what each step gave, and the directory afterwards, and Rust must
    give the same outcomes, error texts included, and leave the same bytes in every file. The clock and the
    randomness are fixed by the seam in both, so the identity, the witness and the segments are the same bytes.
    The rows cover what Go's own tests cover (a witness that fails, or is written and reported as failed, with and
    without a roll; damaged evidence; adoption of an older store, whole and damaged; a foreign witness; a missing
    successor) and every point of the seam at which a write, a roll or an opening can fail, on each pass.
    Opening a store syncs every directory above it up to the mount point, through the point `dirsync`, before
    anything else (`mkdirDurable`), and how many there are depends on where the temporary directory lies. So a
    fault at an opening is counted from the opening's own work (the step `armopen`), and a failure of the syncs
    above has rows of its own, for the first and for the last of them (`armabove`). The writer and the replay each
    find the number by arming `dirsync` and calling their engine's `mkdirDurable` until it passes. The writer
    gives the same rows with the temporary directory two, three and six directories below its mount, and the
    replay passes at two, three, four and six. A replay that reads and one that refuses run on stores with a witness and
    without, a batch holds 1024 items and is refused at 1025, and a tree may hold a directory with nothing in it,
    for the rows whose stray successor or staging name is one. Those failures are errors returned in the
    process. A process killed at the same points is driven by the `wf_` requests: note 102.
96. **Text that is not valid UTF-8 in a store another program wrote.** Go carries a key, an ID, a topic or a group
    name from a segment in a string, whatever its bytes, and go1.27.0 writes U+FFFD for each invalid byte when
    the string goes into JSON. `String::from_utf8_lossy` gives one U+FFFD for a multibyte sequence cut short,
    which is two or three bytes. `gojson::to_string_like_go` replaces byte by byte, and the export of a backup and
    the records read from a segment use it. `foreign-text-go.txt` holds eight such stores and the journal Go
    exports from each, and `tests/foreign_text.rs` requires the same bytes. A run of `regenerate.sh` under go1.27.0 changed
    no row of it.
97. **Receipts are bound to what was published.** `scripts/rust_receipts.sh` takes the SHA-256 of each file as it
    writes it and keeps it in the run's own directory. At the end each file is read once more, and that copy must
    have the digest: a file changed after it was written fails the run with status 3, as one cut short does. The
    self-test changes a published file without shortening it. The run also builds the two tools of both engines,
    records them by content beside the drivers, and compares them (`tools-compare.txt`); `status.txt` has twelve
    lines.
98. **Every file of a store is reached through Go's `filepath.Join`.** `Join` cleans the path it makes: a `..`
    takes the name before it away in the text and is never given to the system. After a symbolic link that is
    another directory than the one the system reaches: with `link` pointing at `other/sub`, `link/../store` is
    `store` to Go and `other/store` to the system. `journal::join` is `Join`, and it is used wherever Go uses it:
    for the journal, its lock and `.journal.tmp`, the segment directory and everything in it, the files of
    retention, of a backup's staging directory, of repair and upgrade, and of the workflow log. `journal::dir_of`
    is `filepath.Dir`, used where Go takes the directory of a cleaned path (retention, the witness, the parent of
    a backup). The directory that is synced is the one the files were made in: `journal::sync_path` is Go's
    `syncPath`, used when a journal is opened, by the copy of repair and upgrade, by segmented initialisation and
    the clearing of an abandoned one, and for the workflow log's identity. `tests/joined_paths.rs` opens a node of
    each format and a workflow log and repairs a journal through such a path and requires the other directory
    untouched; `tests/synced_directory.rs` and `sync_path_tests.rs` use a path whose spelling leads nowhere, so a
    sync of the spelled directory fails; the comparison of the tools has both layouts.
99. **An argument of a tool is bytes.** Go's strings hold whatever bytes the system gave. The tools keep each
    argument as an `OsString` through the flags and into the system calls, so a directory, a configuration file
    or a destination whose name is not UTF-8 is the one that was named, and what the tools themselves print of a
    path or of a flag is its bytes. One thing differs: an error that the engine words, and that names a path,
    holds the path as text, with U+FFFD for each byte that is not UTF-8, where Go prints the bytes:
    `stat none\xff/journal.v1: no such file or directory` in Go has `none` and U+FFFD in Rust. The directory
    acted on, the exit status and everything else are the same; the comparison of the tools has no case that
    prints such an error, and none was left out for any other reason.
100. **Go's `os.Remove` removes an empty directory too.** It unlinks the name, and if that fails removes it as a
    directory; of the two errors it keeps the second, unless the second only says the name is no directory.
    `journal::remove` does the same and is used wherever Go removes: the leftovers of a segment's creation, a
    retired segment's files, an abandoned initialization, a retention's staging file, and the stray successor a
    workflow log finds when it opens. With an empty directory under such a name both engines open the store; with
    one that holds something both refuse, in the same words.

## The workflow store

101. **The store has one owner thread.** Go's `Store` is served by one goroutine that reads commands from a channel
    of 16. Rust's is served by one thread that takes them from a queue of 16 under a mutex, with a condition
    variable for a command arriving, for room being made and for the owner stopping. The owner takes the first
    command and then only those already waiting, at most 32, stops taking when what they staged passes three
    megabytes or 992 transitions, appends the group as one write, and answers each command after it. A failed
    write is kept: every later command is answered with it and nothing more is applied. Commands still waiting
    when the owner stops are dropped, and their callers see the store closed, as Go's `select` on `stopped`
    gives. A command is a boxed closure over the state; what it returns besides an error travels through a cell
    the caller reads after the answer. Go's `appendGroup` hook, which its tests replace, is a boxed function the
    tests inside the crate replace. Each queue is a set ordered by due time and then run name, where Go keeps a
    heap with that order: only the least element is ever looked at. A run's value, a transition's data, its steps
    and its attributes keep whether they are nil, because Go writes `null` for nil and the bytes are compared. An
    event's data is bytes, since a failure need not be UTF-8. `poll` takes whole milliseconds where Go takes a
    `time.Duration` and uses its whole milliseconds. Two things Go does in an order that is not defined have one
    here: the attributes of a start are checked in the order given, so of an attribute name that is not a label
    and attributes that are too large together the first met is reported; and a `Store` dropped without `close`
    leaves its owner waiting, as Go's is left. The store syncs no directory of its own: every sync is the workflow
    log's, and those go through `journal::sync_path` where Go syncs a cleaned path.
102. **The store is compared with Go through the driver.** The eight `wf_` requests are performed as
    `cmd/dost-conform/workflow.go` performs them. All 64 conformance pairings of the workflow cases pass, each
    engine opening what the other wrote, the kill and rollover cases among them. Three differential traces of a
    new format, `workflow`, send 532 requests: every request of the store with what it keeps and what it refuses,
    then a start and a two-transition poll killed and failed at each point of a write, then the same while a write
    starts a second segment. Go and Rust give the same bytes for every reply, the error texts included, the same
    kill lines, and the same bytes in every file. The traces name the tokens the polls return: with the seam's
    inputs fixed they are the same in every engine and every run. The tests inside the crate are the Go
    package's that need no second process: adoption, the commit points as failures, fixed inputs, grouping,
    the payload budget, the fence after a failed write, signals, a last write that is damaged or cut short
    before and after the marker covers it (`TestWorkflowGroupCrashImages`), and 32 workers that poll together
    for one run (the scenario `competing-workers` of `TestActivityConformance`). The other five scenarios of
    that test lose a start, a lease, a finish or a failure and open the store again; they have no test of
    their own in the crate and are reached through the conformance cases and the traces, which kill the
    driver at each point of a write.
103. **`dostoevsky-workflow` depends on `dostoevsky-core` and `dostoevsky-format`, and `dostoevsky-cli` on
    `dostoevsky-workflow`.** The two manifests and `Cargo.lock` say so; no outside crate is added. The three
    errors of the workflow package are kinds of the engine's error, in the order of the driver's table.
104. **A sync, a truncation and a rename name the step and the path.** Go's `File.Sync`, `File.Truncate` and
    `os.Rename` give `sync store/segments: input/output error` and `rename A B: input/output error`. `sync_file`
    takes the path the file was opened by and says the same, and so do the truncations and the renames that
    publish a segment, an index, a rewritten journal, a backup, `RANGE` and the workflow metadata. A segment keeps
    the path it was opened by; one it created keeps its staging name, `seg-N.tmp`, because the handle Go keeps
    was opened by that name, and a later sync of it says so in both engines. The data sync of an append on Linux
    is `fdatasync` called directly in Go, whose error is the reason alone, and stays so here; where the system
    has no such call both fall back to the full sync and its named error. With each sync and rename that opening
    a workflow store makes failed in turn by the system (`EIO`, injected at the call), on a new store and on
    each of the 22 states a kill leaves, 106 failures in all, the two engines leave the same tree and give the
    same replies as bytes, once the scratch directory each ran in, which the error of its own sync names, is
    written the same for both.
105. **A close is checked where Go checks one.** Dropping a `File` discards the result of the close.
    `sync::close_file` closes the descriptor and reports `close PATH: reason`, and `sync::closing` gives it the
    place Go gives it: after `RANGE.tmp` is written and before `RANGE` is published, so that a store whose
    staging file does not close is refused and `RANGE.tmp` is left, as in Go; after the staged workflow metadata,
    a cut tail, a repair copy and a backup's journal; and after the sync of a directory. Where Go keeps the first
    error the close's is reported only if nothing failed before, and where Go joins them both are, one to a line.
    Not checked, where Go does check: the closes of the journal, of its lock and of the active segment's handle
    when a node closes (note 73), of a journal a retention replaced, and of the segment handle the workflow
    log's rollover closes. Those files are dropped, and an error of their close is lost. With one of those
    closes made to fail, Go reports the error in the reply to the close and Rust answers that the close went
    well; the files are the same. The gate's failure injection on Linux counts 79 such runs: 64 for the journal
    and its lock and 15 for a segment's handle at a node's close.
    The close of each segment that a backup, a migration or a verification has scanned is checked, as Go's
    `scanRetained` checks it: a backup whose segment does not close is refused with `close PATH: reason`. Before,
    Rust completed a segmented backup that Go refused. No kept test makes that close fail.
106. **A lease is at most what Go's duration holds.** `Poll` takes a `time.Duration`, a count of nanoseconds, so
    its milliseconds are at most `i64::MAX / 1_000_000` (`store::MAX_LEASE_MILLIS`). `Store::poll` takes
    milliseconds and refuses more as invalid before the command reaches the owner. The deadline is a checked sum
    made at the top of each pass of the poll, before that pass writes; with the clock a count of nanoseconds and
    the lease bounded it cannot overflow, and if it did the poll would be refused as invalid where Go's sum
    wraps. The sums with a step's backoff wrap as Go's do: a backoff is at most 2^45 when it is registered.
107. **Attributes are a map.** Go's `StartOnce` takes `map[string]string`. `Store::start_once` takes pairs, and
    of pairs that repeat a key the last is the key's value. The pairs are folded before they are checked against
    the label rule and the size limit, compared with an earlier start, or written, so a store answers the same
    request the same way before and after it is opened again.
108. **A panic in the owner ends the process, and no caller is answered.** A panic in Go's owner goroutine ends
    the process with status 2, and no caller receives anything. A command and the append of a group each run
    under `catch_unwind` inside the owner's loop, whose frame holds the answer sender of every caller it has
    taken; a panic there is reported in Rust's words and the process exits with 2 before the loop regains
    control, so no sender is dropped first. A panic of the loop's own unwinds it and drops the senders it holds,
    and then ends the process the same way; a caller whose sender went without an answer waits for an owner that
    stopped by a close, which this one did not, and is never answered. No destructor of another thread runs. The
    text on standard error is Rust's and not Go's.
    All three panics are tested in a second process, ten times each: a command's, an append's and the loop's
    own. For the last, a test build of the loop calls a function of the tests on each pass, after the append and
    with the senders of its group in hand, and holds a value declared before those senders whose drop during a
    panic waits a fifth of a second; a caller that returned on its dropped sender ends the process with its own
    status in that time. With `call` changed to return there, the test fails each time. A further test drops a
    waiting caller's command without a panic: the caller is not answered while the store is open, and is told
    `closed` once a close has stopped the owner. Outside a test build the loop is as it was.
109. **A receipts directory is claimed by a file, not by `mkdir`.** `scripts/rust_receipts.sh` refuses a path where
    anything is, makes the directory, and then creates `claimed` inside it under the shell's `set -C`, which opens
    with `O_CREAT|O_EXCL`: of any number of runs that reach that open, the system gives the file to one, and only
    that run writes receipts. Whether `mkdir` tells one caller or several that it made the directory no longer
    matters; with the earlier claim and a `mkdir` that reports success for a directory that is there, every round
    of eight callers had more than one winner. `claimed` stays in the directory and is committed with the
    receipts: a run that saw no directory before the winner made it can come to the file at any time after. The
    self-test runs 200 rounds of eight with the system's `mkdir` and 200 with such a stand-in, and
    `scripts/rust_receipts.sh --claim-probe` runs 3000 of each.
    The stand-in is a shell function named `mkdir` that calls the system's program by its path, read once with
    `type -P`. It first called `command mkdir -p`, and under the bash 3.2.57 of macOS every round with it had no
    winner: each of the eight callers is a group that runs in the background, and there that bash replaces the
    caller with the program `command` names, so the caller ended inside its `mkdir` and never came to the claim.
    The claim was not at fault; the system's `mkdir` gave one winner in every round. The self-test now shows the
    stand-in to be one before it uses it: the system's `mkdir` refuses a directory that is there, the stand-in
    reports success for it, and a caller in the background goes on after it.
110. **The receipts' own directory is not a change to the working tree.** The claim writes `claimed` before
    anything is read, so a run into a directory inside the checkout saw its own directory as one path that differs
    from the commit, said `NOT_RUN: a clean working tree`, and ended NOT COMPLETE with every part passed; the
    receipts of row 10 at `2c6e586e` carry that line. The reading at the start now leaves out that directory, as
    the reading at the end already did, and nothing else: any other path that differs counts, and the self-test
    checks both. A reading that fails ends the run with status 3. The directory is left out by its name as it
    is spelled (`:(exclude,literal)`): a `*` in the name does not leave out a path beside the directory that
    the name would match as a pattern, which the self-test checks with a directory named so and a file beside
    it.
111. **Directories are listed, made and removed as Go's `os` package does it** (`goos`). Two differences showed
    when the gate failed single system calls under both engines.
    A close of the segment directory that fails ended Rust's process with status 101: the standard library's
    `ReadDir` panics when it is dropped and `closedir` reports a failure. Go's `os.ReadDir` does nothing with what
    that close gave. `goos::read_dir` lists with the system's `opendir`, `readdir` and `closedir`, drops the
    close's result, and gives the names sorted, as Go does. The type and the name of an entry are read at their
    places in the system's `struct dirent`, which are written down for Linux on x86-64 and ARM64 and for
    macOS; a test compares the listing with the standard library's for names of every length. On any other
    system the standard library lists and removes, as before. The whole directory is read before anything is
    done with a name, as in Go; the standard library gave the names one at a time, so a leftover could be
    removed before a later read failed.
    Opening a store asked the system to make directories that were there: `create_dir_all` calls `mkdir` and
    reads the refusal. Go's `os.MkdirAll` looks first and calls nothing for a directory that is there, so with
    that `mkdir` failing Go opened and Rust did not. `goos::mkdir_all` is Go's: it looks, goes up to the first
    parent that is there, makes what is missing, and takes a `mkdir` that failed for a directory another made
    meanwhile as no failure. Its error is Go's, `mkdir PATH: reason`, and a file in the directory's place is
    `not a directory`, not `file exists`.
    `remove_dir_all` lists with the same `ReadDir`. `goos::remove_all` is Go's `RemoveAll`: the name is first
    removed as a file or an empty directory; failing that, the directory above it is opened, and everything
    after goes down from that descriptor. A name is unlinked relative to the open directory that holds it
    (`unlinkat`), and a directory is entered by opening it relative to its parent, as a directory and without
    following a link (`openat` with `O_DIRECTORY` and `O_NOFOLLOW`), and listed through that descriptor. A link
    put where a directory was while the removal runs is refused or unlinked, and what it leads to is not
    entered; a test puts one there at that moment. Nothing is done with what the close of a directory gives,
    as for a listing. The first failure is reported as Go names it, `unlinkat PATH: reason`. Go reads 1024
    names at a time and opens the directory again while more are left; here every name is read before the
    first is removed. The numbers of the flags are written down for Linux on x86-64 and ARM64 and for macOS,
    and a test opens a directory, a file and a link with them. The two trees that are removed are the store's
    own, an abandoned first initialisation and a backup's staging directory.
    `tests/directories.rs` reads the sources of every crate and fails if anything but `goos` and the tests calls
    the standard library's `read_dir`, `remove_dir_all`, `create_dir_all` or a recursive `DirBuilder`.

## Not yet known

- **One row of `journal-entries-go.txt` was set by hand to Go 1.27.0's stated answer:** the time written with an
  escape (note 42). The rest of the file is what Go 1.24.7 wrote, and Go 1.27.0 writes the same for every other row.
- **How calls are grouped under load.** Both engines write one caller's records in its order and give every
  record one offset, and the tests check that for Rust. How many calls share a write depends on timing in both, and
  is not compared: the differential sends one request at a time.
- **Kills between the groups of one write.** Every named point of a write is killed at through the driver, for a
  start, for a poll that stages two transitions, and at a rollover. The traces compare each reply after the store
  is opened again and the files at the end of the trace, not the files as each kill left them; the conformance
  cases have each engine open what the other left.
- **How commands group under load in the store.** A test holds the owner inside one write and checks that the four
  commands that wait become one group. How many share a write otherwise depends on timing in both engines.
- **Seeds split over several frames are not compared with Go byte for byte.** A Rust test writes three groups with a
  mebibyte of state each, which go into three seed frames, and reads them back. A trace with such states would be
  several megabytes; the differential's retention traces have small states and one seed for each partition.
- **go1.27.0 is not on the machine that wrote this.** Every vector file's first line names go1.27.0, and the rows
  under it are that release's: a run of `regenerate.sh` under go1.27.0 on `main` `fbf9e87b` gave each file byte
  for byte, `workflowlog-go.txt` but for its first line, which named the Go 1.24.7 that had written its newest
  65 directories and now names go1.27.0. The tests here ran against Go 1.24.7's binaries.
- **A binding error's path for a key that is a number, or holds a dot,** is not shown by any row of
  `json-errors-go.txt`. Rust writes the key as it is.
- **Errors of the system outside the steps of note 104.** A read or a write of the journal or of a segment that
  fails, and an open of a sealed segment, an index or a filter, carry Go's reason without the operation and the
  path that Go's `os` package puts before it. No conformance case, vector or differential trace reaches one, and
  none was made to fail by injection.
- **Failures of system calls are compared only while a workflow store opens.** The 106 failures of note 104 and
  the failed close of `RANGE.tmp` were injected with `strace` on Linux, x86-64, against Go 1.24.7's driver. The
  same calls during a publish, a retention, a backup, a repair or a migration, and any failure of a system call
  on macOS, were not injected.
- **The claim of a receipts directory with the uutils `mkdir`.** The probe and the self-test ran with GNU
  coreutils 9.4 under bash 5.2, and with the `/bin/mkdir` of macOS 27.2.1 under bash 3.2.57 on APFS, each with the
  stand-in as well. The council did not run them with the uutils `mkdir`; the gate's Linux ARM64 host has it.
- **A failed close of a directory is not made to fail in a kept test.** The test of `goos` reports the close as
  failed after closing, and the reading of the sources keeps the standard library's listing out. The failure
  itself, `EIO` on the close of `store/segments`, is the gate's, injected with `strace` on Linux.
- **The texts of errors when a tree cannot be removed.** `goos::remove_all` names the first failure as Go's
  `RemoveAll` does, `unlinkat`, `openfdat` or `readdirnames` with the path. Nothing compares them with Go's,
  and no test makes any but the first of the three.
- **`goos` on Linux on x86-64.** The flags for entering a directory differ between Linux's architectures. The
  tests of `goos` ran on Linux ARM64 and on macOS ARM64, not on x86-64. That a directory entered this way is
  closed across an exec (`O_CLOEXEC`) is not tested anywhere.
- **`goos` on any other system** lists and removes through the standard library, and was not compiled.
- **Stopping and continuing the tool outside Linux.** `tests/signal_cleanup.rs` uses Linux's numbers for the two
  signals on Linux and the BSD numbers, which are macOS's, everywhere else. It was run on Linux only.
- **A signal to `dost-storage` while it works** is tested for Rust's tool (note 92) and was run by hand for Go's;
  the comparison of the tools does not send one.
- **Five rows were added by hand from Go 1.27.0's stated answers,** because that release is not on the machine that
  added them: the last row of `goquote-go.txt` (U+1FAE9) and the last four of `driver-requests-go.txt` (base64 text
  longer than the bytes a field holds). Their writers produce the same rows, last. Every other row of those files
  was written by Go 1.27.0 itself. The next run of `rust/testdata/regenerate.sh` under 1.27.0 confirms the five or
  shows a difference.
- **The lint gate on releases newer than the pinned one.** `sha256.rs` and `crc32c.rs` avoid `chunks_exact`, which
  newer lints object to; that could not be confirmed with a newer release.
- **Wire bytes of a server.** The differential driver compares stores and driver replies. Comparing wire bytes needs
  the server (row 11).
- **Other platforms.** Up to `2c6e586e` everything the council ran was on one x86-64 Linux machine. What changed
  after it was run on macOS, ARM64, under go1.27.0, and each set of receipts names its own machine and its Go.
  The council has run nothing on Linux ARM64.
