# Vectors written by the Go engine

Each file here is the Go engine's own answer to a list of inputs, and a Rust test replays it line for line. None is
edited by hand. `regenerate.sh` writes them all again.

| File | Written by | Rows | Checks |
| --- | --- | ---: | --- |
| `gojson-strings.txt` | `gojson_vectors.go`, **Go 1.27.0** | 2,075 | `gojson::write_string`, with and without HTML escaping |
| `gojson-reader.txt` | `gojson_reader_vectors.go`, **Go 1.27.0** | 1,595 | `gojson::parse`: what Go refuses, accepts and decodes |
| `seam-go.txt` | `seam_vectors.go` | 64 | the fixed clock and random source against `internal/seam` |
| `wire-go.txt` | `wire_vectors.go` | 8,513 | every verdict and decoded field of package `wire` on damaged frames, the long one included |
| `wire-more-go.txt` | `wire_more_vectors.go` | 8,545 | package `wire` on 2,968 large inputs, fields at and beyond every limit up to a body one byte too long; and its three encoders on 5,577 calls, with what they refuse |
| `driver-requests-go.txt` | `driver_vectors_test.go.txt`, **Go 1.27.0** | 7,625 | how the Go conformance driver binds a request: bytes as numbers, folded names, `null`, a key given two and three times |
| `crc32c-go.txt` | `internal_vectors_test.go.txt` | 300 | CRC-32C, whole and continued |
| `frame3-go.txt` | the same | 4,018 | frames, records, commits and topic definitions: bytes written, verdicts, fields, error texts |
| `checkpoint3-go.txt` | the same | 535 | `readCheckpoint3` on whole, cut, damaged and reordered checkpoints |
| `gotime-go.txt` | the same | 5,318 | what `Time.UnmarshalJSON` accepts, and the instant it reads |
| `base64-go.txt` | the same | 2,162 | what `encoding/base64` accepts and decodes; 30 rows are named cases of loose final bits and line ends |
| `frametime-go.txt` | the same | 948 | a time to the frame's time field and back, at and around both ends of the range |
| `recordscan-go.txt` | the same, **Go 1.27.0** | 2,018 | the legacy journal's record scanner |
| `idtable-go.txt` | the same | 645 | the ID hash; the ID table's order of visits, with offsets up to the largest u64; the ID filter's bytes and answers, for filters of odd lengths and for tables around the filter's size cap |
| `segindex-go.txt` | the same | 801 | the segment index: 22 built record by record and asked up to the largest offset, 779 idx files read whole, cut or damaged |
| `index-misc-go.txt` | the same | 92 | the admission sketch, 32 of them one ID driven up to and past the counter's limit and across each halving; the location index |
| `logstate-go.txt` | the same | 19,276 | the log state and the replayer: 120 random walks over two states, with Go's answer to every step |
| `journal-entries-go.txt` | the same, go1.27.0 | 5,579 | a journal frame's payload: whether `json.Unmarshal` accepts it and what `json.Marshal` writes for what it bound; 14 rows are times at the edges of years 0000 and 9999 that Go keeps in their zone and Rust refuses to write |
| `journal-go.txt` | the same, go1.27.0 | 1,697 | the journal: frames encoded, 402 recoveries of files whole and damaged, `frameAt` and `laterFrames` |
| `retention-go.txt` | the same writer; go1.27.0 | 34 | legacy retention of journals another program might have written: record times in other zones and at both edges of the years, groups, floors 0 to 9, one and two partitions. Each row is a journal, its floors, and the journal after |
| `repair-go.txt` | the same writer; go1.27.0 | 1,844 | 461 journal files, whole and damaged in every part of a frame, of both signatures, with torn and zero-filled tails, payloads that are no entry, impossible lengths, and the markers of the other kinds of store. For each: the inspection report, the repair with and without discarding later frames, and the upgrade, with the journal after and the file left beside it |
| `json-errors-go.txt` | the same writer; go1.27.0 | 14,186 | Texts that are not JSON, or that do not bind: every byte in each place of the grammar, texts cut short at every length, literals and numbers and escapes that go wrong, nesting past the limit; then values of every kind in each field of a journal entry and of a `Config`. For each, the words of `json.Unmarshal`'s error, or `ok`. The words depend on the release, so only go1.27.0 may write the file. Rows whose error comes from a field's own decoder (a time, base64 text) are left out: note 93 | `tests/json_error_vectors.rs` |
| `workflowlog-go.txt` | the same writer; go1.27.0 | 1,908 | The workflow log. 24 witnesses with their bytes, and 644 byte strings read as a witness: every byte of four witnesses changed, witnesses cut short and lengthened, and fields no witness holds under a digest that is right. Then 1,240 directories with what is done to a log on each, what every step gave and the directory afterwards: stores written in order, with and without a roll; a witness that cannot be written, or is written and reported as failed; every point at which a write, a roll or an opening can fail, on each of its passes; a failure at the first and at the last sync of a directory above the store's; a replay that reads and one that refuses, on stores with a witness and without; a batch of 1024 items and one of 1025; stores whose witness, identity, `RANGE` or segments were changed while closed, a stray successor's names and `RANGE`'s staging name as directories among them; stores from before the witness, whole and damaged; and directories that hold no such store. The clock and the randomness are fixed. No row depends on how deep the temporary directory lies: a fault at an opening is counted from the opening's own work (note 95). The writer gives the same rows with the temporary directory two, three and six directories below its mount | `src/workflow_log_tests.rs` |
| `foreign-text-go.txt` | the same writer; go1.27.0 | 8 | Segmented stores whose keys and IDs are not valid UTF-8 (sequences cut short, bytes that begin no character, a surrogate, the replacement character itself), each with the legacy journal `Backup` exports from it. Only go1.27.0 may write the file | `tests/foreign_text.rs` |
| `seglayer-go.txt` | the same, go1.27.0 | 5,334 | the segment layer: names and headers, 220 scans of a segment file whole and damaged, 70 lives of a segment log step by step with the directory's files, the `RANGE` file, the abandoned first initialisation |
| `goquote-go.txt` | `quote_vectors.go`, **Go 1.27.0** | 665 | `strconv.Quote`, which is `%q` in Go's error texts |
| `sha256-lengths.txt` | Python's `hashlib` | 200 | SHA-256 at lengths around the block boundaries |

The `.go` programs carry `//go:build ignore`, so the Go module does not build them. The two `.go.txt` files call
unexported code (the engine's functions, the driver's request type). `regenerate.sh` gives each to the Go tool as an
overlay on its package, so nothing is written into the source tree; the script works in a temporary directory and
copies its results only when every expected file is there. `quote_table.go` writes a Rust source file,
`rust/crates/dostoevsky-format/src/goquote_table.rs`, and the script copies that too.

Each file's first line names the Go whose rows it holds. On the pinned toolchain `regenerate.sh` changes no data row
in any of them. Ten are written only by go1.27.0, because they depend on it, and `regenerate.sh` leaves them alone
under any other release:

- the two JSON files, which define a format, `recordscan-go.txt`, whose inputs are built with the JSON encoder, and
  `foreign-text-go.txt`, whose journals the encoder writes;
- `driver-requests-go.txt`, `journal-entries-go.txt` and `journal-go.txt`, which hold how the JSON decoder binds a
  value, and `json-errors-go.txt`, which holds the words of its errors;
- `goquote-go.txt` and `goquote_table.rs`, which follow the release's Unicode tables.

Five rows are the exception to "written by Go": the last row of `goquote-go.txt` and the last four of
`driver-requests-go.txt` were added by hand from Go 1.27.0's stated answers. Their writers produce the same rows, so
the next run under 1.27.0 confirms them or shows a difference.

The index rows (`idtable-go.txt`, `segindex-go.txt`, `index-misc-go.txt`) are drawn from their own seed, so a change to
the rows before them leaves these files as they were.

Each Rust test also counts the rows of each kind it replayed and fails below a floor, so a file that loses a kind of
row fails its test.
