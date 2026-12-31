# Dostoevsky Memory: local records for coding agents

Dostoevsky Memory stores versioned records in a local durable log and provides search, retrieval and context tools for coding agents. Use the CLI directly or connect an agent through its read-only MCP server.

Build the CLI and try a local store from the repository root:

```sh
cargo build --manifest-path rust/Cargo.toml --release --locked -p dostoevsky-cli --bin dostoevsky
printf 'build failed in parser\n' | rust/target/release/dostoevsky mem spill --store .dev/memory-demo --tool build --session demo --threshold 1
rust/target/release/dostoevsky mem search parser --store .dev/memory-demo
```

See the [agent quickstart](../../../docs/memory-agent-quickstart.md) for MCP setup and retrieval. Use a dedicated store for memory records.

## Store selection and exit-code reference

Pass `--store DIR` or set `DOSTOEVSKY_MEM_DIR` to the dedicated store directory used by all invocations. Without an explicit store, set ZEO_ROOT and supply --domain NAME or DOSTOEVSKY_MEM_DOMAIN. The flag takes precedence. The store is ZEO_ROOT/state/dostoevsky-memory/NAME. A missing or relative root or a missing domain exits 64. An empty domain environment variable is treated as unset. An invalid domain exits 2. Combining an explicit store path with a domain exits 2 before opening the store. Read commands targeting a domain (including `reconcile --dry-run`) require a reader via `--reader NAME` (takes precedence) or `ZEO_SEAT` (missing or empty exits 64; invalid reader component exits 2) and check exact domain membership in `ZEO_ROOT/config/dostoevsky-memory/readers/<reader>.list` and `ZEO_ROOT/config/dostoevsky-memory/grants/<reader>.list` (ignoring blank lines and `#` comments), refusing unlisted domains with exit 2 before opening or creating the store while writes and explicit `--store` reads require no reader list. The read allow-list prevents accidental cross-domain reads; it is not access control. Specifically, `--reader` overrides `ZEO_SEAT`, explicit `--store` / `DOSTOEVSKY_MEM_DIR` paths bypass the list, and any process able to write under `ZEO_ROOT/config/dostoevsky-memory/` can edit its own list. Put validates its arguments, reads the input file and verifies its size and digest before opening or creating the store. For a missing directory or one without the store’s journal file, ids, get, chain, current, keys, snapshot, lookup and findings exit 2, write `store not found: <path>` to stderr, leave stdout empty and create nothing. Get, chain, current and keys validate their arguments before opening the store, including when another process holds it. The CLI opens a single-partition segmented node for the duration of each command. A second process opening a held store exits 3. Storage failures, including a full journal, also exit 3. Exit 4 indicates a conflict, including an ID and order already stored with another repository path or a damaged store. The caller can retry the same immutable input.

```text
dostoevsky mem put ID SHA256 PATH --order N --repo-path RELATIVE_PATH [--store DIR]
dostoevsky mem ids [--prefix PREFIX] [--store DIR]
```

The final component of ID and the SHA256 argument must both equal the lowercase SHA-256 digest of the file bytes. The four components preceding the digest each contain one or more ASCII letters, digits, dots, underscores, or hyphens. A component equal to `.` or `..` is invalid. Source order N is an integer from 1 through 9,007,199,254,740,991 inclusive. Put stores the bytes with producer ID `ID/N` and returns success after the node acknowledges its durable publish. The stored value includes the normalized UTF-8 repository path, a NUL separator, and the original file bytes. Hash mismatches exit with status 2. Files may contain up to 1,000,000 bytes. The engine limits the entire value including its path to 1 MiB and producer IDs to 256 UTF-8 bytes including the order suffix.

Ids emits one JSON array sorted by ID and numeric order. The optional prefix matches a complete ID or a sequence of complete leading path components. A row contains `id`, `order`, and `sha256`. Reconciliation uses the complete array only on exit zero. Until the index is available, every listing scans the full topic and verifies the content digest of each matching record. Keep this scan out of the resume packet. For revisioned IDs, the library's current-version lookup groups by the path preceding the revision and hash. It returns all contenders at a tied highest source order.

The dedicated memory topic keeps every version indefinitely. The memory commands never run retention or advance a retention floor. Preserve the full log when operating this store so that replay of an acknowledged ID and order remains idempotent.

`dostoevsky mem get ID/ORDER` writes the exact file bytes to stdout. Add `--show-path` to print the repository path to stderr. Get reads the one record through the core's producer-ID index and does not scan the log. Get validates the returned record's ID, key and content digest. Core read errors propagate. An unfiltered `mem ids` scans the whole log and verifies every record's digest. A missing record exits 5 with empty stdout.

A key has three components with the same character rules as a put ID, for example `project/stream/PLAN-1` or `mail/agent/abc123`. `mem chain KEY` lists revisions by numeric order and then ID bytes. Each row includes the ID, order, SHA-256 and repository path. `mem current KEY` prints the highest-order row. When several records share that order it prints their rows in ID order and exits 6. Both commands exit 2 for malformed keys and 5 for unknown keys.

`mem keys --prefix project/stream` lists keys in byte order with their highest order and version count. The prefix matches whole components. Chain, current and keys each open the store and make one full pass to build their in-memory lists.

## Search and index

```text
dostoevsky mem search TERM... [--snapshot N:H] [--key-prefix P] [--limit K] [--rank exact|bm25] [--live-only] [--format json|text]
dostoevsky mem reindex
```

`mem search` searches the current version of each key at the requested snapshot (or the latest record when `--snapshot` is omitted). Content after the repository path and NUL separator—including front matter—is split on every ASCII byte outside `[A-Za-z0-9_]`, U+00A0, U+00A1 (`¡`), U+00AB and U+00BB (`«»`), U+00BF (`¿`), U+2000 through U+206F, and CJK and fullwidth punctuation. Terms in valid UTF-8 are folded for case (`ÉCOLE` matches `école`, `STRASSE` matches `Straße`), without Unicode normalization, so composed and decomposed accents differ; a term longer than 64 bytes before or after folding is left out. Chinese and Japanese text is not segmented into words: a run between separators is one term. The experimental segmented indexes still fold ASCII only. Terms are 1 to 64 bytes; longer runs in documents are skipped without truncation, and empty or over-long query terms exit 2. With `--rank exact` (the default), a document matches when it contains every query term (AND) and results are sorted by key bytes. With `--rank bm25`, documents containing any query term are scored with Okapi BM25 (`k1 = 1.2`, `b = 0.75`) using per-document term frequencies and lengths stored in the rebuildable index (`DMIDIC03` also indexes `~`-prefixed compound sub-tokens from `snake_case`/`camelCase` identifiers and deterministic English suffix-folded stems for BM25 recall at `0.75` weight while exact matches retain `1.0` weight and `--rank exact` remains unchanged), sorted by score descending (tie-broken by key and revision ID), and each JSON hit includes its `score`. Passing `--live-only` masks out records invalidated in `state.bin` (via `supersedes_offset` or a newer record sharing the same `state_key`) before BM25 statistics, scoring, and result collection so superseded records cannot appear in results. Note that BM25 is lexical; pure paraphrase queries sharing few or no lexical tokens remain a known limitation compared to embedding search. Results are filtered by `--key-prefix` at component boundaries. JSON output returns `{snapshot, terms, total, results, warnings}` with at most `--limit` results (default 100, range 1 through 10,000); `--format text` prints each key and replayable `dostoevsky mem get <revision_id>/<order>` command on its own line.

Persistent index files live under `<store>/.dostoevsky-memory/index/` with a `MANIFEST` listing `format 1`, `snapshot N:H`, and the SHA-256 of every other file in the directory. Indexes and per-segment Bloom sidecars (`<store>/.dostoevsky-memory/filters/seg-<16 hex>.keys.bloom` and `seg-<16 hex>.terms.v3.bloom`) are rebuildable hints derived from the authoritative log; deleting them never changes an answer. When the index is behind, `search`, `lookup`, `findings`, and `resume` catch it up incrementally; when missing, foreign, or damaged, they rebuild it. If `index/` cannot be written, `search` and `resume` fall back to a full scan with exit 0 and warnings `full-scan` and `index-not-written`. `mem reindex` drops and rebuilds the index and prints `{snapshot, documents, terms, bytes, ms}` (exit 3 if the store is held or unwritable). In-process library callers may also use `dostoevsky_memory::index::IndexReader` to verify `MANIFEST` and index files once per snapshot and reuse the verified catalog, dictionary, and postings handle across queries, re-verifying automatically whenever the log head advances, `MANIFEST` changes, or any index file is replaced or tampered on disk; the CLI keeps the one-shot path.

## Handles, canonical tags, and causal queries

```text
dostoevsky mem probe [TAG...] [--from-offset N] [--to-offset N]
dostoevsky mem intersect [TAG...] [--from-offset N] [--to-offset N] [--limit K]
dostoevsky mem walk-causal OFFSET [--depth D]
dostoevsky mem fetch-slice OFFSET... [--max-bytes N]
```

Documents may declare optional YAML front-matter fields `parent_offset: N`, `state_key: key`, `supersedes_offset: N` (or `supersedes: N`), `tags: [tag1, tag2]`, and `summary: text`. Canonical tags are 1 to 64 ASCII bytes in `[a-z0-9_.:/-]` (ASCII uppercase folded to lowercase) and are indexed in `<store>/.dostoevsky-memory/index/tags.bin` alongside the inverted index. `mem probe` and `mem intersect` index current versions only (matching `mem search`), whereas `mem walk-causal` and `mem fetch-slice` read exact offsets directly from the log, including superseded revisions. `mem probe` returns a count only (`{snapshot, tags, count, warnings}`) without reading payloads. `mem intersect` returns compact handle rows (`mem://<offset>/<revision_id>/<order>`, `offset`, `key`, `revision_id`, `order`, `path`, `sha256`, `parent_offset`, `state_key`, `supersedes_offset`, `tags`, `summary`) in offset order up to `--limit` (default 100, range 1 through 10,000). `mem walk-causal` follows `parent_offset` links backward by direct offset reads up to `--depth` (default 64) and reports chain integrity (`ok`, `depth-limit`, `parent-missing`, `parent-invalid-order`, or `cycle-detected`). `mem fetch-slice` fetches exact verified payloads for the requested offsets, returning `content` (UTF-8 text or `null` for non-UTF-8 payloads) and `content_base64` (exact lossless base64 bytes of the returned slice, optionally truncated to `--max-bytes`).

## Live state, `AS OF` views, and role manifests

```text
dostoevsky mem live-head [TAG...] [--state-prefix PREFIX] [--as-of OFFSET] [--limit K]
dostoevsky mem role-manifest ROLE [--task TASK] [--as-of OFFSET] [--max-pointers N] [--max-bytes N]
```

Stateful events carry an optional deterministic `state_key` (1 to 128 ASCII bytes in `[a-z0-9_.:/-]`) and an optional `supersedes_offset` (strictly less than the record's own offset; invalid forward or self references are ignored). A rebuildable state index (`<store>/.dostoevsky-memory/index/state.bin`, covered by `MANIFEST`) tracks every log record in offset order along with a `HEAD` invalidation bitmap and each superseded record's earliest superseding offset. History is never deleted. `mem live-head` evaluates `result AND NOT invalidated` at `HEAD` (default) or at a historical point-in-time `--as-of OFFSET`, optionally filtered by canonical tags and `--state-prefix`. `mem role-manifest ROLE` projects a bounded starting-context packet (default `--max-bytes 4096`, `--max-pointers 10`) from `LIVE_HEAD` (or `--as-of OFFSET`) containing non-superseded standing rules (`type:rule` or `state_key` prefixed `rule:`), the role's live frontier (optionally scoped to `--task`), a compact offset pointer table for on-demand `fetch-slice`, and the latest live 3-line `intent_hint` (`type:intent_hint` or `state_key` prefixed `intent:`). `--max-bytes` is a hard bound: to fit, `role-manifest` trims oldest frontier rows first, then oldest pointers, then the optional `intent_hint` (setting `truncated: true`). Standing rules are never dropped silently; if the standing rules and manifest envelope alone exceed `--max-bytes`, the command exits 2 with a message naming the standing-rule count and required byte size.

`mem snapshot` scans the initialized store in offset order and prints `N:H`. N counts stored events. H starts at 32 zero bytes and chains SHA-256 over the previous hash, the eight-byte big-endian offset, then the key, producer ID and stored value, each prefixed by its four-byte big-endian length. Redelivering the same revision preserves the token.

`mem reconcile --manifest FILE [--dry-run]` reads a JSON-lines manifest with fields `id`, `order`, `sha256`, `repo_path` and `file`. A relative `file` resolves against the working directory. A repeated ID and order exits 2 before opening the store, including during a dry run. It validates the manifest before opening the store, recognizes stored revisions by producer ID and repository path, checks missing revisions with the put validator, and reports the resulting snapshot, recorded and newly put revisions, lag, oversize files, refusals, unknown records and conflicts. Dry runs require an initialized store. Exit 4 indicates conflicts, 7 indicates refusals or unknown records, and oversized Git-only files are reported with exit 0 when there are no other findings.

The catalog view scans the requested snapshot prefix once and retains the projected fields of each key’s highest-order revisions. Tied revisions are sorted by ID. The caller receives the view only after the token verifies.

`mem lookup DOC_ID [--snapshot N:H]` and `mem findings [--snapshot N:H]` scan the requested event prefix once per call. Each retains only the highest-order candidates for each stream and verifies the snapshot before returning JSON. A snapshot pin ahead of the store exits 3. Lookup reports the scope supplied by `--domain`, or null when the flag is absent. Lookup returns exit 5 for a missing ID and exit 6 with all candidates for an ambiguous ID. Findings walks the current parent links and reports issues in finding, document ID and revision ID order.

## Resume an agent

```text
dostoevsky mem resume AGENT [--owner-field NAME] [--plan-genre VALUE] [--store DIR | --domain NAME] [--snapshot N:H] [--mail FILE] [--mail-deadline-ms MS] [--format json|text]
```

Use an agent name of up to 64 bytes following the component rules above. By default, resume selects records with `agent: AGENT` and reads plans with `genre: plan`. Use `--owner-field NAME` to select the ownership field for plans and handovers, and `--plan-genre VALUE` to select the plan genre. Both option values follow the component rules above. Owner fields must be distinct from `genre`, `rev`, `status`, `your_next`, `doc_id`, `parent`, `root` and `imported_from`. The genre `handover` is reserved for handovers. Resume reads an initialized store. By default it scans through the latest record and writes a JSON packet. To reproduce the stored portion of a packet, pass its snapshot token with `--snapshot` and use the same `--owner-field` and `--plan-genre` values. Use `--format text` for a readable packet with a replayable `mem get` command for each plan. These commands preserve explicit store selectors and any supplied `--owner-field` and `--plan-genre` flags. `mem get` accepts these two metadata options and ignores them during retrieval. When replaying these commands, keep any environment settings used to select the original store, including `ZEO_ROOT` for a domain.

The packet identifies the `agent` and verified `snapshot`. Its `handover` contains the revision ID, path, digest and content of the most recently stored eligible current handover for the agent. A stream tied at its highest order contributes no handover. Resume falls back to the next eligible stream, or returns null if none qualifies. The `plans` array lists current agent plans in parent-chain order, followed by unresolved entries in key order. Each row includes revision metadata, status and the next step. The `claims` array identifies ledger claims by `plan_key`. The resume contract describes one ledger block per current plan. The reader stops at the first backtick- or tilde-fenced `yaml` block whose first line is `ledger:`. It accepts a list of flat scalar maps and preserves YAML escape sequences literally. The reader skips a ledger kept only in YAML front matter and returns no claims or finding for it. Check `findings` for ambiguities, unresolved links and missing handovers. The `bytes` field counts the emitted bytes in the selected format. The `warnings` array includes `full-scan` and adds `over-size` above 65,536 bytes.

Mail is live even when the store snapshot is pinned. Supply a file containing a JSON object with a `rows` array. The `mail` object includes `live`, `status`, `deadline_ms` and `rows`. The read deadline defaults to 300 milliseconds.

| Mail status | Meaning |
| --- | --- |
| `not-requested` | No mail file was supplied. |
| `ok` | The file supplied the returned rows. |
| `gap` | The read deadline expired. |
| `unparsed` | The read failed, the input exceeded 8 MiB, or the expected JSON structure was missing. |

Only `ok` can return mail rows. Exit 0 means resume emitted a packet, including when it reports findings or a mail gap. Exit 2 indicates invalid input, including a malformed snapshot token or a hash mismatch. Exit 3 covers a missing or busy store, an unreached snapshot or an I/O failure. Exit 4 indicates a conflict or corrupt log. Exit 64 indicates missing store-selection configuration, such as a missing domain or an absent or relative `ZEO_ROOT` when using domain selection.

## Sync a mailbox

`mem mail-sync --agent AGENT --client PROGRAM [--from-start] [--client-timeout-ms MS] [--close-lost POST_ID_SHA256]...` copies one mailbox into the store, which it creates if needed. It runs `PROGRAM export [CURSOR] --limit N`. PROGRAM does all network access and reads the profile named by `OPENAGENTINBOX_PROFILE`; if that variable is unset or empty the exit is 64 and PROGRAM is not run. Give each mailbox its own domain. A record is stored as `mail/AGENT/HEX_POST_ID/rev/SHA256`. A new version is written only when the state of AGENT's own copy differs or the message is found at another position. Records whose own copy is pending, accepted or deferred are read again on each run. A run resumes from the highest stored position and first checks that the message there is still the stored one; if not, it reads from the beginning. The output is `{written, unchanged, refused}`, with `closed` added when `--close-lost` is given. Exit 0 means that this run read what it was asked to read and refused nothing (not that the store is complete: see below), 2 that a record was refused and the others stored, 3 a client failure, an unreadable page, a held store or a re-read that no longer matches. The store stays locked while PROGRAM runs, so each call is bounded: PROGRAM is stopped, with exit 3, when it takes longer than `--client-timeout-ms` (default 60000) or prints more than 32 MiB. Exit 0 says that this run refused nothing, not that the store is complete: a record refused for its post ID length or its size cannot be stored. Later runs resume from the highest stored position, so they report such a record again while no record after it has been stored, and may skip it once one has; `--from-start` reads the earlier records again. A page naming another mailbox's message is not stored.

After the mail server is restored from an older copy, runs read from the beginning for as long as a lost message holds the highest stored position, and a lost message that was still open is reported as `reread-mismatch` with exit 3 on every run. `--close-lost POST_ID_SHA256` (repeatable, with the hash in the report) ends that for one message: when its re-read does not match in the same run, a new version is stored whose own copy is `lost`, which is not read again; if the message comes back its state differs and a new version is stored. A message that was open in the store when the run began and that this run's own reads found resolved is still read once more; if the saved position no longer yields that message it is reported as `reread-mismatch` with exit 3 and cannot be closed, and, when that hash was given to `--close-lost`, it then also gives `close-lost-not-lost`. A client failure or an unreadable page ends the run with an error before any report. A hash that names a message that is not in that state, or that answered its re-read, is reported as `close-lost-not-lost` next to any other reason for that hash, with exit 2, or 3 when a re-read mismatch is outstanding. If closing one message fails, the run stops there with that failure and prints no report: the closes already stored stay stored, and the next run checks the remaining open messages again, because a message that did not answer may answer on a later run. Nothing is closed without the option.

## Agent MCP server, spill helper, and lossless projections

For coding-agent harnesses, `dostoevsky` ships three zero-dependency memory workflows on top of the same durable log and verified index:

- **Read-only stdio MCP server (`dostoevsky mem mcp`):** Exposes `mem_search` (single-query `terms` or 1–8 caller-supplied `queries` fused with Reciprocal Rank Fusion, `k=60`), `mem_probe` (count, `total_tokens`, offset span, and top tag/key histograms), `mem_fetch_slice` (exact UTF-8 + `content_base64` slices with lossless `format: "json" | "table" | "alias"`), `mem_walk_causal`, `mem_live_head`, and `mem_role_manifest`.
- **Oversized tool-output spill helper (`dostoevsky mem spill`):** Spills stdin or bounded `--input FILE` (up to `1,000,000` bytes) when output exceeds `--threshold` (default `8192` bytes) after running a deterministic secret scanner (`--on-secret refuse` by default; `--on-secret redact` replaces matched spans and fails closed on incomplete or mismatched PEM private-key blocks). A reference POSIX `PostToolUse` wrapper is in `scripts/hooks/dostoevsky-post-tool-use.sh`.
- **Lossless read-time projections (`mem fetch-slice --format json|table|alias`):** `table` emits columnar rows without repeating field keys per item; `alias` emits a deterministic repeated-string dictionary with `$`-prefix escaping (`$$...`) for injective round-trips.

See [docs/memory-agent-quickstart.md](../../../docs/memory-agent-quickstart.md) for setup and [docs/skills/dostoevsky-memory/SKILL.md](../../../docs/skills/dostoevsky-memory/SKILL.md) for an agent harness skill.

## Benchmark measurements

### Realistic public-corpus retrieval quality (BEIR SciFact and SciDocs)

Measured at commit `dbc9ccef5857f0c3cb80a60b0791838dbb79993d` (`DMIDIC02` BM25 with `k1=1.2`, `b=0.75`, `derived_weight=0.75`, `live_only=true`) against `chromadb 1.5.9` (`all-MiniLM-L6-v2` ONNX CPU embedder) and exact brute-force cosine over the same MiniLM embeddings on two unmodified `CC-BY-4.0` BEIR corpora with frozen test queries and qrels. Wall-clock build and query latencies are omitted here because the run shared the host with other jobs; quality metrics and on-disk footprints are deterministic and stand.

**BEIR SciFact** (`allenai/scifact`, `CC-BY-4.0`, 5,183 documents, 300 test queries):

| Engine | NDCG@10 | R@10 | MRR@10 | On-disk footprint |
| --- | ---: | ---: | ---: | ---: |
| `dostoevsky` BM25 (`DMIDIC02`) | **0.6810** | **0.8109** | **0.6460** | **19.63 MiB** |
| `chroma` 1.5.9 default HNSW L2 (`all-MiniLM-L6-v2`) | 0.6417 | 0.7800 | 0.6014 | 71.60 MiB |
| `chroma` 1.5.9 tuned HNSW cosine (`M=32, ef=200`) | 0.6451 | 0.7833 | 0.6047 | 72.21 MiB |
| Exact brute-force cosine (`all-MiniLM-L6-v2`) | 0.6451 | 0.7833 | 0.6047 | 7.59 MiB (raw embeddings) |

**BEIR SciDocs** (`allenai/scidocs`, `CC-BY-4.0`, 25,657 documents, 1,000 test queries):

| Engine | NDCG@10 | R@10 | MRR@10 | On-disk footprint |
| --- | ---: | ---: | ---: | ---: |
| `dostoevsky` BM25 (`DMIDIC02`) | 0.1551 | 0.1635 | 0.2680 | **81.23 MiB** |
| `chroma` 1.5.9 default HNSW L2 (`all-MiniLM-L6-v2`) | **0.2164** | **0.2309** | **0.3595** | 286.92 MiB |
| `chroma` 1.5.9 tuned HNSW cosine (`M=32, ef=200`) | 0.2164 | 0.2309 | 0.3594 | 289.97 MiB |
| Exact brute-force cosine (`all-MiniLM-L6-v2`) | 0.2164 | 0.2309 | 0.3594 | 37.58 MiB (raw embeddings) |

On technical fact-verification queries with domain terminology (`SciFact`), Dostoevsky's zero-dependency BM25 + compound/suffix folding outperforms `all-MiniLM-L6-v2` (both Chroma HNSW and exact brute-force cosine) by `+0.0359` NDCG@10 (`0.6810` vs. `0.6451`), with ~3.6× smaller on-disk footprint than Chroma 1.5.9 HNSW (`19.63 MiB` vs. `71.60–72.21 MiB`; exact brute-force raw embeddings alone occupy `7.59 MiB`). On broad citation-recommendation queries with heavy vocabulary mismatch (`SciDocs`), dense MiniLM embeddings lead by `+0.0613` NDCG@10 (`0.2164` vs. `0.1551`), with Chroma 1.5.9 HNSW occupying ~3.5× more disk (`286.92–289.97 MiB` vs. `81.23 MiB`; raw embeddings alone occupy `37.58 MiB`). Caller-supplied multi-query RRF (`mem_search` with `queries: [...]`) is available as a zero-dependency option for issuing multiple query phrasings (its effect on SciDocs was not measured in this receipt).

### Synthetic operational baseline (10k and 100k documents)

> **Corpus caveat:** The tables below were measured on a synthetic operational corpus consisting of 40 unique needle documents inserted before 9,960 (or 99,960) near-identical synthetic template filler records (seed `20261211`, 20% superseded documents) with 35 frozen queries across four categories: Category A exact identifiers (10), Category B operational multi-term (10), Category C paraphrase/synonym (10), and Category D stale-truth supersession (5). That filler distribution is unrealistic: it flatters lexical search and exhibits severe default HNSW recall loss in Chroma on this corpus. Treat these figures as a diagnostic and regression baseline, not a real-world retrieval claim.

Measured offline on macOS arm64 at commit `b11589a4fc7cc2296e100d8def1280cfd972c5b9` (with the Chroma A/A check run on the exact same 10,000-document seed `20261211` corpus).

Dostoevsky queries ran in-process via `dostoevsky_memory::index::IndexReader` (verified once per snapshot; deterministic index rebuild confirmed at both 10k and 100k). `ripgrep 15.2.0` scanned plain files per query.

For dense retrieval (`chromadb 1.5.9`, `onnxruntime 1.31.1`, `all-MiniLM-L6-v2` ONNX CPU embedder, `466.93 MiB` virtual environment vs. `1.69 MiB` release `dostoevsky` CLI binary), an A/A check over the exact same 10,000 embeddings separated embedding quality from HNSW graph recall:

- **Exact brute-force cosine over all 10,000 MiniLM embeddings (no HNSW approximation):** `0.8857` overall R@10 (`0.7810` MRR@10; Cat A `1.00`, Cat B `0.90`, Cat C `0.70`, Cat D `1.00` with `0.10` stale leak; 12/12 hand-checked sample queries in top 10). On the 40 needles alone, Chroma default L2 returned 12/12 sample queries in top 10 (`0.9714` R@10, Cat C `0.90`).
- **Chroma 1.5.9 default HNSW L2 over those same 10,000 embeddings:** `0.1143` overall R@10 (`0.1143` MRR@10; Cat A `0.10`, Cat B `0.10`, Cat C `0.10`, Cat D `0.20` with `0.02` stale leak; 0/12 hand-checked sample queries in top 10). Even with frontmatter stripped, cosine space, `hnsw:search_ef=200`, and a `where={"is_stale": false}` filter, Chroma HNSW reached only `0.3143` R@10 (`A 0.20`, `B 0.60`, `C 0.20`, `D 0.20`, `stale_leak 0.00`). This isolates the recall drop to Chroma's HNSW approximate search rather than MiniLM embeddings or ID mapping; the likely mechanism (not separately isolated by an insertion-order ablation) is HNSW graph navigation getting trapped in the dense cluster of 9,960 near-identical template fillers inserted after the 40 outlier needles.

Chroma was **not** run at 100,000 documents: combined insertion, CPU ONNX embedding, and indexing of 10,000 documents took `53.36 s` in the isolated A/A run (`60.53 s`, `30.51 MiB` on disk, and `957.88 MiB` peak RSS in the single-collection 10k run; `1188.69 MiB` peak RSS in the multi-collection A/A process). Linearly extrapolating to 100,000 documents projects roughly 9–10 minutes of combined build wall time and ~305 MiB on disk (100k RSS was not measured) on a synthetic filler corpus where default HNSW recall already dropped to `0.1143` at 10,000 documents.

In the tables below, Dostoevsky separates log ingest (`Ingest (s)`) from inverted-index construction (`Index build (s)`), whereas Chroma performs document insertion, MiniLM embedding, and indexing in a single step (reported under `Index build (s)`). Peak RSS at both 10,000 and 100,000 documents measures the full benchmark harness process: for Dostoevsky this includes in-process ingest and index construction, and for Chroma it is the full Python and ONNX Runtime process.

### 10,000 documents (20% superseded, 14,125 indexed terms; synthetic filler corpus)

| Engine | Ingest (s) | Index build (s) | Index disk | Peak RSS | Warm p50 (ms) | Warm p95 (ms) | Warm p99 (ms) | R@10 | MRR@10 | Cat A R@10 | Cat B R@10 | Cat C R@10 | Cat D R@10 | Cat D stale leak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `dostoevsky` `IndexReader` (`bm25`) | 42.9878 | 0.1429 | 8.41 MiB | 77.03 MiB | 0.1115 | 0.1610 | 0.1721 | 0.7429 | 0.7286 | 1.00 | 1.00 | 0.10 | 1.00 | 0.00 |
| `dostoevsky` `IndexReader` (`exact`) | 42.9878 | 0.1429 | 8.41 MiB | 77.03 MiB | 0.1025 | 0.1204 | 0.1237 | 0.4857 | 0.4857 | 1.00 | 0.20 | 0.00 | 1.00 | 0.00 |
| `all-MiniLM-L6-v2` exact brute-force cosine (A/A check, no HNSW) | — (combined) | 53.3558 | — | — | — | — | — | 0.8857 | 0.7810 | 1.00 | 0.90 | 0.70 | 1.00 | 0.10 |
| `chroma` 1.5.9 default HNSW L2 (A/A check, HNSW recall loss) | — (combined) | 53.3558 | — | — | — | — | — | 0.1143 | 0.1143 | 0.10 | 0.10 | 0.10 | 0.20 | 0.02 |
| `ripgrep 15.2.0` | — | — | — | — | 110.6695 | 113.6475 | 113.9765 | 0.7143 | 0.4838 | 1.00 | 1.00 | 0.10 | 0.80 | 0.2267 |

*(In the separate single-collection 10k latency run, Chroma 1.5.9 used `30.51 MiB` on disk, `957.88 MiB` peak RSS, `60.5304 s` combined ingest+embed+index, and `10.9787 / 18.2169 / 22.7317 ms` warm p50/p95/p99; in the multi-collection A/A diagnostic process, peak RSS was `1188.69 MiB`.)*

### 100,000 documents (20% superseded, 80,437 indexed terms; Chroma not run at 100k)

| Engine | Ingest (s) | Index build (s) | Index disk | Peak RSS | Warm p50 (ms) | Warm p95 (ms) | Warm p99 (ms) | R@10 | MRR@10 | Cat A R@10 | Cat B R@10 | Cat C R@10 | Cat D R@10 | Cat D stale leak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `dostoevsky` `IndexReader` (`bm25`) | 484.1783 | 2.549 | 84.07 MiB | 933.75 MiB | 0.1458 | 0.7224 | 0.8362 | 0.7429 | 0.7286 | 1.00 | 1.00 | 0.10 | 1.00 | 0.00 |
| `dostoevsky` `IndexReader` (`exact`) | 484.1783 | 2.549 | 84.07 MiB | 933.75 MiB | 0.1129 | 0.1354 | 0.1468 | 0.4857 | 0.4857 | 1.00 | 0.20 | 0.00 | 1.00 | 0.00 |
| `ripgrep 15.2.0` | — | — | — | — | 993.0945 | 1004.4042 | 1004.7119 | 0.7143 | 0.4838 | 1.00 | 1.00 | 0.10 | 0.80 | 0.2267 |

### Experimental ordered runs

With `ordered-runs`, future consolidations produce one sorted catalogue per run. Existing runs remain readable. An unmasked, fully sealed single-term lookup uses a heap when all runs have one sorted group. The remap can spill to temporary disk. Plan for final drain time and scratch space. The default merge still concatenates groups. Independent L0 and deeper compaction slots share a single manifest publisher.

### Experimental native current projection

Enable `native-live` and call `SegmentWriter::current_index()`. Small sets use memory. Large masked, sealed stores share retained catalogues and persist live postings by source run. An explicit flush or first query can pay for rebuilding affected shards. Small extensions can reuse unaffected shards. A new layout or wide change can still require a full visibility sweep. With an active suffix the exact historical path remains available. `disk-live` selects the SQLite baseline if both features are enabled.

The native files are derived. If a projection is damaged, stop the writer and move the native manifest `native-current.v2` and its `current-<16 hex digits>.live` shards out of `.dostoevsky-memory/segments-v1` before reopening. The prior `native-current.v1` is ignored and can be retained for rollback. Preserve the journal and lexical run files.
