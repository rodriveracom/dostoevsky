//! Persistent inverted full-text index and per-segment Bloom filters.
//!
//! Both are rebuildable hints derived from the authoritative event log.
//! Deleting them never changes any answer.
mod live_page;
pub mod segments;
pub use live_page::{LivePage, LiveReader};

use crate::handles::{extract_meta, format_handle, parse_query_tags, HandleRow};
use crate::state::{decode_state, encode_state, StateEntry, StateIndex};
use crate::{
    catalog_view_at_offset, checked_content, corrupt, invalid, matches_prefix, producer_parts, stored_content,
    visit_snapshot, CatalogView, Snapshot, SnapshotPin, Version, TOPIC,
};
use dostoevsky_core::errors::{Error, Kind, Result};
use dostoevsky_core::goos;
use dostoevsky_core::node::{Context, Node, Partition};
use dostoevsky_format::frame3::{parse_record3, read_frame3, F3_RECORD};
use dostoevsky_format::idfilter::{filter_positions, mix_filter_hash, FILTER_PROBES, MAX_FILTER_BYTES};
use dostoevsky_format::sha256;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

const INDEX_REL: &str = ".dostoevsky-memory/index";
const FILTERS_REL: &str = ".dostoevsky-memory/filters";
const MANIFEST_FILE: &str = "MANIFEST";
const CATALOG_FILE: &str = "catalog.bin";
const DICT_FILE: &str = "dict.bin";
const POSTINGS_FILE: &str = "postings.bin";
const STATE_FILE: &str = "state.bin";
const TAGS_FILE: &str = "tags.bin";

const CATALOG_MAGIC: &[u8; 8] = b"DMICAT06";
const DICT_MAGIC: &[u8; 8] = b"DMIDIC03";
const POSTINGS_MAGIC: &[u8; 8] = b"DMIPST02";
const TAGS_MAGIC: &[u8; 8] = b"DMITAG01";

const DERIVED_PREFIX: u8 = b'~';
const MAX_TERM_BYTES: usize = 64;
const SEG_HEADER_SIZE: usize = 16;
const BM25_K1: f64 = 1.2;
const BM25_B: f64 = 0.75;
const BM25_DERIVED_WEIGHT: f64 = 0.75;
/// Reciprocal Rank Fusion constant (`score = sum_i 1 / (RRF_K + rank_i)` with 1-based rank).
pub const RRF_K: f64 = 60.0;
/// Fixed per-phrasing candidate depth for multi-query RRF so ranking and candidate-pool
/// `total` remain invariant across display `limit` values up to 200.
pub const RRF_CANDIDATE_DEPTH: usize = 200;
/// Maximum number of caller-supplied query phrasings accepted by multi-query RRF search.
pub const MAX_MULTI_QUERIES: usize = 8;
/// Maximum UTF-8 byte length of each individual phrasing in multi-query RRF search.
pub const MAX_QUERY_PHRASING_BYTES: usize = 1024;

/// Ranking mode for `mem search`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RankMode {
    /// Exact conjunctive (AND) match sorted by key bytes (default).
    #[default]
    Exact,
    /// Okapi BM25 (`k1 = 1.2`, `b = 0.75`) over matching query terms, sorted by score descending.
    Bm25,
}

/// Options controlling `mem search` ranking and live-state filtering.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SearchOptions {
    pub rank: RankMode,
    /// When `true`, mask out records invalidated in `state.bin` (via `supersedes_offset`
    /// or a newer record sharing the same `state_key`) before scoring and ranking.
    pub live_only: bool,
}

/// One matching document returned by `mem search`.
#[derive(Clone, Debug, PartialEq)]
pub struct SearchHit {
    /// Stable partition offset for checked materialization, never a dense posting ID.
    pub offset: i64,
    pub key: String,
    pub revision_id: String,
    pub order: u64,
    pub path: String,
    pub sha256: String,
    pub score: Option<f64>,
}

/// Complete answer from `mem search`.
#[derive(Clone, Debug, PartialEq)]
pub struct SearchResult {
    pub snapshot: String,
    pub terms: Vec<String>,
    pub total: usize,
    pub results: Vec<SearchHit>,
    pub warnings: Vec<&'static str>,
}

impl SearchResult {
    /// Fetch in rank order from the same memory store that produced this result.
    /// The snapshot count bounds visibility. Expired history or a mismatched
    /// identity fails the batch instead of doing a lookup against a later head.
    pub fn fetch_checked(&self, node: &Node, ctx: &Context) -> Result<Vec<Vec<u8>>> {
        fetch_hits(&self.snapshot, &self.results, node, ctx)
    }
}

fn fetch_hits(snapshot: &str, hits: &[SearchHit], node: &Node, ctx: &Context) -> Result<Vec<Vec<u8>>> {
    fetch_recent(snapshot, hits, node, ctx, &[])
}

fn fetch_recent(
    snapshot: &str,
    hits: &[SearchHit],
    node: &Node,
    ctx: &Context,
    windows: &[std::sync::Arc<dostoevsky_core::segmented_node::CheckedWindow>],
) -> Result<Vec<Vec<u8>>> {
    use dostoevsky_core::segmented_node::DocumentLocator;
    let cut = SnapshotPin::parse(snapshot)?;
    let upper = i64::try_from(cut.count).map_err(|_| invalid("snapshot count out of range"))?;
    let ids: Vec<_> = hits.iter().map(|h| format!("{}/{}", h.revision_id, h.order)).collect();
    let items: Vec<_> = hits
        .iter()
        .zip(&ids)
        .map(|(h, id)| DocumentLocator {
            offset: h.offset,
            expected_id: id,
        })
        .collect();
    let mut pinned = None;
    for window in windows {
        pinned = window.read_checked(ctx, upper, &items)?;
        if pinned.is_some() {
            break;
        }
    }
    let rows = match pinned {
        Some(rows) => rows,
        None => node.read_at_checked(ctx, &Partition::new(TOPIC, 0), upper, &items)?,
    };
    let mut output = Vec::with_capacity(rows.len());
    for (record, hit) in rows.into_iter().zip(hits) {
        ctx.err()?;
        let (_, key, hash, order) = producer_parts(&record.id).ok_or_else(|| corrupt(&record))?;
        let (path, bytes) = checked_content(&record, hash)?;
        if key != record.key || key != hit.key || hash != hit.sha256 || order != hit.order || path != hit.path {
            return Err(corrupt(&record));
        }
        output.push(bytes.to_vec());
    }
    ctx.err()?;
    Ok(output)
}

/// Summary printed by `mem reindex`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReindexStats {
    pub snapshot: String,
    pub documents: usize,
    pub terms: usize,
    pub bytes: u64,
    pub ms: u64,
}

/// Count and histogram answer from `mem probe` (zero payload reads).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProbeResult {
    pub snapshot: String,
    pub tags: Vec<String>,
    pub count: usize,
    pub total_tokens: u64,
    pub min_offset: Option<i64>,
    pub max_offset: Option<i64>,
    pub top_tags: Vec<(String, usize)>,
    pub top_keys: Vec<(String, usize)>,
    pub warnings: Vec<&'static str>,
}

/// Handle-table answer from `mem intersect`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IntersectResult {
    pub snapshot: String,
    pub tags: Vec<String>,
    pub total: usize,
    pub results: Vec<HandleRow>,
    pub warnings: Vec<&'static str>,
}

/// Returns the separator byte length at `bytes[i]`, or `0` if `bytes[i]` is a term byte.
///
/// Separators are every ASCII byte other than `[A-Za-z0-9_]`, U+00A0 (`C2 A0`),
/// and U+2000..=U+206F (`E2 80 80..=BF`, `E2 81 80..=AF`).
fn separator_len(bytes: &[u8], i: usize) -> usize {
    let b = bytes[i];
    if b < 0x80 {
        if b.is_ascii_alphanumeric() || b == b'_' {
            0
        } else {
            1
        }
    } else if b == 0xC2 && i + 1 < bytes.len() && bytes[i + 1] == 0xA0 {
        2
    } else if b == 0xE2
        && i + 2 < bytes.len()
        && ((bytes[i + 1] == 0x80 && (0x80..=0xBF).contains(&bytes[i + 2]))
            || (bytes[i + 1] == 0x81 && (0x80..=0xAF).contains(&bytes[i + 2])))
    {
        3
    } else {
        0
    }
}

/// [`separator_len`] for `mem search` text: also `¡ « » ¿` and CJK and fullwidth punctuation.
fn text_separator_len(bytes: &[u8], i: usize) -> usize {
    let len = match bytes[i] {
        0xC2 => 2,
        0xE3 | 0xEF => 3,
        _ => return separator_len(bytes, i),
    };
    let Some(Ok(one)) = bytes.get(i..i + len).map(std::str::from_utf8) else {
        return 0;
    };
    match one.chars().next() {
        Some(
            '\u{a0}' | '\u{a1}' | '\u{ab}' | '\u{bb}' | '\u{bf}' // Latin punctuation
            // CJK punctuation, leaving the iteration marks and numerals at U+3005..=U+3007 and U+3021..=U+302F.
            | '\u{3000}'..='\u{3004}' | '\u{3008}'..='\u{3020}' | '\u{3030}' | '\u{303d}'..='\u{303f}' | '\u{30fb}'
            // Fullwidth and halfwidth punctuation.
            | '\u{ff01}'..='\u{ff0f}' | '\u{ff1a}'..='\u{ff20}' | '\u{ff3b}'..='\u{ff40}' | '\u{ff5b}'..='\u{ff65}',
        ) => len,
        _ => 0,
    }
}

/// The form a `mem search` term is indexed and queried under. Valid UTF-8 is lowercased,
/// uppercased and lowercased again, so `Straße`, `STRASSE` and `STRAẞE` agree. There is no
/// Unicode normalization: composed and decomposed accents stay different terms.
fn fold_term(raw: &[u8]) -> Vec<u8> {
    match std::str::from_utf8(raw) {
        Ok(text) if !text.is_ascii() => text
            .chars()
            .flat_map(char::to_lowercase)
            .flat_map(char::to_uppercase)
            .flat_map(char::to_lowercase)
            .collect::<String>()
            .into_bytes(),
        _ => raw.to_ascii_lowercase(),
    }
}

/// The terms of `mem search` text: each as written and folded. Folding can lengthen a term,
/// so the 64-byte limit holds for both forms; a longer one is skipped.
fn text_terms(bytes: &[u8], mut emit: impl FnMut(&[u8], Vec<u8>)) {
    split_terms(bytes, text_separator_len, |raw| {
        let folded = fold_term(raw);
        if folded.len() <= MAX_TERM_BYTES {
            emit(raw, folded);
        }
    });
}

/// Split document bytes into the folded terms of `mem search`.
/// Terms longer than 64 bytes are skipped without truncation.
pub fn tokenize(bytes: &[u8], mut emit: impl FnMut(&[u8])) {
    text_terms(bytes, |_, term| emit(&term));
}

/// The terms of the segmented indexes, as written; they fold ASCII case only.
fn tokenize_raw(bytes: &[u8], emit: impl FnMut(&[u8])) {
    split_terms(bytes, separator_len, emit);
}

/// The ASCII-folding form of [`tokenize`], for the disk-backed segmented index.
#[cfg(feature = "disk-live")]
fn tokenize_ascii(bytes: &[u8], mut emit: impl FnMut(&[u8])) {
    tokenize_raw(bytes, |raw| emit(&raw.to_ascii_lowercase()));
}

fn split_terms(bytes: &[u8], separator: fn(&[u8], usize) -> usize, mut emit: impl FnMut(&[u8])) {
    let mut i = 0;
    let mut buf = Vec::with_capacity(MAX_TERM_BYTES);
    let mut overflow = false;
    while i < bytes.len() {
        let sep = separator(bytes, i);
        if sep > 0 {
            if !overflow && !buf.is_empty() {
                emit(&buf);
            }
            buf.clear();
            overflow = false;
            i += sep;
        } else {
            if !overflow {
                if buf.len() < MAX_TERM_BYTES {
                    buf.push(bytes[i]);
                } else {
                    overflow = true;
                }
            }
            i += 1;
        }
    }
    if !overflow && !buf.is_empty() {
        emit(&buf);
    }
}

fn split_compound_parts(raw: &[u8]) -> Vec<Vec<u8>> {
    let mut parts = Vec::new();
    let mut cur = Vec::new();
    for (i, &b) in raw.iter().enumerate() {
        if b == b'_' {
            if !cur.is_empty() {
                parts.push(std::mem::take(&mut cur));
            }
            continue;
        }
        if !cur.is_empty() && b.is_ascii_uppercase() {
            let prev = raw[i - 1];
            let next_is_lower = raw.get(i + 1).is_some_and(u8::is_ascii_lowercase);
            let camel_boundary = prev.is_ascii_lowercase() || prev.is_ascii_digit();
            let acronym_boundary = prev.is_ascii_uppercase() && next_is_lower;
            if camel_boundary || acronym_boundary {
                parts.push(std::mem::take(&mut cur));
            }
        }
        cur.push(b.to_ascii_lowercase());
    }
    if !cur.is_empty() {
        parts.push(cur);
    }
    parts
        .iter()
        .map(|part| fold_term(part))
        .filter(|part| part.len() <= MAX_TERM_BYTES)
        .collect()
}

fn fold_english_suffix(word: &[u8]) -> Option<Vec<u8>> {
    if word.len() < 4 || !word.iter().all(u8::is_ascii_lowercase) {
        return None;
    }
    let mut s = word.to_vec();

    // Step 1: plurals and third-person singular.
    if (s.len() > 5 && s.ends_with(b"sses"))
        || (s.len() > 4
            && (s.ends_with(b"ies")
                || s.ends_with(b"ches")
                || s.ends_with(b"shes")
                || s.ends_with(b"xes")
                || s.ends_with(b"zes")))
    {
        s.truncate(s.len() - 2);
    } else if s.len() >= 4 && s.ends_with(b"s") && !s.ends_with(b"ss") && !s.ends_with(b"us") && !s.ends_with(b"is") {
        s.pop();
    }

    // Step 2: common English inflectional and derivational suffixes.
    if (s.len() >= 10 && (s.ends_with(b"ational") || s.ends_with(b"ization")))
        || (s.len() >= 9 && (s.ends_with(b"ation") || s.ends_with(b"ition")))
    {
        s.truncate(s.len() - 5);
    } else if s.len() >= 8
        && (s.ends_with(b"ment") || s.ends_with(b"ness") || s.ends_with(b"able") || s.ends_with(b"ible"))
    {
        s.truncate(s.len() - 4);
    } else if (s.len() >= 6 && s.ends_with(b"ing"))
        || (s.len() >= 7 && s.ends_with(b"ion") && matches!(s[s.len() - 4], b's' | b't'))
    {
        s.truncate(s.len() - 3);
    } else if (s.len() >= 6 && (s.ends_with(b"ied") || s.ends_with(b"er") || s.ends_with(b"ly")))
        || (s.len() >= 5 && s.ends_with(b"ed"))
    {
        s.truncate(s.len() - 2);
    }

    // Step 3: canonicalize trailing y/e and double consonants so base and inflected forms converge.
    if s.len() >= 4 && s.ends_with(b"y") {
        let last = s.len() - 1;
        s[last] = b'i';
    } else if s.len() >= 4 && s.ends_with(b"e") && !s.ends_with(b"ee") {
        s.pop();
    }
    if s.len() >= 4 {
        let last = s[s.len() - 1];
        let prev = s[s.len() - 2];
        if last == prev && matches!(last, b'b' | b'd' | b'f' | b'g' | b'm' | b'n' | b'p' | b'r' | b't') {
            s.pop();
        }
    }

    (s.len() >= 3 && s.as_slice() != word).then_some(s)
}

fn expand_raw_token(raw: &[u8], exact: &[u8]) -> Vec<Vec<u8>> {
    let mut derived = BTreeSet::new();
    if let Some(stem) = fold_english_suffix(exact) {
        if stem.len() < MAX_TERM_BYTES && stem.as_slice() != exact {
            derived.insert(stem);
        }
    }
    let parts = split_compound_parts(raw);
    if parts.len() > 1 {
        for part in parts {
            if part.len() >= 2 && part.len() < MAX_TERM_BYTES && part.as_slice() != exact {
                derived.insert(part.clone());
            }
            if let Some(stem) = fold_english_suffix(&part) {
                if stem.len() < MAX_TERM_BYTES && stem.as_slice() != exact {
                    derived.insert(stem);
                }
            }
        }
    }
    derived.into_iter().collect()
}

fn derived_key(term: &[u8]) -> Option<Vec<u8>> {
    if term.is_empty() || term.len() >= MAX_TERM_BYTES {
        return None;
    }
    let mut out = Vec::with_capacity(1 + term.len());
    out.push(DERIVED_PREFIX);
    out.extend_from_slice(term);
    Some(out)
}

fn collect_doc_terms(bytes: &[u8]) -> (u32, TermFreqs) {
    let mut term_freqs = TermFreqs::new();
    let mut doc_len = 0u32;
    text_terms(bytes, |raw, exact| {
        doc_len = doc_len.saturating_add(1);
        if let Some(cnt) = term_freqs.get_mut(&exact) {
            *cnt = cnt.saturating_add(1);
        } else {
            term_freqs.insert(exact.clone(), 1);
        }
        for derived in expand_raw_token(raw, &exact) {
            if let Some(dkey) = derived_key(&derived) {
                if let Some(cnt) = term_freqs.get_mut(&dkey) {
                    *cnt = cnt.saturating_add(1);
                } else {
                    term_freqs.insert(dkey, 1);
                }
            }
        }
    });
    (doc_len, term_freqs)
}

struct QueryGroup {
    exact: Vec<u8>,
    derived: Vec<Vec<u8>>,
}

struct ParsedQuery {
    terms: Vec<String>,
    groups: Vec<QueryGroup>,
}

struct GroupPostings {
    exact: Vec<Posting>,
    derived: Vec<Vec<Posting>>,
}

fn build_query_groups(raw_terms: &[&str]) -> Vec<QueryGroup> {
    let mut groups = BTreeMap::<Vec<u8>, BTreeSet<Vec<u8>>>::new();
    for raw_arg in raw_terms {
        text_terms(raw_arg.as_bytes(), |raw, exact| {
            let entry = groups.entry(exact.clone()).or_default();
            if let Some(dkey) = derived_key(&exact) {
                entry.insert(dkey);
            }
            for derived in expand_raw_token(raw, &exact) {
                if derived != exact {
                    entry.insert(derived.clone());
                }
                if let Some(dkey) = derived_key(&derived) {
                    entry.insert(dkey);
                }
            }
        });
    }
    groups
        .into_iter()
        .map(|(exact, derived)| QueryGroup {
            exact,
            derived: derived.into_iter().collect(),
        })
        .collect()
}

/// Parse and validate query `TERM` arguments. Each argument must split into one or more
/// terms of 1..=64 bytes. Empty or over-long terms are rejected as invalid.
pub fn parse_query_terms(raw_terms: &[&str]) -> Result<Vec<String>> {
    query_terms(raw_terms, text_separator_len, fold_term)
}

/// [`parse_query_terms`] as the segmented indexes split and fold.
fn parse_ascii_query_terms(raw_terms: &[&str]) -> Result<Vec<String>> {
    query_terms(raw_terms, separator_len, <[u8]>::to_ascii_lowercase)
}

fn query_terms(
    raw_terms: &[&str],
    separator: fn(&[u8], usize) -> usize,
    fold: fn(&[u8]) -> Vec<u8>,
) -> Result<Vec<String>> {
    if raw_terms.is_empty() {
        return Err(invalid("expected at least one search term"));
    }
    let mut out = BTreeSet::new();
    for raw in raw_terms {
        let bytes = raw.as_bytes();
        let mut i = 0;
        let mut buf = Vec::with_capacity(MAX_TERM_BYTES);
        let mut count = 0usize;
        while i < bytes.len() {
            let sep = separator(bytes, i);
            if sep > 0 {
                if !buf.is_empty() {
                    out.insert(finished_term(&std::mem::take(&mut buf), fold)?);
                    count += 1;
                }
                i += sep;
            } else {
                if buf.len() >= MAX_TERM_BYTES {
                    return Err(invalid("search term exceeds 64 bytes"));
                }
                buf.push(bytes[i]);
                i += 1;
            }
        }
        if !buf.is_empty() {
            out.insert(finished_term(&buf, fold)?);
            count += 1;
        }
        if count == 0 {
            return Err(invalid("empty search term"));
        }
    }
    Ok(out.into_iter().collect())
}

fn finished_term(raw: &[u8], fold: fn(&[u8]) -> Vec<u8>) -> Result<String> {
    let term = fold(raw);
    if term.len() > MAX_TERM_BYTES {
        return Err(invalid("search term exceeds 64 bytes"));
    }
    String::from_utf8(term).map_err(|_| invalid("search term must be valid UTF-8"))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Anchor {
    key: String,
    producer_id: String,
    sha256: String,
}

const IDX_FOOTER_SIZE: usize = 40;
const IDX_END_MAGIC: &[u8; 8] = b"IDXEND01";

#[derive(Clone, Debug, PartialEq, Eq)]
enum SegmentProof {
    /// Sealed segment bound by the core's 40-byte `.idx` footer (id, size, last frame pos/CRC, whole-idx CRC).
    SealedIdxFooter([u8; IDX_FOOTER_SIZE]),
    /// Active (or unindexed) segment bound by the SHA-256 of its indexed byte prefix `0..prefix_len`.
    ActivePrefixSha256([u8; 32]),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SegmentPin {
    rel_path: String,
    prefix_len: u64,
    proof: SegmentProof,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CatalogEntry {
    offset: i64,
    order: u64,
    key: String,
    revision_id: String,
    sha256: String,
    repo_path: String,
    doc_len: u32,
    parent_offset: Option<u64>,
    state_key: Option<String>,
    supersedes_offset: Option<u64>,
    tags: Vec<String>,
    summary: String,
}

impl CatalogEntry {
    fn to_hit(&self, score: Option<f64>) -> SearchHit {
        SearchHit {
            offset: self.offset,
            key: self.key.clone(),
            revision_id: self.revision_id.clone(),
            order: self.order,
            path: self.repo_path.clone(),
            sha256: self.sha256.clone(),
            score,
        }
    }

    fn to_handle_row(&self) -> HandleRow {
        HandleRow {
            handle: format_handle(self.offset, &self.revision_id, self.order),
            offset: self.offset,
            key: self.key.clone(),
            revision_id: self.revision_id.clone(),
            order: self.order,
            path: self.repo_path.clone(),
            sha256: self.sha256.clone(),
            parent_offset: self.parent_offset,
            state_key: self.state_key.clone(),
            supersedes_offset: self.supersedes_offset,
            tags: self.tags.clone(),
            summary: self.summary.clone(),
        }
    }
}

#[derive(Clone, Debug)]
struct CatalogData {
    snapshot_count: u64,
    snapshot_chain: [u8; 32],
    first_anchor: Option<Anchor>,
    last_anchor: Option<Anchor>,
    segments: Vec<SegmentPin>,
    entries: Vec<CatalogEntry>,
}

impl CatalogData {
    fn token(&self) -> String {
        format!("{}:{}", self.snapshot_count, sha256::hex(&self.snapshot_chain))
    }
}

#[derive(Clone, Debug)]
struct DictEntry {
    term: Vec<u8>,
    postings_offset: u64,
    doc_freq: u32,
}

type TagIndex = BTreeMap<String, Vec<u32>>;
type Posting = (u32, u32);
type PostingsMap = BTreeMap<Vec<u8>, Vec<Posting>>;
type TermFreqs = BTreeMap<Vec<u8>, u32>;

struct BuiltIndex {
    catalog: CatalogData,
    postings: PostingsMap,
    tags: TagIndex,
    state: StateIndex,
}

fn write_u32(dst: &mut Vec<u8>, v: u32) {
    dst.extend_from_slice(&v.to_le_bytes());
}

fn write_u64(dst: &mut Vec<u8>, v: u64) {
    dst.extend_from_slice(&v.to_le_bytes());
}

fn write_i64(dst: &mut Vec<u8>, v: i64) {
    dst.extend_from_slice(&v.to_le_bytes());
}

fn write_str(dst: &mut Vec<u8>, s: &str) {
    write_u32(dst, s.len() as u32);
    dst.extend_from_slice(s.as_bytes());
}

fn write_anchor(dst: &mut Vec<u8>, anchor: &Option<Anchor>) {
    match anchor {
        None => dst.push(0),
        Some(a) => {
            dst.push(1);
            write_str(dst, &a.key);
            write_str(dst, &a.producer_id);
            write_str(dst, &a.sha256);
        }
    }
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        if end > self.bytes.len() {
            return None;
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Some(slice)
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn i64(&mut self) -> Option<i64> {
        Some(i64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn str(&mut self) -> Option<String> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?;
        std::str::from_utf8(bytes).ok().map(str::to_owned)
    }

    fn anchor(&mut self) -> Option<Option<Anchor>> {
        match self.u8()? {
            0 => Some(None),
            1 => Some(Some(Anchor {
                key: self.str()?,
                producer_id: self.str()?,
                sha256: self.str()?,
            })),
            _ => None,
        }
    }

    fn finished(&self) -> bool {
        self.pos == self.bytes.len()
    }
}

fn encode_catalog(cat: &CatalogData) -> Vec<u8> {
    let mut out = Vec::with_capacity(64 + cat.entries.len() * 128);
    out.extend_from_slice(CATALOG_MAGIC);
    write_u64(&mut out, cat.snapshot_count);
    out.extend_from_slice(&cat.snapshot_chain);
    write_anchor(&mut out, &cat.first_anchor);
    write_anchor(&mut out, &cat.last_anchor);
    write_u32(&mut out, cat.segments.len() as u32);
    for seg in &cat.segments {
        write_str(&mut out, &seg.rel_path);
        write_u64(&mut out, seg.prefix_len);
        match &seg.proof {
            SegmentProof::SealedIdxFooter(footer) => {
                out.push(1);
                out.extend_from_slice(footer);
            }
            SegmentProof::ActivePrefixSha256(digest) => {
                out.push(2);
                out.extend_from_slice(digest);
            }
        }
    }
    write_u32(&mut out, cat.entries.len() as u32);
    for e in &cat.entries {
        write_i64(&mut out, e.offset);
        write_u64(&mut out, e.order);
        write_str(&mut out, &e.key);
        write_str(&mut out, &e.revision_id);
        write_str(&mut out, &e.sha256);
        write_str(&mut out, &e.repo_path);
        write_u32(&mut out, e.doc_len);
        match e.parent_offset {
            None => out.push(0),
            Some(po) => {
                out.push(1);
                write_u64(&mut out, po);
            }
        }
        match e.state_key.as_deref() {
            None => out.push(0),
            Some(sk) => {
                out.push(1);
                write_str(&mut out, sk);
            }
        }
        match e.supersedes_offset {
            None => out.push(0),
            Some(so) => {
                out.push(1);
                write_u64(&mut out, so);
            }
        }
        write_u32(&mut out, e.tags.len() as u32);
        for t in &e.tags {
            write_str(&mut out, t);
        }
        write_str(&mut out, &e.summary);
    }
    out
}

fn catalog_header(c: &mut Cursor<'_>) -> Option<(CatalogData, usize)> {
    if c.take(8)? != CATALOG_MAGIC {
        return None;
    }
    let snapshot_count = c.u64()?;
    let snapshot_chain: [u8; 32] = c.take(32)?.try_into().ok()?;
    let first_anchor = c.anchor()?;
    let last_anchor = c.anchor()?;
    let seg_count = c.u32()? as usize;
    let mut segments = Vec::with_capacity(seg_count.min(256));
    for _ in 0..seg_count {
        let rel_path = c.str()?;
        let prefix_len = c.u64()?;
        let proof = match c.u8()? {
            1 => SegmentProof::SealedIdxFooter(c.take(IDX_FOOTER_SIZE)?.try_into().ok()?),
            2 => SegmentProof::ActivePrefixSha256(c.take(32)?.try_into().ok()?),
            _ => return None,
        };
        segments.push(SegmentPin {
            rel_path,
            prefix_len,
            proof,
        });
    }
    let count = c.u32()? as usize;
    Some((
        CatalogData {
            snapshot_count,
            snapshot_chain,
            first_anchor,
            last_anchor,
            segments,
            entries: Vec::new(),
        },
        count,
    ))
}
fn catalog_row(c: &mut Cursor<'_>) -> Option<CatalogEntry> {
    let offset = c.i64()?;
    let order = c.u64()?;
    let key = c.str()?;
    let revision_id = c.str()?;
    let sha256 = c.str()?;
    let repo_path = c.str()?;
    let doc_len = c.u32()?;
    let parent_offset = match c.u8()? {
        0 => None,
        1 => Some(c.u64()?),
        _ => return None,
    };
    let state_key = match c.u8()? {
        0 => None,
        1 => Some(c.str()?),
        _ => return None,
    };
    let supersedes_offset = match c.u8()? {
        0 => None,
        1 => Some(c.u64()?),
        _ => return None,
    };
    let tag_count = c.u32()? as usize;
    let mut tags = Vec::with_capacity(tag_count.min(64));
    for _ in 0..tag_count {
        tags.push(c.str()?);
    }
    let summary = c.str()?;
    Some(CatalogEntry {
        offset,
        order,
        key,
        revision_id,
        sha256,
        repo_path,
        doc_len,
        parent_offset,
        state_key,
        supersedes_offset,
        tags,
        summary,
    })
}
fn decode_catalog(bytes: &[u8]) -> Option<CatalogData> {
    let mut c = Cursor::new(bytes);
    let (mut catalog, count) = catalog_header(&mut c)?;
    catalog.entries.reserve(count.min(4096));
    for _ in 0..count {
        catalog.entries.push(catalog_row(&mut c)?);
    }
    c.finished().then_some(catalog)
}

fn encode_dict_and_postings(postings: &PostingsMap) -> (Vec<u8>, Vec<u8>) {
    let mut dict_bytes = Vec::with_capacity(16 + postings.len() * 32);
    let mut post_bytes = Vec::with_capacity(16 + postings.len() * 16);
    dict_bytes.extend_from_slice(DICT_MAGIC);
    write_u32(&mut dict_bytes, postings.len() as u32);
    post_bytes.extend_from_slice(POSTINGS_MAGIC);
    for (term, doc_tfs) in postings {
        let offset = post_bytes.len() as u64;
        for &(doc_id, tf) in doc_tfs {
            write_u32(&mut post_bytes, doc_id);
            write_u32(&mut post_bytes, tf);
        }
        dict_bytes.push(term.len() as u8);
        dict_bytes.extend_from_slice(term);
        write_u64(&mut dict_bytes, offset);
        write_u32(&mut dict_bytes, doc_tfs.len() as u32);
    }
    (dict_bytes, post_bytes)
}

fn decode_dict(bytes: &[u8]) -> Option<Vec<DictEntry>> {
    let mut c = Cursor::new(bytes);
    if c.take(8)? != DICT_MAGIC {
        return None;
    }
    let count = c.u32()? as usize;
    let mut entries = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let len = c.u8()? as usize;
        if len == 0 || len > MAX_TERM_BYTES {
            return None;
        }
        let term = c.take(len)?.to_vec();
        let postings_offset = c.u64()?;
        let doc_freq = c.u32()?;
        entries.push(DictEntry {
            term,
            postings_offset,
            doc_freq,
        });
    }
    c.finished().then_some(entries)
}

fn read_posting_list(file: &mut File, entry: &DictEntry) -> std::io::Result<Vec<Posting>> {
    file.seek(SeekFrom::Start(entry.postings_offset))?;
    let mut raw = vec![0u8; entry.doc_freq as usize * 8];
    file.read_exact(&mut raw)?;
    let mut out = Vec::with_capacity(entry.doc_freq as usize);
    for chunk in raw.chunks_exact(8) {
        let doc_id = u32::from_le_bytes(chunk[0..4].try_into().unwrap());
        let tf = u32::from_le_bytes(chunk[4..8].try_into().unwrap());
        out.push((doc_id, tf));
    }
    Ok(out)
}

fn encode_tags(tags: &BTreeMap<String, Vec<u32>>) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + tags.len() * 32);
    out.extend_from_slice(TAGS_MAGIC);
    write_u32(&mut out, tags.len() as u32);
    for (tag, doc_ids) in tags {
        write_str(&mut out, tag);
        write_u32(&mut out, doc_ids.len() as u32);
        for &doc_id in doc_ids {
            write_u32(&mut out, doc_id);
        }
    }
    out
}

fn decode_tags(bytes: &[u8]) -> Option<BTreeMap<String, Vec<u32>>> {
    let mut c = Cursor::new(bytes);
    if c.take(8)? != TAGS_MAGIC {
        return None;
    }
    let count = c.u32()? as usize;
    let mut map = BTreeMap::new();
    for _ in 0..count {
        let tag = c.str()?;
        let n = c.u32()? as usize;
        let mut ids = Vec::with_capacity(n.min(4096));
        for _ in 0..n {
            ids.push(c.u32()?);
        }
        map.insert(tag, ids);
    }
    c.finished().then_some(map)
}

fn read_all_postings(index_dir: &Path, dict: &[DictEntry]) -> Option<PostingsMap> {
    let raw = fs::read(index_dir.join(POSTINGS_FILE)).ok()?;
    if raw.len() < 8 || &raw[..8] != POSTINGS_MAGIC {
        return None;
    }
    let mut map = BTreeMap::new();
    for entry in dict {
        let start = entry.postings_offset as usize;
        let byte_len = (entry.doc_freq as usize).checked_mul(8)?;
        let end = start.checked_add(byte_len)?;
        if end > raw.len() {
            return None;
        }
        let mut postings = Vec::with_capacity(entry.doc_freq as usize);
        for chunk in raw[start..end].chunks_exact(8) {
            let doc_id = u32::from_le_bytes(chunk[0..4].try_into().unwrap());
            let tf = u32::from_le_bytes(chunk[4..8].try_into().unwrap());
            postings.push((doc_id, tf));
        }
        map.insert(entry.term.clone(), postings);
    }
    Some(map)
}

fn index_dir_path(store_dir: &Path) -> PathBuf {
    store_dir.join(INDEX_REL)
}

fn list_segment_logs(store_dir: &Path) -> std::io::Result<Vec<(String, PathBuf)>> {
    let mut found = Vec::new();
    let mut stack = vec![store_dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in goos::read_dir(&dir)? {
            let path = dir.join(&entry.name);
            if path.is_dir() {
                if entry.name != ".dostoevsky-memory" {
                    stack.push(path);
                }
                continue;
            }
            let Some(name) = entry.name.to_str() else {
                continue;
            };
            if parse_seg_log_id(name).is_none() {
                continue;
            }
            let Ok(rel) = path.strip_prefix(store_dir) else {
                continue;
            };
            if let Some(rel_str) = rel.to_str() {
                found.push((rel_str.to_owned(), path));
            }
        }
    }
    found.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    Ok(found)
}

fn sha256_prefix(path: &Path, limit: u64) -> std::io::Result<[u8; 32]> {
    let mut file = File::open(path)?;
    let mut hasher = sha256::Hasher::new();
    let mut remaining = limit;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let want = (remaining as usize).min(buf.len());
        let n = file.read(&mut buf[..want])?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "segment shorter than pinned prefix",
            ));
        }
        hasher.write(&buf[..n]);
        remaining -= n as u64;
    }
    Ok(hasher.sum())
}

fn read_idx_footer(seg_log_path: &Path) -> Option<[u8; IDX_FOOTER_SIZE]> {
    let idx_path = seg_log_path.with_extension("idx");
    let mut file = File::open(&idx_path).ok()?;
    let len = file.metadata().ok()?.len();
    if len < IDX_FOOTER_SIZE as u64 {
        return None;
    }
    file.seek(SeekFrom::End(-(IDX_FOOTER_SIZE as i64))).ok()?;
    let mut footer = [0u8; IDX_FOOTER_SIZE];
    file.read_exact(&mut footer).ok()?;
    if &footer[IDX_FOOTER_SIZE - 8..] != IDX_END_MAGIC {
        return None;
    }
    Some(footer)
}

fn collect_segment_pins(store_dir: &Path) -> std::io::Result<Vec<SegmentPin>> {
    let logs = list_segment_logs(store_dir)?;
    let mut pins = Vec::with_capacity(logs.len());
    for (rel_path, path) in logs {
        let prefix_len = fs::metadata(&path)?.len();
        let proof = if let Some(footer) = read_idx_footer(&path) {
            let footer_size = u64::from_le_bytes(footer[8..16].try_into().unwrap());
            if footer_size == prefix_len {
                SegmentProof::SealedIdxFooter(footer)
            } else {
                SegmentProof::ActivePrefixSha256(sha256_prefix(&path, prefix_len)?)
            }
        } else {
            SegmentProof::ActivePrefixSha256(sha256_prefix(&path, prefix_len)?)
        };
        pins.push(SegmentPin {
            rel_path,
            prefix_len,
            proof,
        });
    }
    Ok(pins)
}

fn verify_segment_pins(store_dir: &Path, pins: &[SegmentPin]) -> bool {
    let Ok(logs) = list_segment_logs(store_dir) else {
        return false;
    };
    if logs.len() < pins.len() {
        return false;
    }
    for (pin, (rel_path, path)) in pins.iter().zip(logs.iter()) {
        if &pin.rel_path != rel_path {
            return false;
        }
        let Ok(meta) = fs::metadata(path) else {
            return false;
        };
        match &pin.proof {
            SegmentProof::SealedIdxFooter(want_footer) => {
                if meta.len() != pin.prefix_len {
                    return false;
                }
                match read_idx_footer(path) {
                    Some(got_footer) if got_footer == *want_footer => {}
                    _ => return false,
                }
            }
            SegmentProof::ActivePrefixSha256(want_digest) => {
                if meta.len() < pin.prefix_len {
                    return false;
                }
                match sha256_prefix(path, pin.prefix_len) {
                    Ok(digest) if digest == *want_digest => {}
                    _ => return false,
                }
            }
        }
    }
    true
}

/// Stage `catalog.bin`, `dict.bin`, `postings.bin`, and `MANIFEST` in a sibling directory
/// and atomically swap it into `<store>/.dostoevsky-memory/index/`.
/// Returns the total byte count of all files written (including `MANIFEST`).
fn write_index_dir(store_dir: &Path, built: &BuiltIndex) -> std::io::Result<u64> {
    let target = index_dir_path(store_dir);
    if target.exists() && !target.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "index path exists and is not a directory",
        ));
    }
    let parent = target.parent().expect("index dir has parent");
    goos::mkdir_all(parent)?;

    let pid = std::process::id();
    let stage = parent.join(format!("index.staging-{pid}"));
    if stage.exists() {
        goos::remove_all(&stage)?;
    }
    goos::mkdir_all(&stage)?;

    let write_staged = || -> std::io::Result<u64> {
        let catalog_bytes = encode_catalog(&built.catalog);
        let (dict_bytes, postings_bytes) = encode_dict_and_postings(&built.postings);
        let state_bytes = encode_state(&built.state);
        let tags_bytes = encode_tags(&built.tags);

        // Order is sorted by filename bytes: catalog.bin, dict.bin, postings.bin, state.bin, tags.bin.
        let files: [(&str, &[u8]); 5] = [
            (CATALOG_FILE, &catalog_bytes),
            (DICT_FILE, &dict_bytes),
            (POSTINGS_FILE, &postings_bytes),
            (STATE_FILE, &state_bytes),
            (TAGS_FILE, &tags_bytes),
        ];

        let mut total_bytes = 0u64;
        let mut manifest = format!("format 1\nsnapshot {}\n", built.catalog.token());
        for (name, bytes) in files {
            let mut f = File::create(stage.join(name))?;
            f.write_all(bytes)?;
            f.flush()?;
            total_bytes += bytes.len() as u64;
            manifest.push_str(&format!("sha256 {} {name}\n", sha256::hex(&sha256::digest(bytes))));
        }
        let manifest_bytes = manifest.as_bytes();
        let mut mf = File::create(stage.join(MANIFEST_FILE))?;
        mf.write_all(manifest_bytes)?;
        mf.flush()?;
        total_bytes += manifest_bytes.len() as u64;
        Ok(total_bytes)
    };

    let total_bytes = match write_staged() {
        Ok(n) => n,
        Err(e) => {
            let _ = goos::remove_all(&stage);
            return Err(e);
        }
    };

    let backup = parent.join(format!("index.old-{pid}"));
    if backup.exists() {
        let _ = goos::remove_all(&backup);
    }
    let had_target = target.exists();
    if had_target {
        fs::rename(&target, &backup).inspect_err(|_| {
            let _ = goos::remove_all(&stage);
        })?;
    }
    if let Err(e) = fs::rename(&stage, &target) {
        if had_target {
            let _ = fs::rename(&backup, &target);
        }
        let _ = goos::remove_all(&stage);
        return Err(e);
    }
    if had_target {
        let _ = goos::remove_all(&backup);
    }
    Ok(total_bytes)
}

fn read_anchor(node: &Node, offset: i64) -> Result<Option<Anchor>> {
    let partition = Partition::new(TOPIC, 0);
    let context = Context::background();
    let record = match node.read(&context, &partition, offset, false) {
        Ok(r) => r,
        Err(e) if e.is(Kind::Empty) => return Ok(None),
        Err(e) => return Err(e),
    };
    let (_, key, hash, _) = producer_parts(&record.id).ok_or_else(|| corrupt(&record))?;
    if record.key != key {
        return Err(corrupt(&record));
    }
    checked_content(&record, hash)?;
    let sha256: String = hash.into();
    Ok(Some(Anchor {
        key: record.key,
        producer_id: record.id,
        sha256,
    }))
}

enum LoadedState {
    Current(CatalogData, Vec<DictEntry>),
    Behind(CatalogData, Vec<DictEntry>),
    Invalid,
}

/// Verify the complete file set in bounded chunks before using any hints.
fn verified_manifest(store_dir: &Path) -> Option<String> {
    let dir = index_dir_path(store_dir);
    let manifest_raw = match fs::read_to_string(dir.join(MANIFEST_FILE)) {
        Ok(s) => s,
        Err(_) => return None,
    };
    let mut lines = manifest_raw.lines();
    if lines.next() != Some("format 1") {
        return None;
    }
    let snap_line = lines.next()?;
    let manifest_token = snap_line.strip_prefix("snapshot ")?;
    let mut expected = BTreeMap::<String, String>::new();
    for line in lines {
        let rest = line.strip_prefix("sha256 ")?;
        let (hex, name) = rest.split_once(' ')?;
        if hex.len() != 64 || expected.insert(name.to_owned(), hex.to_owned()).is_some() {
            return None;
        }
    }

    // Verify exact set of files in index/ matches MANIFEST.
    let mut actual_names = BTreeSet::new();
    let entries = match goos::read_dir(&dir) {
        Ok(list) => list,
        Err(_) => return None,
    };
    for entry in entries {
        let name = entry.name.to_str().map(str::to_owned)?;
        if name == MANIFEST_FILE {
            continue;
        }
        if dir.join(&entry.name).is_dir() {
            return None;
        }
        actual_names.insert(name);
    }
    if actual_names.len() != expected.len() || !expected.keys().all(|k| actual_names.contains(k)) {
        return None;
    }
    for (name, want_hex) in &expected {
        let path = dir.join(name);
        let Ok(digest) = sha256_prefix(&path, fs::metadata(&path).ok()?.len()) else {
            return None;
        };
        if sha256::hex(&digest) != *want_hex {
            return None;
        }
    }

    Some(manifest_token.to_owned())
}

/// Verify `MANIFEST` and every file's SHA-256, then check anchors against `node`.
fn load_verified_index(node: &Node, store_dir: &Path) -> Result<LoadedState> {
    let dir = index_dir_path(store_dir);
    let Some(manifest_token) = verified_manifest(store_dir) else {
        return Ok(LoadedState::Invalid);
    };
    let Some(catalog) = fs::read(dir.join(CATALOG_FILE)).ok().and_then(|b| decode_catalog(&b)) else {
        return Ok(LoadedState::Invalid);
    };
    if catalog.token() != manifest_token {
        return Ok(LoadedState::Invalid);
    }
    let Some(dict) = fs::read(dir.join(DICT_FILE)).ok().and_then(|b| decode_dict(&b)) else {
        return Ok(LoadedState::Invalid);
    };

    // Verify every pinned segment's prefix bytes and first/last anchors to reject diverged or foreign stores.
    if catalog.snapshot_count > 0 {
        if catalog.segments.is_empty() || !verify_segment_pins(store_dir, &catalog.segments) {
            return Ok(LoadedState::Invalid);
        }
        if read_anchor(node, 0)? != catalog.first_anchor {
            return Ok(LoadedState::Invalid);
        }
        if read_anchor(node, (catalog.snapshot_count - 1) as i64)? != catalog.last_anchor {
            return Ok(LoadedState::Invalid);
        }
    }
    // Check whether records exist at offset == snapshot_count.
    let partition = Partition::new(TOPIC, 0);
    let context = Context::background();
    match node.read(&context, &partition, catalog.snapshot_count as i64, false) {
        Ok(_) => Ok(LoadedState::Behind(catalog, dict)),
        Err(e) if e.is(Kind::Empty) => Ok(LoadedState::Current(catalog, dict)),
        Err(e) => Err(e),
    }
}

/// Build the full index from scratch by scanning offsets `0..`.
fn build_full_index(node: &Node, store_dir: &Path) -> Result<BuiltIndex> {
    let mut snapshot = Snapshot::default();
    let mut first_anchor = None;
    let mut last_anchor = None;
    // key -> Vec<(CatalogEntry, TermFreqs)>
    let mut streams = BTreeMap::<String, Vec<(CatalogEntry, TermFreqs)>>::new();
    let mut state = StateIndex::default();

    let partition = Partition::new(TOPIC, 0);
    let context = Context::background();
    for offset in 0i64.. {
        let record = match node.read(&context, &partition, offset, false) {
            Ok(r) => r,
            Err(e) if e.is(Kind::Empty) => break,
            Err(e) => return Err(e),
        };
        let (id, key, hash, order) = producer_parts(&record.id).ok_or_else(|| corrupt(&record))?;
        if record.key != key {
            return Err(corrupt(&record));
        }
        let (path, bytes) = checked_content(&record, hash)?;
        snapshot.apply(
            record.offset as u64,
            &record.key,
            &record.id,
            record.value.get().unwrap(),
        );
        let anchor = Anchor {
            key: record.key.clone(),
            producer_id: record.id.clone(),
            sha256: hash.into(),
        };
        if offset == 0 {
            first_anchor = Some(anchor.clone());
        }
        last_anchor = Some(anchor);

        let meta = extract_meta(bytes);
        state.push(StateEntry {
            offset: record.offset,
            order,
            key: record.key.clone(),
            revision_id: id.into(),
            sha256: hash.into(),
            repo_path: path.into(),
            parent_offset: meta.parent_offset,
            state_key: meta.state_key.clone(),
            supersedes_offset: meta.supersedes_offset,
            tags: meta.tags.clone(),
            summary: meta.summary.clone(),
            superseded_at: None,
        });

        let candidates = streams.entry(record.key.clone()).or_default();
        if let Some((current, _)) = candidates.first() {
            match order.cmp(&current.order) {
                std::cmp::Ordering::Less => continue,
                std::cmp::Ordering::Greater => candidates.clear(),
                std::cmp::Ordering::Equal => {}
            }
        }
        let (doc_len, term_freqs) = collect_doc_terms(bytes);
        candidates.push((
            CatalogEntry {
                offset: record.offset,
                order,
                key: record.key.clone(),
                revision_id: id.into(),
                sha256: hash.into(),
                repo_path: path.into(),
                doc_len,
                parent_offset: meta.parent_offset,
                state_key: meta.state_key,
                supersedes_offset: meta.supersedes_offset,
                tags: meta.tags,
                summary: meta.summary,
            },
            term_freqs,
        ));
    }

    let mut entries = Vec::new();
    let mut postings = PostingsMap::new();
    let mut tags = BTreeMap::<String, Vec<u32>>::new();
    for (_, mut candidates) in streams {
        candidates.sort_unstable_by(|a, b| a.0.revision_id.cmp(&b.0.revision_id));
        for (entry, term_freqs) in candidates {
            let doc_id = entries.len() as u32;
            for tag in &entry.tags {
                tags.entry(tag.clone()).or_default().push(doc_id);
            }
            entries.push(entry);
            for (term, tf) in term_freqs {
                postings.entry(term).or_default().push((doc_id, tf));
            }
        }
    }

    let segments = collect_segment_pins(store_dir).unwrap_or_default();
    Ok(BuiltIndex {
        catalog: CatalogData {
            snapshot_count: snapshot.count,
            snapshot_chain: snapshot.chain,
            first_anchor,
            last_anchor,
            segments,
            entries,
        },
        postings,
        tags,
        state,
    })
}

/// Catch up an existing index from `catalog.snapshot_count` to the end of the log without rescanning `0..N`.
fn catch_up_index(
    node: &Node,
    store_dir: &Path,
    old_catalog: CatalogData,
    old_dict: &[DictEntry],
) -> Result<Option<BuiltIndex>> {
    let dir = index_dir_path(store_dir);
    let Some(old_postings) = read_all_postings(&dir, old_dict) else {
        return Ok(None);
    };
    let Some(mut state) = fs::read(dir.join(STATE_FILE)).ok().and_then(|b| decode_state(&b)) else {
        return Ok(None);
    };

    let mut snapshot = Snapshot {
        count: old_catalog.snapshot_count,
        chain: old_catalog.snapshot_chain,
    };
    let mut first_anchor = old_catalog.first_anchor;
    let mut last_anchor = old_catalog.last_anchor;

    enum Source {
        Old(u32),
        New(TermFreqs),
    }

    // Seed streams with existing catalog entries and their old doc_id indices.
    let mut streams = BTreeMap::<String, Vec<(CatalogEntry, Source)>>::new();
    for (idx, entry) in old_catalog.entries.into_iter().enumerate() {
        streams
            .entry(entry.key.clone())
            .or_default()
            .push((entry, Source::Old(idx as u32)));
    }

    let partition = Partition::new(TOPIC, 0);
    let context = Context::background();
    for offset in snapshot.count as i64.. {
        let record = match node.read(&context, &partition, offset, false) {
            Ok(r) => r,
            Err(e) if e.is(Kind::Empty) => break,
            Err(e) => return Err(e),
        };
        let (id, key, hash, order) = producer_parts(&record.id).ok_or_else(|| corrupt(&record))?;
        if record.key != key {
            return Err(corrupt(&record));
        }
        let (path, bytes) = checked_content(&record, hash)?;
        snapshot.apply(
            record.offset as u64,
            &record.key,
            &record.id,
            record.value.get().unwrap(),
        );
        let anchor = Anchor {
            key: record.key.clone(),
            producer_id: record.id.clone(),
            sha256: hash.into(),
        };
        if offset == 0 {
            first_anchor = Some(anchor.clone());
        }
        last_anchor = Some(anchor);

        let meta = extract_meta(bytes);
        state.push(StateEntry {
            offset: record.offset,
            order,
            key: record.key.clone(),
            revision_id: id.into(),
            sha256: hash.into(),
            repo_path: path.into(),
            parent_offset: meta.parent_offset,
            state_key: meta.state_key.clone(),
            supersedes_offset: meta.supersedes_offset,
            tags: meta.tags.clone(),
            summary: meta.summary.clone(),
            superseded_at: None,
        });

        let candidates = streams.entry(record.key.clone()).or_default();
        if let Some((current, _)) = candidates.first() {
            match order.cmp(&current.order) {
                std::cmp::Ordering::Less => continue,
                std::cmp::Ordering::Greater => candidates.clear(),
                std::cmp::Ordering::Equal => {}
            }
        }
        let (doc_len, term_freqs) = collect_doc_terms(bytes);
        candidates.push((
            CatalogEntry {
                offset: record.offset,
                order,
                key: record.key.clone(),
                revision_id: id.into(),
                sha256: hash.into(),
                repo_path: path.into(),
                doc_len,
                parent_offset: meta.parent_offset,
                state_key: meta.state_key,
                supersedes_offset: meta.supersedes_offset,
                tags: meta.tags,
                summary: meta.summary,
            },
            Source::New(term_freqs),
        ));
    }

    // Reassign dense doc_ids in key-byte order and build old_id -> new_id remap.
    let mut entries = Vec::new();
    let mut old_to_new = BTreeMap::<u32, u32>::new();
    let mut new_doc_terms = Vec::<(u32, TermFreqs)>::new();
    let mut tags = BTreeMap::<String, Vec<u32>>::new();
    for (_, mut candidates) in streams {
        candidates.sort_unstable_by(|a, b| a.0.revision_id.cmp(&b.0.revision_id));
        for (entry, src) in candidates {
            let new_id = entries.len() as u32;
            for tag in &entry.tags {
                tags.entry(tag.clone()).or_default().push(new_id);
            }
            entries.push(entry);
            match src {
                Source::Old(old_id) => {
                    old_to_new.insert(old_id, new_id);
                }
                Source::New(term_freqs) => {
                    new_doc_terms.push((new_id, term_freqs));
                }
            }
        }
    }

    // Remap surviving old postings and merge new postings.
    let mut postings = PostingsMap::new();
    for (term, old_list) in old_postings {
        let mut remapped = Vec::new();
        for (old_id, tf) in old_list {
            if let Some(&new_id) = old_to_new.get(&old_id) {
                remapped.push((new_id, tf));
            }
        }
        if !remapped.is_empty() {
            remapped.sort_unstable_by_key(|&(doc_id, _)| doc_id);
            postings.insert(term, remapped);
        }
    }
    for (new_id, term_freqs) in new_doc_terms {
        for (term, tf) in term_freqs {
            postings.entry(term).or_default().push((new_id, tf));
        }
    }
    for list in postings.values_mut() {
        list.sort_unstable_by_key(|&(doc_id, _)| doc_id);
        list.dedup_by_key(|p| p.0);
    }

    let segments = collect_segment_pins(store_dir).unwrap_or_default();
    Ok(Some(BuiltIndex {
        catalog: CatalogData {
            snapshot_count: snapshot.count,
            snapshot_chain: snapshot.chain,
            first_anchor,
            last_anchor,
            segments,
            entries,
        },
        postings,
        tags,
        state,
    }))
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

fn build_bloom(hashes: &[u64]) -> Vec<u8> {
    let size = MAX_FILTER_BYTES.min(hashes.len().max(1) * 4);
    let mut f = vec![0u8; size];
    let bits = (f.len() * 8) as u32;
    for &raw_hash in hashes {
        let (mut p, step) = filter_positions(mix_filter_hash(raw_hash), bits);
        for _ in 0..FILTER_PROBES {
            f[(p >> 3) as usize] |= 1 << (p & 7);
            p = p.wrapping_add(step);
            if p >= bits {
                p -= bits;
            }
        }
    }
    f
}

fn parse_seg_log_id(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("seg-")?.strip_suffix(".log")?;
    if hex.len() != 16 || !hex.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        return None;
    }
    u64::from_str_radix(hex, 16).ok().filter(|&id| id != 0)
}

fn write_hint_file(path: &Path, bytes: &[u8]) {
    let tmp = path.with_extension("bloom.part");
    if let Ok(mut f) = File::create(&tmp) {
        if f.write_all(bytes).is_ok() && f.flush().is_ok() && fs::rename(&tmp, path).is_ok() {
            return;
        }
        let _ = fs::remove_file(&tmp);
    }
}

/// Ensure every sealed `seg-<16 hex>.log` under `store_dir` has companion
/// `seg-<16 hex>.keys.bloom` and `seg-<16 hex>.terms.v3.bloom` sidecars under
/// `<store>/.dostoevsky-memory/filters/`. Failures are ignored because sidecar
/// filters are rebuildable hints.
pub fn ensure_segment_filters(store_dir: &Path) {
    let filters_dir = store_dir.join(FILTERS_REL);
    let mut stack = vec![store_dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = goos::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = dir.join(&entry.name);
            if path.is_dir() {
                if entry.name != ".dostoevsky-memory" {
                    stack.push(path);
                }
                continue;
            }
            let Some(name) = entry.name.to_str().map(str::to_owned) else {
                continue;
            };
            let Some(seg_id) = parse_seg_log_id(&name) else {
                continue;
            };
            // Sealed segments always have a companion `.idx` file beside them.
            let idx_path = dir.join(format!("seg-{seg_id:016x}.idx"));
            if !idx_path.is_file() {
                continue;
            }
            let keys_path = filters_dir.join(format!("seg-{seg_id:016x}.keys.bloom"));
            let terms_path = filters_dir.join(format!("seg-{seg_id:016x}.terms.v3.bloom"));
            if keys_path.is_file() && terms_path.is_file() {
                continue;
            }
            if goos::mkdir_all(&filters_dir).is_err() {
                return;
            }
            let Ok(raw) = fs::read(&path) else {
                continue;
            };
            if raw.len() < SEG_HEADER_SIZE {
                continue;
            }
            let mut key_hashes = BTreeSet::new();
            let mut term_hashes = BTreeSet::new();
            let mut pos = SEG_HEADER_SIZE;
            while pos < raw.len() {
                let Ok((typ, body, used)) = read_frame3(&raw[pos..]) else {
                    break;
                };
                if used == 0 {
                    break;
                }
                pos += used;
                if typ == F3_RECORD {
                    if let Ok(rec) = parse_record3(body) {
                        key_hashes.insert(fnv1a_64(rec.key));
                        if let Some((_, content)) = stored_content(rec.value) {
                            tokenize(content, |t| {
                                term_hashes.insert(fnv1a_64(t));
                            });
                        }
                    }
                }
            }
            if !keys_path.is_file() {
                let hashes: Vec<u64> = key_hashes.into_iter().collect();
                write_hint_file(&keys_path, &build_bloom(&hashes));
            }
            if !terms_path.is_file() {
                let hashes: Vec<u64> = term_hashes.into_iter().collect();
                write_hint_file(&terms_path, &build_bloom(&hashes));
            }
        }
    }
}

fn intersect_sorted(mut lists: Vec<Vec<u32>>) -> Vec<u32> {
    if lists.is_empty() {
        return Vec::new();
    }
    lists.sort_unstable_by_key(Vec::len);
    let mut acc = lists.remove(0);
    for next in lists {
        let mut out = Vec::with_capacity(acc.len().min(next.len()));
        let (mut i, mut j) = (0, 0);
        while i < acc.len() && j < next.len() {
            match acc[i].cmp(&next[j]) {
                std::cmp::Ordering::Less => i += 1,
                std::cmp::Ordering::Greater => j += 1,
                std::cmp::Ordering::Equal => {
                    out.push(acc[i]);
                    i += 1;
                    j += 1;
                }
            }
        }
        acc = out;
        if acc.is_empty() {
            break;
        }
    }
    acc
}

fn build_live_mask(entries: &[CatalogEntry], state: &StateIndex) -> Vec<bool> {
    entries.iter().map(|e| state.is_offset_live_at_head(e.offset)).collect()
}

#[derive(Clone, Copy)]
struct CorpusStats {
    n_docs: u64,
    total_len: u64,
}

fn compute_corpus_stats(entries: &[CatalogEntry], live_mask: Option<&[bool]>) -> CorpusStats {
    match live_mask {
        None => CorpusStats {
            n_docs: entries.len() as u64,
            total_len: entries.iter().map(|e| e.doc_len as u64).sum(),
        },
        Some(mask) => {
            let mut n_docs = 0u64;
            let mut total_len = 0u64;
            for (idx, e) in entries.iter().enumerate() {
                if mask.get(idx).copied().unwrap_or(false) {
                    n_docs += 1;
                    total_len += e.doc_len as u64;
                }
            }
            CorpusStats { n_docs, total_len }
        }
    }
}

fn merge_derived_lists(lists: &[Vec<Posting>], live_mask: Option<&[bool]>) -> Vec<Posting> {
    let is_live = |doc_id: u32| live_mask.is_none_or(|m| m.get(doc_id as usize).copied().unwrap_or(false));
    let mut acc: Vec<Posting> = Vec::new();
    for list in lists {
        if list.is_empty() {
            continue;
        }
        if acc.is_empty() {
            acc.reserve(list.len());
            for &(doc_id, tf) in list {
                if is_live(doc_id) {
                    acc.push((doc_id, tf));
                }
            }
            continue;
        }
        let mut next = Vec::with_capacity(acc.len() + list.len());
        let (mut i, mut j) = (0usize, 0usize);
        while i < acc.len() && j < list.len() {
            let (d_b, tf_b) = list[j];
            if !is_live(d_b) {
                j += 1;
                continue;
            }
            let (d_a, tf_a) = acc[i];
            match d_a.cmp(&d_b) {
                std::cmp::Ordering::Less => {
                    next.push((d_a, tf_a));
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    next.push((d_b, tf_b));
                    j += 1;
                }
                std::cmp::Ordering::Equal => {
                    next.push((d_a, tf_a.max(tf_b)));
                    i += 1;
                    j += 1;
                }
            }
        }
        if i < acc.len() {
            next.extend_from_slice(&acc[i..]);
        }
        while j < list.len() {
            let (d_b, tf_b) = list[j];
            if is_live(d_b) {
                next.push((d_b, tf_b));
            }
            j += 1;
        }
        acc = next;
    }
    acc
}

fn merge_exact_and_derived(exact: &[Posting], derived: &[Posting], live_mask: Option<&[bool]>) -> Vec<(u32, u32, f64)> {
    let is_live = |doc_id: u32| live_mask.is_none_or(|m| m.get(doc_id as usize).copied().unwrap_or(false));
    let mut out = Vec::with_capacity(exact.len() + derived.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < exact.len() && j < derived.len() {
        let (d_e, tf_e) = exact[i];
        if !is_live(d_e) {
            i += 1;
            continue;
        }
        let (d_d, tf_d) = derived[j];
        match d_e.cmp(&d_d) {
            std::cmp::Ordering::Less => {
                out.push((d_e, tf_e, 1.0));
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push((d_d, tf_d, BM25_DERIVED_WEIGHT));
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                out.push((d_e, tf_e, 1.0));
                i += 1;
                j += 1;
            }
        }
    }
    while i < exact.len() {
        let (d_e, tf_e) = exact[i];
        if is_live(d_e) {
            out.push((d_e, tf_e, 1.0));
        }
        i += 1;
    }
    while j < derived.len() {
        let (d_d, tf_d) = derived[j];
        out.push((d_d, tf_d, BM25_DERIVED_WEIGHT));
        j += 1;
    }
    out
}

fn accumulate_sorted_scores(scores: &mut Vec<(u32, f64)>, group_scores: &[(u32, f64)]) {
    if group_scores.is_empty() {
        return;
    }
    if scores.is_empty() {
        scores.extend_from_slice(group_scores);
        return;
    }
    let mut next = Vec::with_capacity(scores.len() + group_scores.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < scores.len() && j < group_scores.len() {
        let (da, sa) = scores[i];
        let (db, sb) = group_scores[j];
        match da.cmp(&db) {
            std::cmp::Ordering::Less => {
                next.push((da, sa));
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                next.push((db, sb));
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                next.push((da, sa + sb));
                i += 1;
                j += 1;
            }
        }
    }
    if i < scores.len() {
        next.extend_from_slice(&scores[i..]);
    }
    if j < group_scores.len() {
        next.extend_from_slice(&group_scores[j..]);
    }
    *scores = next;
}

fn score_bm25_groups(
    entries: &[CatalogEntry],
    groups: &[GroupPostings],
    key_prefix: &str,
    limit: usize,
    live_mask: Option<&[bool]>,
    precomputed_stats: Option<CorpusStats>,
) -> (usize, Vec<SearchHit>) {
    let is_live = |doc_id: usize| live_mask.is_none_or(|m| m.get(doc_id).copied().unwrap_or(false));
    let stats = precomputed_stats.unwrap_or_else(|| compute_corpus_stats(entries, live_mask));
    let n_docs = stats.n_docs as f64;
    if n_docs == 0.0 || groups.is_empty() {
        return (0, Vec::new());
    }
    let avgdl = (stats.total_len as f64 / n_docs).max(1.0);
    let mut scores: Vec<(u32, f64)> = Vec::new();
    let mut group_buf: Vec<(u32, f64)> = Vec::new();
    for group in groups {
        group_buf.clear();
        if group.derived.is_empty() {
            let df_count = if live_mask.is_some() {
                group.exact.iter().filter(|&&(d, _)| is_live(d as usize)).count()
            } else {
                group.exact.len()
            };
            if df_count == 0 {
                continue;
            }
            let df = df_count as f64;
            let idf = (((n_docs - df + 0.5) / (df + 0.5)) + 1.0).ln();
            group_buf.reserve(df_count);
            for &(doc_id, tf) in &group.exact {
                if !is_live(doc_id as usize) {
                    continue;
                }
                let Some(entry) = entries.get(doc_id as usize) else {
                    continue;
                };
                if !matches_prefix(&entry.key, key_prefix) {
                    continue;
                }
                let tf_f = tf as f64;
                let dl = entry.doc_len as f64;
                let denom = tf_f + BM25_K1 * (1.0 - BM25_B + BM25_B * (dl / avgdl));
                let contrib = idf * (tf_f * (BM25_K1 + 1.0)) / denom;
                group_buf.push((doc_id, contrib));
            }
        } else {
            let derived_merged = merge_derived_lists(&group.derived, live_mask);
            let merged = merge_exact_and_derived(&group.exact, &derived_merged, live_mask);
            if merged.is_empty() {
                continue;
            }
            let df = merged.len() as f64;
            let idf = (((n_docs - df + 0.5) / (df + 0.5)) + 1.0).ln();
            group_buf.reserve(merged.len());
            for (doc_id, tf, weight) in merged {
                let Some(entry) = entries.get(doc_id as usize) else {
                    continue;
                };
                if !matches_prefix(&entry.key, key_prefix) {
                    continue;
                }
                let tf_f = tf as f64;
                let dl = entry.doc_len as f64;
                let denom = tf_f + BM25_K1 * (1.0 - BM25_B + BM25_B * (dl / avgdl));
                let contrib = weight * idf * (tf_f * (BM25_K1 + 1.0)) / denom;
                group_buf.push((doc_id, contrib));
            }
        }
        accumulate_sorted_scores(&mut scores, &group_buf);
    }
    let mut ranked: Vec<(f64, u32)> = scores
        .into_iter()
        .filter(|&(_, s)| s > 0.0)
        .map(|(d, s)| (s, d))
        .collect();
    let total = ranked.len();
    if limit == 0 || ranked.is_empty() {
        return (total, Vec::new());
    }
    let cmp = |a: &(f64, u32), b: &(f64, u32)| {
        b.0.total_cmp(&a.0)
            .then_with(|| entries[a.1 as usize].key.cmp(&entries[b.1 as usize].key))
            .then_with(|| {
                entries[a.1 as usize]
                    .revision_id
                    .cmp(&entries[b.1 as usize].revision_id)
            })
            .then_with(|| a.1.cmp(&b.1))
    };
    if ranked.len() > limit {
        ranked.select_nth_unstable_by(limit, cmp);
        ranked.truncate(limit);
    }
    ranked.sort_by(cmp);
    let hits = ranked
        .into_iter()
        .map(|(score, doc_id)| {
            let rounded = (score * 1_000_000.0).round() / 1_000_000.0;
            entries[doc_id as usize].to_hit(Some(rounded))
        })
        .collect();
    (total, hits)
}

fn query_in_memory(
    built: &BuiltIndex,
    query: &ParsedQuery,
    key_prefix: &str,
    limit: usize,
    opts: SearchOptions,
    warnings: Vec<&'static str>,
) -> SearchResult {
    let live_mask = opts
        .live_only
        .then(|| build_live_mask(&built.catalog.entries, &built.state));
    if opts.rank == RankMode::Bm25 {
        let mut group_postings = Vec::with_capacity(query.groups.len());
        for g in &query.groups {
            let exact = built.postings.get(&g.exact).cloned().unwrap_or_default();
            let mut derived = Vec::new();
            for dterm in &g.derived {
                if let Some(p) = built.postings.get(dterm) {
                    derived.push(p.clone());
                }
            }
            if !exact.is_empty() || !derived.is_empty() {
                group_postings.push(GroupPostings { exact, derived });
            }
        }
        let (total, results) = score_bm25_groups(
            &built.catalog.entries,
            &group_postings,
            key_prefix,
            limit,
            live_mask.as_deref(),
            None,
        );
        return SearchResult {
            snapshot: built.catalog.token(),
            terms: query.terms.clone(),
            total,
            results,
            warnings,
        };
    }
    let mut lists = Vec::with_capacity(query.terms.len());
    for term in &query.terms {
        match built.postings.get(term.as_bytes()) {
            Some(postings) => lists.push(postings.iter().map(|&(doc_id, _)| doc_id).collect()),
            None => {
                return SearchResult {
                    snapshot: built.catalog.token(),
                    terms: query.terms.clone(),
                    total: 0,
                    results: Vec::new(),
                    warnings,
                };
            }
        }
    }
    let matched = intersect_sorted(lists);
    let mut hits = Vec::new();
    let mut total = 0usize;
    for doc_id in matched {
        if let Some(ref mask) = live_mask {
            if !mask.get(doc_id as usize).copied().unwrap_or(false) {
                continue;
            }
        }
        let Some(entry) = built.catalog.entries.get(doc_id as usize) else {
            continue;
        };
        if !matches_prefix(&entry.key, key_prefix) {
            continue;
        }
        total += 1;
        if hits.len() < limit {
            hits.push(entry.to_hit(None));
        }
    }
    SearchResult {
        snapshot: built.catalog.token(),
        terms: query.terms.clone(),
        total,
        results: hits,
        warnings,
    }
}

fn query_on_disk(
    store_dir: &Path,
    catalog: &CatalogData,
    dict: &[DictEntry],
    query: &ParsedQuery,
    key_prefix: &str,
    limit: usize,
    opts: SearchOptions,
) -> std::io::Result<SearchResult> {
    let dir = index_dir_path(store_dir);
    let live_mask = if opts.live_only {
        let state_bytes = fs::read(dir.join(STATE_FILE))?;
        let state = decode_state(&state_bytes)
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid state index"))?;
        Some(build_live_mask(&catalog.entries, &state))
    } else {
        None
    };
    let mut post_file = File::open(dir.join(POSTINGS_FILE))?;
    query_on_disk_file(
        &mut post_file,
        catalog,
        dict,
        query,
        key_prefix,
        limit,
        opts.rank,
        live_mask.as_deref(),
        None,
    )
}

fn read_checked_postings(
    post_file: &mut File,
    catalog: &CatalogData,
    dict: &[DictEntry],
    term: &[u8],
) -> std::io::Result<Option<Vec<Posting>>> {
    let Ok(idx) = dict.binary_search_by(|e| e.term.as_slice().cmp(term)) else {
        return Ok(None);
    };
    let list = read_posting_list(post_file, &dict[idx])?;
    for &(doc_id, _) in &list {
        if (doc_id as usize) >= catalog.entries.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "posting doc_id out of bounds",
            ));
        }
    }
    Ok(Some(list))
}

#[allow(clippy::too_many_arguments)]
fn query_on_disk_file(
    post_file: &mut File,
    catalog: &CatalogData,
    dict: &[DictEntry],
    query: &ParsedQuery,
    key_prefix: &str,
    limit: usize,
    rank: RankMode,
    live_mask: Option<&[bool]>,
    precomputed_stats: Option<CorpusStats>,
) -> std::io::Result<SearchResult> {
    if rank == RankMode::Bm25 {
        let mut group_postings = Vec::with_capacity(query.groups.len());
        for g in &query.groups {
            let exact = read_checked_postings(post_file, catalog, dict, &g.exact)?.unwrap_or_default();
            let mut derived = Vec::new();
            for dterm in &g.derived {
                if let Some(list) = read_checked_postings(post_file, catalog, dict, dterm)? {
                    derived.push(list);
                }
            }
            if !exact.is_empty() || !derived.is_empty() {
                group_postings.push(GroupPostings { exact, derived });
            }
        }
        let (total, results) = score_bm25_groups(
            &catalog.entries,
            &group_postings,
            key_prefix,
            limit,
            live_mask,
            precomputed_stats,
        );
        return Ok(SearchResult {
            snapshot: catalog.token(),
            terms: query.terms.clone(),
            total,
            results,
            warnings: Vec::new(),
        });
    }
    let mut lists = Vec::with_capacity(query.terms.len());
    for term in &query.terms {
        let Ok(idx) = dict.binary_search_by(|e| e.term.as_slice().cmp(term.as_bytes())) else {
            return Ok(SearchResult {
                snapshot: catalog.token(),
                terms: query.terms.clone(),
                total: 0,
                results: Vec::new(),
                warnings: Vec::new(),
            });
        };
        let raw_list = read_posting_list(post_file, &dict[idx])?;
        lists.push(raw_list.into_iter().map(|(doc_id, _)| doc_id).collect());
    }
    let matched = intersect_sorted(lists);
    let mut hits = Vec::new();
    let mut total = 0usize;
    for doc_id in matched {
        let Some(entry) = catalog.entries.get(doc_id as usize) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "posting doc_id out of bounds",
            ));
        };
        if let Some(mask) = live_mask {
            if !mask.get(doc_id as usize).copied().unwrap_or(false) {
                continue;
            }
        }
        if !matches_prefix(&entry.key, key_prefix) {
            continue;
        }
        total += 1;
        if hits.len() < limit {
            hits.push(entry.to_hit(None));
        }
    }
    Ok(SearchResult {
        snapshot: catalog.token(),
        terms: query.terms.clone(),
        total,
        results: hits,
        warnings: Vec::new(),
    })
}

fn search_at_pinned_snapshot(
    node: &Node,
    pin: &SnapshotPin<'_>,
    query: &ParsedQuery,
    key_prefix: &str,
    limit: usize,
    opts: SearchOptions,
) -> Result<SearchResult> {
    let mut streams = BTreeMap::<String, Vec<(CatalogEntry, TermFreqs)>>::new();
    let mut state = StateIndex::default();
    let term_bytes: Vec<&[u8]> = query.terms.iter().map(String::as_bytes).collect();
    let wanted_bm25: BTreeSet<&[u8]> = if opts.rank == RankMode::Bm25 {
        query
            .groups
            .iter()
            .flat_map(|g| std::iter::once(g.exact.as_slice()).chain(g.derived.iter().map(Vec::as_slice)))
            .collect()
    } else {
        BTreeSet::new()
    };

    let snapshot = visit_snapshot(node, Some(pin), |record, version, path, bytes| {
        if opts.live_only {
            let meta = extract_meta(bytes);
            state.push(StateEntry {
                offset: record.offset,
                order: version.order,
                key: record.key.clone(),
                revision_id: version.id.clone(),
                sha256: version.sha256.clone(),
                repo_path: path.into(),
                parent_offset: meta.parent_offset,
                state_key: meta.state_key,
                supersedes_offset: meta.supersedes_offset,
                tags: meta.tags,
                summary: meta.summary,
                superseded_at: None,
            });
        }
        let candidates = streams.entry(record.key.clone()).or_default();
        if let Some((current, _)) = candidates.first() {
            match version.order.cmp(&current.order) {
                std::cmp::Ordering::Less => return,
                std::cmp::Ordering::Greater => candidates.clear(),
                std::cmp::Ordering::Equal => {}
            }
        }
        let mut counts = TermFreqs::new();
        let mut doc_len = 0u32;
        if opts.rank == RankMode::Bm25 {
            text_terms(bytes, |raw, exact| {
                doc_len = doc_len.saturating_add(1);
                if wanted_bm25.contains(exact.as_slice()) {
                    *counts.entry(exact.clone()).or_insert(0) += 1;
                }
                for derived in expand_raw_token(raw, &exact) {
                    if let Some(dkey) = derived_key(&derived) {
                        if wanted_bm25.contains(dkey.as_slice()) {
                            *counts.entry(dkey).or_insert(0) += 1;
                        }
                    }
                }
            });
        } else {
            tokenize(bytes, |t| {
                doc_len = doc_len.saturating_add(1);
                if term_bytes.contains(&t) {
                    *counts.entry(t.to_vec()).or_insert(0) += 1;
                }
            });
        }
        candidates.push((
            CatalogEntry {
                offset: record.offset,
                order: version.order,
                key: record.key.clone(),
                revision_id: version.id,
                sha256: version.sha256,
                repo_path: path.into(),
                doc_len,
                parent_offset: None,
                state_key: None,
                supersedes_offset: None,
                tags: Vec::new(),
                summary: String::new(),
            },
            counts,
        ));
    })?;

    if opts.rank == RankMode::Bm25 {
        let mut entries = Vec::new();
        let mut group_postings: Vec<GroupPostings> = query
            .groups
            .iter()
            .map(|g| GroupPostings {
                exact: Vec::new(),
                derived: vec![Vec::new(); g.derived.len()],
            })
            .collect();
        for (_, mut candidates) in streams {
            candidates.sort_unstable_by(|a, b| a.0.revision_id.cmp(&b.0.revision_id));
            for (entry, counts) in candidates {
                if opts.live_only && !state.is_offset_live_at_head(entry.offset) {
                    continue;
                }
                let doc_id = entries.len() as u32;
                for (gidx, g) in query.groups.iter().enumerate() {
                    if let Some(&tf) = counts.get(&g.exact) {
                        group_postings[gidx].exact.push((doc_id, tf));
                    }
                    for (didx, dterm) in g.derived.iter().enumerate() {
                        if let Some(&tf) = counts.get(dterm) {
                            group_postings[gidx].derived[didx].push((doc_id, tf));
                        }
                    }
                }
                entries.push(entry);
            }
        }
        let (total, results) = score_bm25_groups(&entries, &group_postings, key_prefix, limit, None, None);
        return Ok(SearchResult {
            snapshot,
            terms: query.terms.clone(),
            total,
            results,
            warnings: vec!["full-scan"],
        });
    }

    let mut hits = Vec::new();
    let mut total = 0usize;
    for (key, mut candidates) in streams {
        if !matches_prefix(&key, key_prefix) {
            continue;
        }
        candidates.sort_unstable_by(|a, b| a.0.revision_id.cmp(&b.0.revision_id));
        for (entry, counts) in candidates {
            if opts.live_only && !state.is_offset_live_at_head(entry.offset) {
                continue;
            }
            if term_bytes.iter().all(|t| counts.get(*t).copied().unwrap_or(0) > 0) {
                total += 1;
                if hits.len() < limit {
                    hits.push(entry.to_hit(None));
                }
            }
        }
    }
    Ok(SearchResult {
        snapshot,
        terms: query.terms.clone(),
        total,
        results: hits,
        warnings: vec!["full-scan"],
    })
}

/// Search current versions for all query terms (AND). Rebuilds or catches up the
/// persistent index first; falls back to full scan if the index cannot be written.
pub fn search(
    node: &Node,
    store_dir: &Path,
    raw_terms: &[&str],
    pin: Option<&SnapshotPin<'_>>,
    key_prefix: &str,
    limit: usize,
) -> Result<SearchResult> {
    search_with_options(
        node,
        store_dir,
        raw_terms,
        pin,
        key_prefix,
        limit,
        SearchOptions {
            rank: RankMode::Exact,
            live_only: false,
        },
    )
}

/// Search current versions using either `RankMode::Exact` (AND, key-byte order) or
/// `RankMode::Bm25` (Okapi BM25 over matching query terms, score-descending order).
pub fn search_ranked(
    node: &Node,
    store_dir: &Path,
    raw_terms: &[&str],
    pin: Option<&SnapshotPin<'_>>,
    key_prefix: &str,
    limit: usize,
    rank: RankMode,
) -> Result<SearchResult> {
    search_with_options(
        node,
        store_dir,
        raw_terms,
        pin,
        key_prefix,
        limit,
        SearchOptions { rank, live_only: false },
    )
}

/// Search current versions with explicit [`SearchOptions`] (ranking mode and `state.bin` live-only masking).
pub fn search_with_options(
    node: &Node,
    store_dir: &Path,
    raw_terms: &[&str],
    pin: Option<&SnapshotPin<'_>>,
    key_prefix: &str,
    limit: usize,
    opts: SearchOptions,
) -> Result<SearchResult> {
    let terms = parse_query_terms(raw_terms)?;
    let groups = if opts.rank == RankMode::Bm25 {
        build_query_groups(raw_terms)
    } else {
        Vec::new()
    };
    let query = ParsedQuery { terms, groups };
    ensure_segment_filters(store_dir);

    if let Some(pin) = pin {
        // If a verified index on disk already matches the requested snapshot, use it.
        if let LoadedState::Current(catalog, dict) = load_verified_index(node, store_dir)? {
            if catalog.snapshot_count == pin.count && sha256::hex(&catalog.snapshot_chain) == pin.hash {
                if let Ok(result) = query_on_disk(store_dir, &catalog, &dict, &query, key_prefix, limit, opts) {
                    return Ok(result);
                }
            }
        }
        return search_at_pinned_snapshot(node, pin, &query, key_prefix, limit, opts);
    }

    match load_verified_index(node, store_dir)? {
        LoadedState::Current(catalog, dict) => {
            if let Ok(result) = query_on_disk(store_dir, &catalog, &dict, &query, key_prefix, limit, opts) {
                return Ok(result);
            }
            let built = build_full_index(node, store_dir)?;
            let warnings = match write_index_dir(store_dir, &built) {
                Ok(_) => Vec::new(),
                Err(_) => vec!["full-scan", "index-not-written"],
            };
            Ok(query_in_memory(&built, &query, key_prefix, limit, opts, warnings))
        }
        LoadedState::Behind(old_catalog, old_dict) => {
            let built = match catch_up_index(node, store_dir, old_catalog, &old_dict)? {
                Some(b) => b,
                None => build_full_index(node, store_dir)?,
            };
            let warnings = match write_index_dir(store_dir, &built) {
                Ok(_) => Vec::new(),
                Err(_) => vec!["full-scan", "index-not-written"],
            };
            Ok(query_in_memory(&built, &query, key_prefix, limit, opts, warnings))
        }
        LoadedState::Invalid => {
            let built = build_full_index(node, store_dir)?;
            let warnings = match write_index_dir(store_dir, &built) {
                Ok(_) => Vec::new(),
                Err(_) => vec!["full-scan", "index-not-written"],
            };
            Ok(query_in_memory(&built, &query, key_prefix, limit, opts, warnings))
        }
    }
}

/// Reusable in-process reader that verifies `MANIFEST` and index files once per snapshot and
/// re-verifies whenever the snapshot advances, `MANIFEST` changes, or any index file is replaced
/// or tampered on disk.
///
/// The one-shot [`search`] and [`search_ranked`] functions remain unchanged for CLI use.
pub struct IndexReader {
    store_dir: PathBuf,
    cached: Option<CachedIndex>,
    verifications: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    mtime: i64,
    #[cfg(unix)]
    mtime_nsec: i64,
    #[cfg(unix)]
    ctime: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
    #[cfg(not(unix))]
    modified: Option<std::time::SystemTime>,
    edges: [u8; 32],
}

impl FileStamp {
    fn of_path(path: &Path) -> std::io::Result<Self> {
        let mut file = File::open(path)?;
        let meta = file.metadata()?;
        let len = meta.len();
        let mut edges = [0u8; 32];
        let head_len = (len as usize).min(16);
        if head_len > 0 {
            file.read_exact(&mut edges[..head_len])?;
        }
        if len > 16 {
            let tail_len = ((len - 16) as usize).min(16);
            file.seek(SeekFrom::Start(len - tail_len as u64))?;
            file.read_exact(&mut edges[16..16 + tail_len])?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(Self {
                len,
                dev: meta.dev(),
                ino: meta.ino(),
                mtime: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
                ctime: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
                edges,
            })
        }
        #[cfg(not(unix))]
        {
            Ok(Self {
                len,
                modified: meta.modified().ok(),
                edges,
            })
        }
    }
}

struct DiskStamps {
    manifest_bytes: Vec<u8>,
    manifest_stamp: FileStamp,
    catalog_stamp: FileStamp,
    dict_stamp: FileStamp,
    postings_stamp: FileStamp,
    state_stamp: FileStamp,
    postings_file: File,
}

struct CachedIndex {
    manifest_bytes: Vec<u8>,
    manifest_stamp: FileStamp,
    catalog_stamp: FileStamp,
    dict_stamp: FileStamp,
    postings_stamp: FileStamp,
    state_stamp: FileStamp,
    catalog: CatalogData,
    dict: Vec<DictEntry>,
    postings_file: File,
    live_mask: Vec<bool>,
    all_stats: CorpusStats,
    live_stats: CorpusStats,
}

impl IndexReader {
    /// Create a reusable index reader bound to `store_dir`.
    pub fn new(store_dir: impl Into<PathBuf>) -> Self {
        Self {
            store_dir: store_dir.into(),
            cached: None,
            verifications: 0,
        }
    }

    /// Snapshot token of the currently cached verified index, if any.
    pub fn verified_snapshot(&self) -> Option<String> {
        self.cached.as_ref().map(|c| c.catalog.token())
    }

    /// Number of full manifest/SHA-256 verifications performed by this reader.
    pub fn verification_count(&self) -> u64 {
        self.verifications
    }

    /// Exact conjunctive (AND) search reusing the verified index for the current snapshot.
    pub fn search(
        &mut self,
        node: &Node,
        raw_terms: &[&str],
        pin: Option<&SnapshotPin<'_>>,
        key_prefix: &str,
        limit: usize,
    ) -> Result<SearchResult> {
        self.search_with_options(
            node,
            raw_terms,
            pin,
            key_prefix,
            limit,
            SearchOptions {
                rank: RankMode::Exact,
                live_only: false,
            },
        )
    }

    /// Search using either `RankMode::Exact` or `RankMode::Bm25`, reusing the verified index
    /// while the manifest identity, index file stamps, and log head remain unchanged.
    pub fn search_ranked(
        &mut self,
        node: &Node,
        raw_terms: &[&str],
        pin: Option<&SnapshotPin<'_>>,
        key_prefix: &str,
        limit: usize,
        rank: RankMode,
    ) -> Result<SearchResult> {
        self.search_with_options(
            node,
            raw_terms,
            pin,
            key_prefix,
            limit,
            SearchOptions { rank, live_only: false },
        )
    }

    /// Search with explicit [`SearchOptions`] (ranking mode and `state.bin` live-only masking),
    /// reusing the verified index and precomputed live mask while the snapshot and index files remain unchanged.
    pub fn search_with_options(
        &mut self,
        node: &Node,
        raw_terms: &[&str],
        pin: Option<&SnapshotPin<'_>>,
        key_prefix: &str,
        limit: usize,
        opts: SearchOptions,
    ) -> Result<SearchResult> {
        let terms = parse_query_terms(raw_terms)?;
        let groups = if opts.rank == RankMode::Bm25 {
            build_query_groups(raw_terms)
        } else {
            Vec::new()
        };
        let query = ParsedQuery { terms, groups };

        if let Some(pin) = pin {
            if self.cache_matches_disk() {
                if let Some(cached) = self.cached.as_mut() {
                    let pin_matches = cached.catalog.snapshot_count == pin.count
                        && sha256::hex(&cached.catalog.snapshot_chain) == pin.hash;
                    if pin_matches {
                        let (mask, stats) = if opts.live_only {
                            (Some(cached.live_mask.as_slice()), Some(cached.live_stats))
                        } else {
                            (None, Some(cached.all_stats))
                        };
                        if let Ok(result) = query_on_disk_file(
                            &mut cached.postings_file,
                            &cached.catalog,
                            &cached.dict,
                            &query,
                            key_prefix,
                            limit,
                            opts.rank,
                            mask,
                            stats,
                        ) {
                            return Ok(result);
                        }
                    }
                }
            }
            let before = self.read_disk_stamps();
            self.verifications += 1;
            if let LoadedState::Current(catalog, dict) = load_verified_index(node, &self.store_dir)? {
                let matches_pin =
                    catalog.snapshot_count == pin.count && sha256::hex(&catalog.snapshot_chain) == pin.hash;
                self.capture_verified_cache(before, catalog, dict);
                if matches_pin {
                    if let Some(cached) = self.cached.as_mut() {
                        let (mask, stats) = if opts.live_only {
                            (Some(cached.live_mask.as_slice()), Some(cached.live_stats))
                        } else {
                            (None, Some(cached.all_stats))
                        };
                        if let Ok(result) = query_on_disk_file(
                            &mut cached.postings_file,
                            &cached.catalog,
                            &cached.dict,
                            &query,
                            key_prefix,
                            limit,
                            opts.rank,
                            mask,
                            stats,
                        ) {
                            return Ok(result);
                        }
                    }
                }
            } else {
                self.cached = None;
            }
            return search_at_pinned_snapshot(node, pin, &query, key_prefix, limit, opts);
        }

        if self.cache_is_current(node)? {
            if let Some(cached) = self.cached.as_mut() {
                let (mask, stats) = if opts.live_only {
                    (Some(cached.live_mask.as_slice()), Some(cached.live_stats))
                } else {
                    (None, Some(cached.all_stats))
                };
                if let Ok(result) = query_on_disk_file(
                    &mut cached.postings_file,
                    &cached.catalog,
                    &cached.dict,
                    &query,
                    key_prefix,
                    limit,
                    opts.rank,
                    mask,
                    stats,
                ) {
                    return Ok(result);
                }
            }
        }

        self.cached = None;
        let before = self.read_disk_stamps();
        self.verifications += 1;
        ensure_segment_filters(&self.store_dir);

        match load_verified_index(node, &self.store_dir)? {
            LoadedState::Current(catalog, dict) => {
                self.capture_verified_cache(before, catalog, dict);
                if let Some(cached) = self.cached.as_mut() {
                    let (mask, stats) = if opts.live_only {
                        (Some(cached.live_mask.as_slice()), Some(cached.live_stats))
                    } else {
                        (None, Some(cached.all_stats))
                    };
                    if let Ok(result) = query_on_disk_file(
                        &mut cached.postings_file,
                        &cached.catalog,
                        &cached.dict,
                        &query,
                        key_prefix,
                        limit,
                        opts.rank,
                        mask,
                        stats,
                    ) {
                        return Ok(result);
                    }
                }
                self.cached = None;
                self.rebuild_and_query(node, &query, key_prefix, limit, opts)
            }
            LoadedState::Behind(old_catalog, old_dict) => {
                let built = match catch_up_index(node, &self.store_dir, old_catalog, &old_dict)? {
                    Some(b) => b,
                    None => build_full_index(node, &self.store_dir)?,
                };
                self.write_cache_and_query(node, built, &query, key_prefix, limit, opts)
            }
            LoadedState::Invalid => self.rebuild_and_query(node, &query, key_prefix, limit, opts),
        }
    }

    /// Execute `1..=MAX_MULTI_QUERIES` caller-supplied query phrasings against the same
    /// snapshot and fuse the per-phrasing rankings via Reciprocal Rank Fusion (`k = 60`).
    ///
    /// Each phrasing must be non-empty, at most [`MAX_QUERY_PHRASING_BYTES`] bytes, and
    /// tokenize into at least one valid search term. Each phrasing evaluates up to
    /// `max(RRF_CANDIDATE_DEPTH, limit)` top hits (`RRF_CANDIDATE_DEPTH = 200`), so for
    /// all display limits `<= 200` the fused ranking, scores, and `total` (the unique
    /// fused candidate-pool count) are invariant to `limit`. When `pin` is `None`, the
    /// snapshot returned by the first phrasing pins all remaining phrasings so concurrent
    /// writers cannot split a multi-query fusion across snapshots.
    pub fn search_multi_query_rrf(
        &mut self,
        node: &Node,
        queries: &[&str],
        pin: Option<&SnapshotPin<'_>>,
        key_prefix: &str,
        limit: usize,
        opts: SearchOptions,
    ) -> Result<SearchResult> {
        if queries.is_empty() || queries.len() > MAX_MULTI_QUERIES {
            return Err(invalid("queries count must be in 1..=8"));
        }
        let mut all_terms = BTreeSet::new();
        for &q in queries {
            if q.len() > MAX_QUERY_PHRASING_BYTES {
                return Err(invalid("query phrasing exceeds 1024 bytes"));
            }
            for term in parse_query_terms(&[q])? {
                all_terms.insert(term);
            }
        }

        let per_query_limit = RRF_CANDIDATE_DEPTH.max(limit);

        struct RrfAccum {
            hit: SearchHit,
            rrf_score: f64,
            best_single_score: f64,
        }

        let mut fused = BTreeMap::<(String, String), RrfAccum>::new();
        let mut warnings = Vec::<&'static str>::new();
        let mut snapshot = String::new();

        for (idx, &q) in queries.iter().enumerate() {
            let res = if idx == 0 {
                self.search_with_options(node, &[q], pin, key_prefix, per_query_limit, opts)?
            } else if let Some(explicit_pin) = pin {
                self.search_with_options(node, &[q], Some(explicit_pin), key_prefix, per_query_limit, opts)?
            } else {
                let auto_pin = SnapshotPin::parse(&snapshot)?;
                self.search_with_options(node, &[q], Some(&auto_pin), key_prefix, per_query_limit, opts)?
            };

            if idx == 0 {
                snapshot = res.snapshot;
            }
            for w in res.warnings {
                if !warnings.contains(&w) {
                    warnings.push(w);
                }
            }
            for (rank_0, hit) in res.results.into_iter().enumerate() {
                let contrib = 1.0 / (RRF_K + (rank_0 + 1) as f64);
                let single = hit.score.unwrap_or(0.0);
                let doc_key = (hit.key.clone(), hit.revision_id.clone());
                fused
                    .entry(doc_key)
                    .and_modify(|acc| {
                        acc.rrf_score += contrib;
                        if single > acc.best_single_score {
                            acc.best_single_score = single;
                        }
                    })
                    .or_insert(RrfAccum {
                        hit,
                        rrf_score: contrib,
                        best_single_score: single,
                    });
            }
        }

        let mut ranked: Vec<RrfAccum> = fused.into_values().collect();
        ranked.sort_by(|a, b| {
            b.rrf_score
                .total_cmp(&a.rrf_score)
                .then_with(|| b.best_single_score.total_cmp(&a.best_single_score))
                .then_with(|| a.hit.key.cmp(&b.hit.key))
                .then_with(|| a.hit.revision_id.cmp(&b.hit.revision_id))
        });

        let total = ranked.len();
        ranked.truncate(limit);
        let results = ranked
            .into_iter()
            .map(|mut acc| {
                acc.hit.score = Some((acc.rrf_score * 1_000_000.0).round() / 1_000_000.0);
                acc.hit
            })
            .collect();

        Ok(SearchResult {
            snapshot,
            terms: all_terms.into_iter().collect(),
            total,
            results,
            warnings,
        })
    }

    fn read_disk_stamps(&self) -> Option<DiskStamps> {
        let dir = index_dir_path(&self.store_dir);
        let manifest_stamp = FileStamp::of_path(&dir.join(MANIFEST_FILE)).ok()?;
        let manifest_bytes = fs::read(dir.join(MANIFEST_FILE)).ok()?;
        let catalog_stamp = FileStamp::of_path(&dir.join(CATALOG_FILE)).ok()?;
        let dict_stamp = FileStamp::of_path(&dir.join(DICT_FILE)).ok()?;
        let postings_stamp = FileStamp::of_path(&dir.join(POSTINGS_FILE)).ok()?;
        let state_stamp = FileStamp::of_path(&dir.join(STATE_FILE)).ok()?;
        let postings_file = File::open(dir.join(POSTINGS_FILE)).ok()?;
        // Confirm postings.bin did not rotate between stamping and opening.
        let opened_stamp = FileStamp::of_path(&dir.join(POSTINGS_FILE)).ok()?;
        if opened_stamp != postings_stamp {
            return None;
        }
        Some(DiskStamps {
            manifest_bytes,
            manifest_stamp,
            catalog_stamp,
            dict_stamp,
            postings_stamp,
            state_stamp,
            postings_file,
        })
    }

    fn cache_matches_disk(&self) -> bool {
        let Some(cached) = self.cached.as_ref() else {
            return false;
        };
        let dir = index_dir_path(&self.store_dir);
        let Ok(manifest_stamp) = FileStamp::of_path(&dir.join(MANIFEST_FILE)) else {
            return false;
        };
        if manifest_stamp != cached.manifest_stamp {
            return false;
        }
        let Ok(manifest_bytes) = fs::read(dir.join(MANIFEST_FILE)) else {
            return false;
        };
        if manifest_bytes != cached.manifest_bytes {
            return false;
        }
        let Ok(catalog_stamp) = FileStamp::of_path(&dir.join(CATALOG_FILE)) else {
            return false;
        };
        let Ok(dict_stamp) = FileStamp::of_path(&dir.join(DICT_FILE)) else {
            return false;
        };
        let Ok(postings_stamp) = FileStamp::of_path(&dir.join(POSTINGS_FILE)) else {
            return false;
        };
        let Ok(state_stamp) = FileStamp::of_path(&dir.join(STATE_FILE)) else {
            return false;
        };
        catalog_stamp == cached.catalog_stamp
            && dict_stamp == cached.dict_stamp
            && postings_stamp == cached.postings_stamp
            && state_stamp == cached.state_stamp
    }

    fn cache_is_current(&self, node: &Node) -> Result<bool> {
        if !self.cache_matches_disk() {
            return Ok(false);
        }
        let Some(cached) = self.cached.as_ref() else {
            return Ok(false);
        };
        let partition = Partition::new(TOPIC, 0);
        let context = Context::background();
        match node.read(&context, &partition, cached.catalog.snapshot_count as i64, false) {
            Ok(_) => Ok(false),
            Err(e) if e.is(Kind::Empty) => Ok(true),
            Err(e) => Err(e),
        }
    }

    fn capture_verified_cache(&mut self, before: Option<DiskStamps>, catalog: CatalogData, dict: Vec<DictEntry>) {
        let Some(before) = before else {
            self.cached = None;
            return;
        };
        let state_path = index_dir_path(&self.store_dir).join(STATE_FILE);
        let Some(state) = fs::read(state_path).ok().and_then(|b| decode_state(&b)) else {
            self.cached = None;
            return;
        };
        let Some(after) = self.read_disk_stamps() else {
            self.cached = None;
            return;
        };
        if after.manifest_bytes != before.manifest_bytes
            || after.manifest_stamp != before.manifest_stamp
            || after.catalog_stamp != before.catalog_stamp
            || after.dict_stamp != before.dict_stamp
            || after.postings_stamp != before.postings_stamp
            || after.state_stamp != before.state_stamp
        {
            self.cached = None;
            return;
        }
        let live_mask = build_live_mask(&catalog.entries, &state);
        let all_stats = compute_corpus_stats(&catalog.entries, None);
        let live_stats = compute_corpus_stats(&catalog.entries, Some(&live_mask));
        self.cached = Some(CachedIndex {
            manifest_bytes: before.manifest_bytes,
            manifest_stamp: before.manifest_stamp,
            catalog_stamp: before.catalog_stamp,
            dict_stamp: before.dict_stamp,
            postings_stamp: before.postings_stamp,
            state_stamp: before.state_stamp,
            catalog,
            dict,
            postings_file: before.postings_file,
            live_mask,
            all_stats,
            live_stats,
        });
    }

    fn rebuild_and_query(
        &mut self,
        node: &Node,
        query: &ParsedQuery,
        key_prefix: &str,
        limit: usize,
        opts: SearchOptions,
    ) -> Result<SearchResult> {
        let built = build_full_index(node, &self.store_dir)?;
        self.write_cache_and_query(node, built, query, key_prefix, limit, opts)
    }

    fn write_cache_and_query(
        &mut self,
        node: &Node,
        built: BuiltIndex,
        query: &ParsedQuery,
        key_prefix: &str,
        limit: usize,
        opts: SearchOptions,
    ) -> Result<SearchResult> {
        let warnings = match write_index_dir(&self.store_dir, &built) {
            Ok(_) => {
                let before = self.read_disk_stamps();
                if let Ok(LoadedState::Current(catalog, dict)) = load_verified_index(node, &self.store_dir) {
                    self.capture_verified_cache(before, catalog, dict);
                }
                Vec::new()
            }
            Err(_) => vec!["full-scan", "index-not-written"],
        };
        Ok(query_in_memory(&built, query, key_prefix, limit, opts, warnings))
    }
}

/// Build a fresh persistent index from the authoritative log and atomically replace any existing one.
pub fn reindex(node: &Node, store_dir: &Path) -> Result<ReindexStats> {
    let start = Instant::now();
    let dir = index_dir_path(store_dir);
    let built = build_full_index(node, store_dir)?;
    let bytes = write_index_dir(store_dir, &built).map_err(|e| Error::other(format!("{}: {e}", dir.display())))?;
    ensure_segment_filters(store_dir);
    Ok(ReindexStats {
        snapshot: built.catalog.token(),
        documents: built.catalog.entries.len(),
        terms: built.postings.len(),
        bytes,
        ms: start.elapsed().as_millis() as u64,
    })
}

pub(crate) fn sync_state_index(node: &Node, store_dir: &Path) -> Result<(String, StateIndex, Vec<&'static str>)> {
    match load_verified_index(node, store_dir)? {
        LoadedState::Current(catalog, _) => {
            if let Some(state) = fs::read(index_dir_path(store_dir).join(STATE_FILE))
                .ok()
                .and_then(|b| decode_state(&b))
            {
                return Ok((catalog.token(), state, Vec::new()));
            }
            let built = build_full_index(node, store_dir)?;
            let warnings = match write_index_dir(store_dir, &built) {
                Ok(_) => Vec::new(),
                Err(_) => vec!["full-scan", "index-not-written"],
            };
            Ok((built.catalog.token(), built.state, warnings))
        }
        LoadedState::Behind(old_catalog, old_dict) => {
            let built = match catch_up_index(node, store_dir, old_catalog, &old_dict)? {
                Some(b) => b,
                None => build_full_index(node, store_dir)?,
            };
            let warnings = match write_index_dir(store_dir, &built) {
                Ok(_) => Vec::new(),
                Err(_) => vec!["full-scan", "index-not-written"],
            };
            Ok((built.catalog.token(), built.state, warnings))
        }
        LoadedState::Invalid => {
            let built = build_full_index(node, store_dir)?;
            let warnings = match write_index_dir(store_dir, &built) {
                Ok(_) => Vec::new(),
                Err(_) => vec!["full-scan", "index-not-written"],
            };
            Ok((built.catalog.token(), built.state, warnings))
        }
    }
}

fn sync_catalog_and_tags(node: &Node, store_dir: &Path) -> Result<(CatalogData, TagIndex, Vec<&'static str>)> {
    match load_verified_index(node, store_dir)? {
        LoadedState::Current(catalog, _) => {
            if let Some(tags) = fs::read(index_dir_path(store_dir).join(TAGS_FILE))
                .ok()
                .and_then(|b| decode_tags(&b))
            {
                return Ok((catalog, tags, Vec::new()));
            }
            let built = build_full_index(node, store_dir)?;
            let warnings = match write_index_dir(store_dir, &built) {
                Ok(_) => Vec::new(),
                Err(_) => vec!["full-scan", "index-not-written"],
            };
            Ok((built.catalog, built.tags, warnings))
        }
        LoadedState::Behind(old_catalog, old_dict) => {
            let built = match catch_up_index(node, store_dir, old_catalog, &old_dict)? {
                Some(b) => b,
                None => build_full_index(node, store_dir)?,
            };
            let warnings = match write_index_dir(store_dir, &built) {
                Ok(_) => Vec::new(),
                Err(_) => vec!["full-scan", "index-not-written"],
            };
            Ok((built.catalog, built.tags, warnings))
        }
        LoadedState::Invalid => {
            let built = build_full_index(node, store_dir)?;
            let warnings = match write_index_dir(store_dir, &built) {
                Ok(_) => Vec::new(),
                Err(_) => vec!["full-scan", "index-not-written"],
            };
            Ok((built.catalog, built.tags, warnings))
        }
    }
}

fn matching_tag_entries<'a>(
    catalog: &'a CatalogData,
    tag_map: &BTreeMap<String, Vec<u32>>,
    tags: &[String],
    from_offset: Option<u64>,
    to_offset: Option<u64>,
) -> Vec<&'a CatalogEntry> {
    let in_range = |entry: &CatalogEntry| {
        let off = entry.offset as u64;
        from_offset.is_none_or(|lo| off >= lo) && to_offset.is_none_or(|hi| off <= hi)
    };
    let mut rows: Vec<&CatalogEntry> = if tags.is_empty() {
        catalog.entries.iter().filter(|e| in_range(e)).collect()
    } else {
        let mut lists = Vec::with_capacity(tags.len());
        for tag in tags {
            let Some(ids) = tag_map.get(tag) else {
                return Vec::new();
            };
            lists.push(ids.clone());
        }
        intersect_sorted(lists)
            .into_iter()
            .filter_map(|id| catalog.entries.get(id as usize))
            .filter(|e| in_range(e))
            .collect()
    };
    rows.sort_unstable_by_key(|e| e.offset);
    rows
}

const PROBE_HISTOGRAM_TOP: usize = 10;

fn key_prefix_two(key: &str) -> String {
    let mut parts = key.splitn(3, '/');
    match (parts.next(), parts.next()) {
        (Some(a), Some(b)) => format!("{a}/{b}"),
        _ => key.to_owned(),
    }
}

/// Count and histogram tag/offset-range query (zero payload reads).
pub fn probe(
    node: &Node,
    store_dir: &Path,
    raw_tags: &[&str],
    from_offset: Option<u64>,
    to_offset: Option<u64>,
) -> Result<ProbeResult> {
    if from_offset.zip(to_offset).is_some_and(|(lo, hi)| lo > hi) {
        return Err(invalid("from-offset exceeds to-offset"));
    }
    let tags = parse_query_tags(raw_tags)?;
    let (catalog, tag_map, warnings) = sync_catalog_and_tags(node, store_dir)?;
    let matched = matching_tag_entries(&catalog, &tag_map, &tags, from_offset, to_offset);
    let count = matched.len();
    let mut total_tokens = 0u64;
    let mut min_offset: Option<i64> = None;
    let mut max_offset: Option<i64> = None;
    let mut tag_counts: BTreeMap<&str, usize> = BTreeMap::new();
    let mut key_counts: BTreeMap<String, usize> = BTreeMap::new();
    for entry in &matched {
        total_tokens = total_tokens.saturating_add(u64::from(entry.doc_len));
        min_offset = Some(min_offset.map_or(entry.offset, |lo| lo.min(entry.offset)));
        max_offset = Some(max_offset.map_or(entry.offset, |hi| hi.max(entry.offset)));
        for t in &entry.tags {
            *tag_counts.entry(t.as_str()).or_insert(0) += 1;
        }
        *key_counts.entry(key_prefix_two(&entry.key)).or_insert(0) += 1;
    }
    let mut top_tags: Vec<(String, usize)> = tag_counts.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
    top_tags.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    top_tags.truncate(PROBE_HISTOGRAM_TOP);

    let mut top_keys: Vec<(String, usize)> = key_counts.into_iter().collect();
    top_keys.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    top_keys.truncate(PROBE_HISTOGRAM_TOP);

    Ok(ProbeResult {
        snapshot: catalog.token(),
        tags,
        count,
        total_tokens,
        min_offset,
        max_offset,
        top_tags,
        top_keys,
        warnings,
    })
}

/// Return compact handle rows matching all canonical tags and the optional offset range.
pub fn intersect(
    node: &Node,
    store_dir: &Path,
    raw_tags: &[&str],
    from_offset: Option<u64>,
    to_offset: Option<u64>,
    limit: usize,
) -> Result<IntersectResult> {
    if limit == 0 || limit > 10_000 {
        return Err(invalid("limit must be in 1..=10000"));
    }
    if from_offset.zip(to_offset).is_some_and(|(lo, hi)| lo > hi) {
        return Err(invalid("from-offset exceeds to-offset"));
    }
    let tags = parse_query_tags(raw_tags)?;
    let (catalog, tag_map, warnings) = sync_catalog_and_tags(node, store_dir)?;
    let matched = matching_tag_entries(&catalog, &tag_map, &tags, from_offset, to_offset);
    let total = matched.len();
    let results = matched
        .into_iter()
        .take(limit)
        .map(CatalogEntry::to_handle_row)
        .collect();
    Ok(IntersectResult {
        snapshot: catalog.token(),
        tags,
        total,
        results,
        warnings,
    })
}

/// Read the current-version catalog through the persistent index when possible,
/// returning `(view, warnings)`. `warnings` is empty when answered from the current index.
pub(crate) fn catalog_view_indexed<T>(
    node: &Node,
    store_dir: &Path,
    pin: Option<&SnapshotPin<'_>>,
    project: impl Fn(i64, &str, &[u8]) -> T,
) -> Result<(CatalogView<T>, Vec<&'static str>)> {
    let synced_catalog = if let Some(pin) = pin {
        match load_verified_index(node, store_dir)? {
            LoadedState::Current(catalog, _)
                if catalog.snapshot_count == pin.count && sha256::hex(&catalog.snapshot_chain) == pin.hash =>
            {
                Some((catalog, Vec::new()))
            }
            _ => None,
        }
    } else {
        match load_verified_index(node, store_dir)? {
            LoadedState::Current(catalog, _) => Some((catalog, Vec::new())),
            LoadedState::Behind(old_catalog, old_dict) => {
                let built = match catch_up_index(node, store_dir, old_catalog, &old_dict)? {
                    Some(b) => b,
                    None => build_full_index(node, store_dir)?,
                };
                match write_index_dir(store_dir, &built) {
                    Ok(_) => Some((built.catalog, Vec::new())),
                    Err(_) => Some((built.catalog, vec!["full-scan", "index-not-written"])),
                }
            }
            LoadedState::Invalid => {
                let built = build_full_index(node, store_dir)?;
                match write_index_dir(store_dir, &built) {
                    Ok(_) => Some((built.catalog, Vec::new())),
                    Err(_) => Some((built.catalog, vec!["full-scan", "index-not-written"])),
                }
            }
        }
    };

    let Some((catalog, warnings)) = synced_catalog else {
        let view = catalog_view_at_offset(node, pin, project)?;
        return Ok((view, vec!["full-scan"]));
    };

    let snapshot = catalog.token();
    let partition = Partition::new(TOPIC, 0);
    let context = Context::background();
    let mut streams = BTreeMap::<String, Vec<(Version, T)>>::new();
    for entry in &catalog.entries {
        let record = node.read(&context, &partition, entry.offset, false)?;
        let (id, key, hash, order) = producer_parts(&record.id).ok_or_else(|| corrupt(&record))?;
        if record.key != key || id != entry.revision_id || order != entry.order || hash != entry.sha256 {
            let view = catalog_view_at_offset(node, pin, project)?;
            return Ok((view, vec!["full-scan"]));
        }
        let (path, bytes) = checked_content(&record, hash)?;
        let version = Version {
            id: id.into(),
            order,
            sha256: hash.into(),
        };
        let projected = project(record.offset, path, bytes);
        streams.entry(record.key).or_default().push((version, projected));
    }
    for candidates in streams.values_mut() {
        candidates.sort_unstable_by(|a, b| a.0.id.cmp(&b.0.id));
    }
    Ok((CatalogView { snapshot, streams }, warnings))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect_terms(s: &str) -> Vec<String> {
        let mut out = Vec::new();
        tokenize(s.as_bytes(), |t| out.push(String::from_utf8_lossy(t).into_owned()));
        out
    }

    #[test]
    fn folds_case_and_splits_latin_and_cjk_punctuation() {
        let terms = |text: &str| {
            let mut out = Vec::new();
            tokenize(text.as_bytes(), |t| out.push(String::from_utf8_lossy(t).into_owned()));
            out
        };
        for (query, text) in [
            ("BUDGET", "budget"),
            ("école", "ÉCOLE"),
            ("año", "AÑO"),
            ("strasse", "Straße"),
            ("STRAẞE", "strasse"),
            ("cómo", "¿Cómo?"),
            ("über", "«Über»"),
            ("東京", "会議。東京、大阪"),
            ("東京", "（東京）！"),
        ] {
            let wanted = parse_query_terms(&[query]).unwrap();
            assert!(terms(text).contains(&wanted[0]), "{query} in {text}");
        }
        assert_eq!(terms("佐々木・太郎"), ["佐々木", "太郎"]);
        // The segmented indexes hold ASCII-folded terms, so their queries stay that way.
        assert_eq!(parse_ascii_query_terms(&["ÉCOLE"]).unwrap(), ["\u{c9}cole"]);
        assert_eq!(parse_ascii_query_terms(&["¿Qué"]).unwrap(), ["¿qué"]);
    }

    #[test]
    fn a_term_that_folding_lengthens_past_the_limit_is_left_out() {
        // 32 × U+0130 is 64 bytes as written and 96 folded.
        let long = "\u{130}".repeat(32);
        let mut out = Vec::new();
        tokenize(format!("{long} kept").as_bytes(), |t| out.push(t.to_vec()));
        assert_eq!(out, [b"kept".to_vec()]);
        assert!(parse_query_terms(&[&long]).is_err());
        assert_eq!(collect_doc_terms(format!("{long} kept").as_bytes()).0, 1);
    }

    #[test]
    fn tokenizes_ascii_and_unicode_separators() {
        assert_eq!(collect_terms("foo-bar"), vec!["foo", "bar"]);
        assert_eq!(collect_terms("en\u{2013}dash"), vec!["en", "dash"]);
        assert_eq!(collect_terms("\u{201c}quoted\u{201d}"), vec!["quoted"]);
        assert_eq!(collect_terms("nbsp\u{00a0}joined"), vec!["nbsp", "joined"]);
        assert_eq!(collect_terms("wide\u{3000}split"), vec!["wide", "split"]);
        assert_eq!(collect_terms("snake_case 42x"), vec!["snake_case", "42x"]);
        assert_eq!(
            collect_terms("MixedCase \u{00c9}CLAIR"),
            vec!["mixedcase", "\u{00e9}clair"]
        );
    }

    #[test]
    fn skips_overlong_document_terms_and_rejects_overlong_query_terms() {
        let a64 = "a".repeat(64);
        let b65 = "b".repeat(65);
        assert_eq!(
            collect_terms(&format!("{a64} {b65} short")),
            vec![a64.clone(), "short".into()]
        );
        assert_eq!(parse_query_terms(&[&a64]).unwrap(), vec![a64]);
        assert!(parse_query_terms(&[&b65]).is_err());
        assert!(parse_query_terms(&[""]).is_err());
        assert!(parse_query_terms(&["---"]).is_err());
    }

    fn put_doc(node: &std::sync::Arc<Node>, key: &str, body: &[u8]) {
        let digest = sha256::hex(&sha256::digest(body));
        let id = format!("{key}/a/{digest}");
        crate::PreparedPut::from_bytes(&id, &digest, body, 1, "doc.md")
            .unwrap()
            .publish(node)
            .unwrap();
    }

    pub(super) fn temp_store_dir(tag: &str) -> PathBuf {
        let base = std::env::temp_dir().join(format!(
            "dostoevsky-memory-index-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        dostoevsky_core::goos::mkdir_all(&base).unwrap();
        base
    }

    #[test]
    fn rejects_foreign_index_with_matching_first_and_last_records() {
        let dir_a = temp_store_dir("div-a");
        let dir_b = temp_store_dir("div-b");

        let node_a = crate::open(&dir_a).unwrap();
        put_doc(&node_a, "p/s/one", b"first");
        put_doc(&node_a, "p/s/two", b"alpha");
        put_doc(&node_a, "p/s/three", b"last");
        let res_a = search(&node_a, &dir_a, &["alpha"], None, "", 100).unwrap();
        assert_eq!(res_a.total, 1);
        node_a.close().unwrap();

        let node_b = crate::open(&dir_b).unwrap();
        put_doc(&node_b, "p/s/one", b"first");
        put_doc(&node_b, "p/s/two", b"beta");
        put_doc(&node_b, "p/s/three", b"last");
        let snap_b = crate::snapshot(&node_b).unwrap();

        // Copy store A's index directory into store B.
        let idx_a = index_dir_path(&dir_a);
        let idx_b = index_dir_path(&dir_b);
        dostoevsky_core::goos::mkdir_all(&idx_b).unwrap();
        for entry in fs::read_dir(&idx_a).unwrap() {
            let entry = entry.unwrap();
            fs::copy(entry.path(), idx_b.join(entry.file_name())).unwrap();
        }

        let res_beta = search(&node_b, &dir_b, &["beta"], None, "", 100).unwrap();
        assert_eq!(res_beta.snapshot, snap_b);
        assert_eq!(res_beta.total, 1);
        assert_eq!(res_beta.results[0].key, "p/s/two");

        let res_alpha = search(&node_b, &dir_b, &["alpha"], None, "", 100).unwrap();
        assert_eq!(res_alpha.snapshot, snap_b);
        assert_eq!(res_alpha.total, 0);

        node_b.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir_a);
        let _ = dostoevsky_core::goos::remove_all(&dir_b);
    }

    #[test]
    fn rebuilds_when_postings_doc_id_is_out_of_bounds() {
        let dir = temp_store_dir("oob");
        let node = crate::open(&dir).unwrap();
        put_doc(&node, "p/s/one", b"needle");
        let first = search(&node, &dir, &["needle"], None, "", 100).unwrap();
        assert_eq!(first.total, 1);

        // Corrupt postings.bin with an out-of-bounds doc_id (99) and update MANIFEST to match.
        let idx = index_dir_path(&dir);
        let mut postings = fs::read(idx.join(POSTINGS_FILE)).unwrap();
        postings[8..12].copy_from_slice(&99u32.to_le_bytes());
        fs::write(idx.join(POSTINGS_FILE), &postings).unwrap();

        let mut manifest = format!("format 1\nsnapshot {}\n", first.snapshot);
        for name in [CATALOG_FILE, DICT_FILE, POSTINGS_FILE, TAGS_FILE] {
            let bytes = fs::read(idx.join(name)).unwrap();
            manifest.push_str(&format!("sha256 {} {name}\n", sha256::hex(&sha256::digest(&bytes))));
        }
        fs::write(idx.join(MANIFEST_FILE), manifest).unwrap();

        let rebuilt = search(&node, &dir, &["needle"], None, "", 100).unwrap();
        assert_eq!(rebuilt.total, 1);
        assert_eq!(rebuilt.results[0].key, "p/s/one");

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn probes_and_intersects_canonical_tags_and_catches_up() {
        let dir = temp_store_dir("tags");
        let node = crate::open(&dir).unwrap();
        put_doc(
            &node,
            "p/s/a",
            b"---\ntags: [task:1, type:error]\nsummary: initial failure\n---\nfull trace a\n",
        );
        put_doc(
            &node,
            "p/s/b",
            b"---\nparent_offset: 0\ntags: [task:1, type:fix]\nsummary: applied fix\n---\nfull trace b\n",
        );

        let p1 = probe(&node, &dir, &["task:1"], None, None).unwrap();
        assert_eq!(p1.count, 2);
        assert!(p1.total_tokens > 0);
        assert_eq!(p1.min_offset, Some(0));
        assert_eq!(p1.max_offset, Some(1));
        assert_eq!(p1.top_tags[0], ("task:1".into(), 2));
        assert_eq!(p1.top_keys, vec![("p/s".into(), 2)]);
        assert!(p1.warnings.is_empty());

        let i1 = intersect(&node, &dir, &["task:1", "type:fix"], None, None, 10).unwrap();
        assert_eq!(i1.total, 1);
        assert_eq!(i1.results[0].offset, 1);
        assert_eq!(i1.results[0].parent_offset, Some(0));
        assert_eq!(i1.results[0].summary, "applied fix");

        // Append a third record and verify incremental catch-up updates tags.bin.
        put_doc(
            &node,
            "p/s/c",
            b"---\nparent_offset: 1\ntags: [task:1, type:error]\nsummary: regression\n---\nfull trace c\n",
        );
        let p2 = probe(&node, &dir, &["task:1", "type:error"], Some(1), Some(2)).unwrap();
        assert_eq!(p2.count, 1);
        assert_eq!(p2.min_offset, Some(2));
        assert_eq!(p2.max_offset, Some(2));
        assert!(p2.total_tokens > 0);
        assert_eq!(p2.top_keys, vec![("p/s".into(), 1)]);
        let i2 = intersect(&node, &dir, &["task:1", "type:error"], None, None, 10).unwrap();
        assert_eq!(i2.total, 2);
        assert_eq!(i2.results[0].offset, 0);
        assert_eq!(i2.results[1].offset, 2);

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn bm25_35_query_ranking_catchup_and_pinned_snapshot_parity() {
        let dir = temp_store_dir("bm25-35");
        let node = crate::open(&dir).unwrap();

        let corpus: [(&str, &str); 25] = [
            (
                "eng/id/d01",
                "SPEC-101 segmented log footer checksum crc32c specification",
            ),
            (
                "eng/id/d02",
                "commit 9a8b7c6d5e4f fixed segment rotation boundary off by one",
            ),
            (
                "eng/id/d03",
                "error ERR_CORRUPT_FRAME_42 raised when frame length exceeds limit",
            ),
            (
                "eng/id/d04",
                "config flag max_segment_bytes_64m sets sealed log threshold",
            ),
            (
                "eng/id/d05",
                "RFC-2045 base64 lossless binary payload encoding for fetch slice",
            ),
            (
                "eng/id/d06",
                "magic header DMICAT06 stores document token lengths for bm25",
            ),
            (
                "eng/id/d07",
                "magic header DMIPST02 stores doc_id and term frequency pairs",
            ),
            (
                "eng/id/d08",
                "port 19422 reserved for tls replication listener health probe",
            ),
            (
                "eng/id/d09",
                "ticket ISSUE-8841 tracks lockfile contention on shared runner",
            ),
            (
                "eng/id/d10",
                "digest deadbeef01234567 verified before atomic manifest swap",
            ),
            (
                "eng/op/d11",
                "host lock serializes concurrent rust builds on shared build server",
            ),
            (
                "eng/op/d12",
                "umask 0077 prevents world writable temp directory permission errors",
            ),
            (
                "eng/op/d13",
                "merge base calculation pins receipt base_sha to upstream main",
            ),
            (
                "eng/op/d14",
                "standing rules are never silently dropped when role manifest overflows",
            ),
            (
                "eng/op/d15",
                "causal parent_offset walk detects cycles and missing parent offsets",
            ),
            (
                "eng/op/d16",
                "bloom filter sidecars live under dot dostoevsky memory filters only",
            ),
            (
                "eng/op/d17",
                "incremental index catchup reads only new offsets after snapshot count",
            ),
            (
                "eng/op/d18",
                "point in time as_of queries evaluate history without deleting records",
            ),
            (
                "eng/op/d19",
                "compact handles avoid flooding context window with raw document bodies",
            ),
            (
                "eng/op/d20",
                "release profile benchmark measures warm query latency on one gigabyte",
            ),
            (
                "eng/mv/d21",
                "cache eviction policy alpha lru eviction eviction eviction",
            ),
            (
                "eng/mv/d22",
                "cache eviction policy beta mentions eviction once in long background note with extra filler words",
            ),
            ("eng/mv/d23", "tls certificate rotation schedule for broker listeners"),
            (
                "eng/mv/d24",
                "snapshot chain hashes offset key producer id and stored value",
            ),
            (
                "eng/mv/d25",
                "deterministic tie breaking orders equal bm25 scores by stream key",
            ),
        ];

        for (key, body) in corpus {
            put_doc(&node, key, body.as_bytes());
        }
        let snap_before_catchup = crate::snapshot(&node).unwrap();

        // 10 exact/identifier queries -> BM25 top-1 must match target.
        let exact_queries: [(&[&str], &str); 10] = [
            (&["SPEC", "101"], "eng/id/d01"),
            (&["9a8b7c6d5e4f"], "eng/id/d02"),
            (&["ERR_CORRUPT_FRAME_42"], "eng/id/d03"),
            (&["max_segment_bytes_64m"], "eng/id/d04"),
            (&["RFC", "2045"], "eng/id/d05"),
            (&["DMICAT06"], "eng/id/d06"),
            (&["DMIPST02"], "eng/id/d07"),
            (&["19422"], "eng/id/d08"),
            (&["ISSUE", "8841"], "eng/id/d09"),
            (&["deadbeef01234567"], "eng/id/d10"),
        ];
        for (terms, want) in exact_queries {
            let res = search_ranked(&node, &dir, terms, None, "", 5, RankMode::Bm25).unwrap();
            assert_eq!(res.results[0].key, want);
            assert!(res.results[0].score.unwrap() > 0.0);
        }

        // 10 multi-term operational queries -> BM25 top-1 must match target.
        let op_queries: [(&[&str], &str); 10] = [
            (&["host", "lock", "rust", "builds"], "eng/op/d11"),
            (&["umask", "0077", "permission", "errors"], "eng/op/d12"),
            (&["merge", "base", "receipt", "base_sha"], "eng/op/d13"),
            (&["standing", "rules", "role", "manifest"], "eng/op/d14"),
            (&["causal", "parent_offset", "cycles"], "eng/op/d15"),
            (&["bloom", "filter", "sidecars"], "eng/op/d16"),
            (&["incremental", "catchup", "snapshot"], "eng/op/d17"),
            (&["as_of", "history", "deleting"], "eng/op/d18"),
            (&["compact", "handles", "context", "window"], "eng/op/d19"),
            (&["release", "benchmark", "latency", "gigabyte"], "eng/op/d20"),
        ];
        for (terms, want) in op_queries {
            let res = search_ranked(&node, &dir, terms, None, "", 5, RankMode::Bm25).unwrap();
            assert_eq!(res.results[0].key, want);
        }

        // 10 partial-overlap / paraphrase queries: exact AND returns 0, BM25 recovers target in top-3.
        let partial_queries: [(&[&str], &str); 10] = [
            (&["serializes", "compilation", "builds", "runner"], "eng/op/d11"),
            (&["umask", "0077", "writable", "sandbox"], "eng/op/d12"),
            (&["receipt", "base_sha", "git", "ancestor"], "eng/op/d13"),
            (&["standing", "rules", "overflow", "refusal"], "eng/op/d14"),
            (&["parent_offset", "traversal", "loops"], "eng/op/d15"),
            (&["bloom", "sidecars", "rebuildable"], "eng/op/d16"),
            (&["catchup", "append", "offsets"], "eng/op/d17"),
            (&["as_of", "historical", "immutable"], "eng/op/d18"),
            (&["handles", "token", "budget", "window"], "eng/op/d19"),
            (&["benchmark", "warm", "p99", "latency"], "eng/op/d20"),
        ];
        for (terms, want) in partial_queries {
            let exact = search_ranked(&node, &dir, terms, None, "", 5, RankMode::Exact).unwrap();
            assert_eq!(exact.total, 0);
            let bm25 = search_ranked(&node, &dir, terms, None, "", 5, RankMode::Bm25).unwrap();
            assert!(
                bm25.results.iter().take(3).any(|h| h.key == want),
                "expected {want} in top-3 for {terms:?}, got {:?}",
                bm25.results.iter().map(|h| &h.key).collect::<Vec<_>>()
            );
            for pair in bm25.results.windows(2) {
                assert!(pair[0].score.unwrap() >= pair[1].score.unwrap());
            }
        }

        // 5 ranking, prefix, catch-up, pinned-snapshot, and rebuild parity checks (queries 31..=35).
        // Q31: higher TF + shorter doc beats lower TF + longer doc.
        let q31 = search_ranked(&node, &dir, &["cache", "eviction"], None, "", 5, RankMode::Bm25).unwrap();
        assert_eq!(q31.results[0].key, "eng/mv/d21");
        assert_eq!(q31.results[1].key, "eng/mv/d22");
        assert!(q31.results[0].score.unwrap() > q31.results[1].score.unwrap());

        // Q32: key_prefix scoping.
        let q32 = search_ranked(&node, &dir, &["magic", "header"], None, "eng/id", 5, RankMode::Bm25).unwrap();
        assert_eq!(q32.total, 2);

        // Append a 26th record to exercise incremental catch-up and pinned-snapshot BM25.
        put_doc(&node, "eng/mv/d26", b"tls certificate renewal automation");

        // Q33: catch-up finds newly appended record alongside existing record.
        let q33 = search_ranked(
            &node,
            &dir,
            &["tls", "certificate", "automation"],
            None,
            "",
            5,
            RankMode::Bm25,
        )
        .unwrap();
        assert_eq!(q33.results[0].key, "eng/mv/d26");

        // Q34: pinned snapshot before d26 matches pre-catchup results and excludes d26.
        let pin = SnapshotPin::parse(&snap_before_catchup).unwrap();
        let q34 = search_ranked(&node, &dir, &["cache", "eviction"], Some(&pin), "", 5, RankMode::Bm25).unwrap();
        assert_eq!(q34.results, q31.results);
        assert!(q34.warnings.contains(&"full-scan"));

        // Q35: deleting .dostoevsky-memory/ and rebuilding yields identical BM25 results.
        let before_wipe = search_ranked(
            &node,
            &dir,
            &["snapshot", "chain", "hashes"],
            None,
            "",
            5,
            RankMode::Bm25,
        )
        .unwrap();
        dostoevsky_core::goos::remove_all(&dir.join(".dostoevsky-memory")).unwrap();
        let after_wipe = search_ranked(
            &node,
            &dir,
            &["snapshot", "chain", "hashes"],
            None,
            "",
            5,
            RankMode::Bm25,
        )
        .unwrap();
        assert_eq!(before_wipe, after_wipe);

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn index_reader_verifies_once_per_snapshot_and_re_verifies_on_change() {
        let dir = temp_store_dir("index-reader-snap");
        let node = crate::open(&dir).unwrap();
        put_doc(&node, "eng/ir/doc1", b"alpha beta gamma");
        put_doc(&node, "eng/ir/doc2", b"alpha alpha delta");

        let mut reader = IndexReader::new(&dir);
        assert_eq!(reader.verification_count(), 0);
        assert!(reader.verified_snapshot().is_none());

        let r1 = reader
            .search_ranked(&node, &["alpha"], None, "", 10, RankMode::Bm25)
            .unwrap();
        assert_eq!(reader.verification_count(), 1);
        let snap1 = reader.verified_snapshot().expect("cached snapshot");
        assert_eq!(r1.snapshot, snap1);
        assert_eq!(r1.results[0].key, "eng/ir/doc2");

        // Subsequent queries on the same snapshot reuse the verified index without re-verifying.
        let r2 = reader.search(&node, &["alpha", "gamma"], None, "", 10).unwrap();
        let r3 = reader
            .search_ranked(&node, &["alpha", "beta"], None, "", 10, RankMode::Bm25)
            .unwrap();
        assert_eq!(reader.verification_count(), 1);
        assert_eq!(r2.results.len(), 1);
        assert_eq!(r2.results[0].key, "eng/ir/doc1");
        let oneshot = search_ranked(&node, &dir, &["alpha", "beta"], None, "", 10, RankMode::Bm25).unwrap();
        assert_eq!(r3, oneshot);

        // Appending a record advances the snapshot and forces re-verification + catch-up.
        put_doc(&node, "eng/ir/doc3", b"alpha epsilon zeta");
        let r4 = reader
            .search_ranked(&node, &["epsilon"], None, "", 10, RankMode::Bm25)
            .unwrap();
        assert_eq!(reader.verification_count(), 2);
        assert_eq!(r4.results.len(), 1);
        assert_eq!(r4.results[0].key, "eng/ir/doc3");
        let snap2 = reader.verified_snapshot().expect("updated snapshot");
        assert_ne!(snap1, snap2);

        // Repeated query on the new snapshot does not re-verify again.
        let r5 = reader.search(&node, &["epsilon"], None, "", 10).unwrap();
        assert_eq!(reader.verification_count(), 2);
        assert_eq!(r5.results[0].key, "eng/ir/doc3");

        // Pinned query matching cached snapshot reuses cache; historical pin falls back without corrupting cache.
        let current_pin = SnapshotPin::parse(&snap2).unwrap();
        let r6 = reader.search(&node, &["epsilon"], Some(&current_pin), "", 10).unwrap();
        assert_eq!(reader.verification_count(), 2);
        assert_eq!(r6.results.len(), 1);

        let old_pin = SnapshotPin::parse(&snap1).unwrap();
        let r7 = reader.search(&node, &["epsilon"], Some(&old_pin), "", 10).unwrap();
        assert_eq!(r7.total, 0);
        assert!(r7.warnings.contains(&"full-scan"));

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn index_reader_catches_replaced_and_tampered_catalog_and_postings() {
        let dir = temp_store_dir("index-reader-tamper");
        let node = crate::open(&dir).unwrap();
        put_doc(&node, "eng/tm/d1", b"quorum consensus raft leader");
        put_doc(&node, "eng/tm/d2", b"quorum quorum heartbeat timeout");

        let mut reader = IndexReader::new(&dir);
        let baseline = reader
            .search_ranked(&node, &["quorum"], None, "", 10, RankMode::Bm25)
            .unwrap();
        assert_eq!(reader.verification_count(), 1);
        assert_eq!(baseline.total, 2);

        let idx_dir = index_dir_path(&dir);

        // 1. Replace postings.bin (new inode, same byte length) with corrupted bytes.
        let post_path = idx_dir.join(POSTINGS_FILE);
        let mut post_bytes = fs::read(&post_path).unwrap();
        post_bytes[0] ^= 0xff;
        let tmp_post = idx_dir.join("postings.replace");
        fs::write(&tmp_post, &post_bytes).unwrap();
        fs::rename(&tmp_post, &post_path).unwrap();

        let after_post_replace = reader
            .search_ranked(&node, &["quorum"], None, "", 10, RankMode::Bm25)
            .unwrap();
        assert_eq!(reader.verification_count(), 2);
        assert_eq!(after_post_replace, baseline);

        // 2. Tamper postings.bin in-place (same inode, same byte length).
        let mut post_bytes2 = fs::read(&post_path).unwrap();
        let last = post_bytes2.len() - 1;
        post_bytes2[last] ^= 0x55;
        fs::write(&post_path, &post_bytes2).unwrap();

        let after_post_tamper = reader
            .search_ranked(&node, &["quorum"], None, "", 10, RankMode::Bm25)
            .unwrap();
        assert_eq!(reader.verification_count(), 3);
        assert_eq!(after_post_tamper, baseline);

        // 3. Replace catalog.bin (new inode, same byte length) with corrupted bytes.
        let cat_path = idx_dir.join(CATALOG_FILE);
        let mut cat_bytes = fs::read(&cat_path).unwrap();
        cat_bytes[0] ^= 0xff;
        let tmp_cat = idx_dir.join("catalog.replace");
        fs::write(&tmp_cat, &cat_bytes).unwrap();
        fs::rename(&tmp_cat, &cat_path).unwrap();

        let after_cat_replace = reader
            .search_ranked(&node, &["quorum"], None, "", 10, RankMode::Bm25)
            .unwrap();
        assert_eq!(reader.verification_count(), 4);
        assert_eq!(after_cat_replace, baseline);

        // 4. Tamper catalog.bin in-place (same inode, same byte length).
        let mut cat_bytes2 = fs::read(&cat_path).unwrap();
        let cat_last = cat_bytes2.len() - 1;
        cat_bytes2[cat_last] ^= 0xaa;
        fs::write(&cat_path, &cat_bytes2).unwrap();

        let after_cat_tamper = reader
            .search_ranked(&node, &["quorum"], None, "", 10, RankMode::Bm25)
            .unwrap();
        assert_eq!(reader.verification_count(), 5);
        assert_eq!(after_cat_tamper, baseline);

        // 5. After recovery, subsequent query reuses the newly verified cache without re-verifying.
        let steady = reader
            .search_ranked(&node, &["quorum"], None, "", 10, RankMode::Bm25)
            .unwrap();
        assert_eq!(reader.verification_count(), 5);
        assert_eq!(steady, baseline);

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn live_only_masks_superseded_records_with_zero_stale_leak() {
        let dir = temp_store_dir("live_only_zero_stale_leak");
        let node = crate::open(&dir).unwrap();

        // Offset 0: v1 has high term frequency for "friday" so naive BM25 would rank it above v2.
        put_doc(
            &node,
            "policy/deploy/v1",
            b"---\nstate_key: policy/deploy\n---\nfriday friday friday deploy window allowed\n",
        );
        // Offset 1: v2 supersedes offset 0 across a different stream key.
        put_doc(
            &node,
            "policy/deploy/v2",
            b"---\nstate_key: policy/deploy\nsupersedes_offset: 0\n---\nfriday deploy window frozen\n",
        );
        // Offset 2 & 3: implicit supersession via shared state_key (no explicit supersedes_offset).
        put_doc(
            &node,
            "policy/tls/v1",
            b"---\nstate_key: policy/tls\n---\ntls telemetry cipher legacy\n",
        );
        put_doc(
            &node,
            "policy/tls/v2",
            b"---\nstate_key: policy/tls\n---\ntls telemetry cipher strict\n",
        );
        put_doc(&node, "ops/note/live1", b"routine compaction metrics ok\n");

        // Default (live_only: false) keeps both stream keys visible for backwards compatibility.
        let default_bm25 = search_ranked(&node, &dir, &["friday", "deploy"], None, "", 10, RankMode::Bm25).unwrap();
        assert_eq!(default_bm25.total, 2);

        let stale_keys = ["policy/deploy/v1", "policy/tls/v1"];
        let mut reader = IndexReader::new(&dir);

        for rank in [RankMode::Exact, RankMode::Bm25] {
            let opts = SearchOptions { rank, live_only: true };
            // 1. One-shot search_with_options (on-disk verified path).
            let res_deploy = search_with_options(&node, &dir, &["friday", "deploy"], None, "", 10, opts).unwrap();
            assert_eq!(res_deploy.total, 1);
            assert_eq!(res_deploy.results[0].key, "policy/deploy/v2");
            assert!(res_deploy.results.iter().all(|h| !stale_keys.contains(&h.key.as_str())));

            let res_tls = search_with_options(&node, &dir, &["tls", "telemetry"], None, "", 10, opts).unwrap();
            assert_eq!(res_tls.total, 1);
            assert_eq!(res_tls.results[0].key, "policy/tls/v2");
            assert!(res_tls.results.iter().all(|h| !stale_keys.contains(&h.key.as_str())));

            // 2. IndexReader cached path matches one-shot exactly.
            let r_deploy = reader
                .search_with_options(&node, &["friday", "deploy"], None, "", 10, opts)
                .unwrap();
            assert_eq!(r_deploy, res_deploy);
            let r_tls = reader
                .search_with_options(&node, &["tls", "telemetry"], None, "", 10, opts)
                .unwrap();
            assert_eq!(r_tls, res_tls);
        }
        // IndexReader verified the snapshot once across all four live-only queries.
        assert_eq!(reader.verification_count(), 1);

        // 3. Rebuild (in-memory) path after deleting index dir matches on-disk live-only BM25 score.
        let expected_bm25 = search_with_options(
            &node,
            &dir,
            &["friday", "deploy"],
            None,
            "",
            10,
            SearchOptions {
                rank: RankMode::Bm25,
                live_only: true,
            },
        )
        .unwrap();
        dostoevsky_core::goos::remove_all(&index_dir_path(&dir)).unwrap();
        let rebuilt_bm25 = search_with_options(
            &node,
            &dir,
            &["friday", "deploy"],
            None,
            "",
            10,
            SearchOptions {
                rank: RankMode::Bm25,
                live_only: true,
            },
        )
        .unwrap();
        assert_eq!(rebuilt_bm25, expected_bm25);

        // 4. BM25 score with live_only matches a fresh store containing only the live records
        //    (proving superseded records are masked before N, avgdl, and df calculation).
        let clean_dir = temp_store_dir("live_only_clean_parity");
        let clean_node = crate::open(&clean_dir).unwrap();
        put_doc(
            &clean_node,
            "policy/deploy/v2",
            b"---\nstate_key: policy/deploy\nsupersedes_offset: 0\n---\nfriday deploy window frozen\n",
        );
        put_doc(
            &clean_node,
            "policy/tls/v2",
            b"---\nstate_key: policy/tls\n---\ntls telemetry cipher strict\n",
        );
        put_doc(&clean_node, "ops/note/live1", b"routine compaction metrics ok\n");
        let clean_bm25 = search_ranked(
            &clean_node,
            &clean_dir,
            &["friday", "deploy"],
            None,
            "",
            10,
            RankMode::Bm25,
        )
        .unwrap();
        assert_eq!(expected_bm25.results[0].score, clean_bm25.results[0].score);

        clean_node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&clean_dir);
        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn live_only_pinned_snapshot_parity_and_state_tamper_detection() {
        let dir = temp_store_dir("live_only_pin_and_tamper");
        let node = crate::open(&dir).unwrap();

        put_doc(
            &node,
            "policy/chunk/v1",
            b"---\nstate_key: policy/chunk\n---\ndefault segment size four mib\n",
        );
        let snap_v1 = crate::snapshot(&node).unwrap();

        put_doc(
            &node,
            "policy/chunk/v2",
            b"---\nstate_key: policy/chunk\nsupersedes_offset: 0\n---\ndefault segment size sixteen mib\n",
        );
        let snap_v2 = crate::snapshot(&node).unwrap();

        let pin_v1 = SnapshotPin::parse(&snap_v1).unwrap();
        let pin_v2 = SnapshotPin::parse(&snap_v2).unwrap();
        let mut reader = IndexReader::new(&dir);

        for rank in [RankMode::Exact, RankMode::Bm25] {
            let opts = SearchOptions { rank, live_only: true };
            // At snap_v1, v1 is not yet superseded so it is returned.
            let at_v1 = search_with_options(&node, &dir, &["segment", "size"], Some(&pin_v1), "", 10, opts).unwrap();
            assert_eq!(at_v1.total, 1);
            assert_eq!(at_v1.results[0].key, "policy/chunk/v1");
            let r_at_v1 = reader
                .search_with_options(&node, &["segment", "size"], Some(&pin_v1), "", 10, opts)
                .unwrap();
            assert_eq!(r_at_v1.results, at_v1.results);

            // At snap_v2, v1 is superseded so stale_leak == 0 and only v2 is returned.
            let at_v2 = search_with_options(&node, &dir, &["segment", "size"], Some(&pin_v2), "", 10, opts).unwrap();
            assert_eq!(at_v2.total, 1);
            assert_eq!(at_v2.results[0].key, "policy/chunk/v2");
            let r_at_v2 = reader
                .search_with_options(&node, &["segment", "size"], Some(&pin_v2), "", 10, opts)
                .unwrap();
            assert_eq!(r_at_v2.results, at_v2.results);
        }

        // Prime IndexReader cache at HEAD, then tamper state.bin in-place.
        let opts_bm25 = SearchOptions {
            rank: RankMode::Bm25,
            live_only: true,
        };
        let baseline = reader
            .search_with_options(&node, &["segment", "size"], None, "", 10, opts_bm25)
            .unwrap();
        let verifs_before = reader.verification_count();

        let state_path = index_dir_path(&dir).join(STATE_FILE);
        let mut state_bytes = fs::read(&state_path).unwrap();
        let last = state_bytes.len() - 1;
        state_bytes[last] ^= 0xff;
        fs::write(&state_path, &state_bytes).unwrap();

        let after_tamper = reader
            .search_with_options(&node, &["segment", "size"], None, "", 10, opts_bm25)
            .unwrap();
        assert_eq!(reader.verification_count(), verifs_before + 1);
        assert_eq!(after_tamper, baseline);
        assert_eq!(after_tamper.total, 1);
        assert_eq!(after_tamper.results[0].key, "policy/chunk/v2");

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn compound_split_and_suffix_folding_recall_with_exact_invariance() {
        let dir = temp_store_dir("compound_and_suffix_bm25");
        let node = crate::open(&dir).unwrap();

        put_doc(
            &node,
            "eng/comp/d01",
            b"Configure heartbeat_timeout_ms on WriteAheadLog and HTTPServer workers.\n",
        );
        put_doc(
            &node,
            "eng/morph/d02",
            b"Background compaction retried stalled uploads after lease expirations.\n",
        );
        put_doc(&node, "eng/exact/d03", b"Direct retry policy note for upload queue.\n");

        let snap = crate::snapshot(&node).unwrap();
        let pin = SnapshotPin::parse(&snap).unwrap();
        let mut reader = IndexReader::new(&dir);

        // 1. Exact mode is strictly unchanged: split/stemmed queries do not match compound/inflected tokens.
        assert_eq!(
            search(&node, &dir, &["heartbeat", "timeout"], None, "", 10)
                .unwrap()
                .total,
            0
        );
        assert_eq!(
            search(&node, &dir, &["write", "ahead", "log"], None, "", 10)
                .unwrap()
                .total,
            0
        );
        assert_eq!(
            search(&node, &dir, &["compact", "expire"], None, "", 10).unwrap().total,
            0
        );

        // 2. BM25 recalls compound (snake_case, PascalCase, acronym) and suffix-folded terms across all paths.
        for (terms, want) in [
            (&["heartbeat", "timeout"][..], "eng/comp/d01"),
            (&["write", "ahead", "log"][..], "eng/comp/d01"),
            (&["http", "server"][..], "eng/comp/d01"),
            (&["compact", "expire", "stall"][..], "eng/morph/d02"),
        ] {
            let one_shot = search_ranked(&node, &dir, terms, None, "", 10, RankMode::Bm25).unwrap();
            assert_eq!(one_shot.results[0].key, want, "one-shot mismatch for {terms:?}");
            let cached = reader
                .search_ranked(&node, terms, None, "", 10, RankMode::Bm25)
                .unwrap();
            assert_eq!(cached, one_shot);
            let pinned = search_ranked(&node, &dir, terms, Some(&pin), "", 10, RankMode::Bm25).unwrap();
            assert_eq!(pinned.results, one_shot.results);
        }

        // 3. Exact match outranks derived-only match ("retry" exact in d03 vs "retried" derived in d02).
        let retry_res = search_ranked(&node, &dir, &["retry"], None, "", 10, RankMode::Bm25).unwrap();
        assert_eq!(retry_res.total, 2);
        assert_eq!(retry_res.results[0].key, "eng/exact/d03");
        assert_eq!(retry_res.results[1].key, "eng/morph/d02");
        assert!(retry_res.results[0].score.unwrap() > retry_res.results[1].score.unwrap());

        // 4. Legacy DMIDIC01 magic is rejected even with matching MANIFEST and triggers clean rebuild to the current magic.
        let idx_dir = index_dir_path(&dir);
        let dict_path = idx_dir.join(DICT_FILE);
        let mut dict_bytes = fs::read(&dict_path).unwrap();
        assert_eq!(&dict_bytes[..8], DICT_MAGIC);
        dict_bytes[..8].copy_from_slice(b"DMIDIC01");
        fs::write(&dict_path, &dict_bytes).unwrap();
        let mut names = vec![CATALOG_FILE, DICT_FILE, POSTINGS_FILE, STATE_FILE, TAGS_FILE];
        names.sort_unstable();
        let mut manifest = format!("format 1\nsnapshot {snap}\n");
        for name in names {
            let h = sha256::hex(&sha256::digest(&fs::read(idx_dir.join(name)).unwrap()));
            manifest.push_str(&format!("sha256 {h} {name}\n"));
        }
        fs::write(idx_dir.join(MANIFEST_FILE), manifest).unwrap();

        let rebuilt = search_ranked(&node, &dir, &["heartbeat", "timeout"], None, "", 10, RankMode::Bm25).unwrap();
        assert_eq!(rebuilt.results[0].key, "eng/comp/d01");
        assert_eq!(&fs::read(&dict_path).unwrap()[..8], DICT_MAGIC);

        // 5. Incremental catch-up indexes derived tokens for newly appended records too.
        put_doc(
            &node,
            "eng/catchup/d04",
            b"Throttling activates on rateLimiterBurstCap.\n",
        );
        let after_catchup = search_ranked(
            &node,
            &dir,
            &["throttle", "rate", "limiter"],
            None,
            "",
            10,
            RankMode::Bm25,
        )
        .unwrap();
        assert_eq!(after_catchup.results[0].key, "eng/catchup/d04");

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn expanded_bm25_live_only_keeps_zero_stale_leak() {
        let dir = temp_store_dir("expanded_live_only_zero_stale");
        let node = crate::open(&dir).unwrap();

        // Offset 0: v1 superseded by v2 at offset 1; both match via compound split + suffix folding.
        put_doc(
            &node,
            "policy/backup/v1",
            b"---\nstate_key: policy/backup\n---\nNightly backup_snapshot_job retrying compaction with gzip.\n",
        );
        put_doc(
            &node,
            "policy/backup/v2",
            b"---\nstate_key: policy/backup\nsupersedes_offset: 0\n---\nContinuous backup_snapshot_job retrying compaction with zstd.\n",
        );

        let snap = crate::snapshot(&node).unwrap();
        let pin = SnapshotPin::parse(&snap).unwrap();
        let opts = SearchOptions {
            rank: RankMode::Bm25,
            live_only: true,
        };
        let terms = &["backup", "snapshot", "retry", "compact"];
        let mut reader = IndexReader::new(&dir);

        let one_shot = search_with_options(&node, &dir, terms, None, "", 10, opts).unwrap();
        let cached = reader.search_with_options(&node, terms, None, "", 10, opts).unwrap();
        let pinned = search_with_options(&node, &dir, terms, Some(&pin), "", 10, opts).unwrap();

        for res in [&one_shot, &cached, &pinned] {
            assert_eq!(res.total, 1);
            assert_eq!(res.results[0].key, "policy/backup/v2");
            assert!(res.results.iter().all(|h| h.key != "policy/backup/v1"));
        }
        assert_eq!(one_shot.results, cached.results);
        assert_eq!(one_shot.results, pinned.results);

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn multi_query_rrf_fuses_paraphrases_and_respects_live_only() {
        let dir = temp_store_dir("multi_query_rrf_paraphrase");
        let node = crate::open(&dir).unwrap();

        put_doc(
            &node,
            "ops/db/pool_v1",
            b"---\nstate_key: ops/db/pool\n---\nPostgreSQL connection pool exhausted under burst traffic.\n",
        );
        put_doc(
            &node,
            "ops/db/pool_v2",
            b"---\nstate_key: ops/db/pool\nsupersedes_offset: 0\n---\nPostgreSQL connection pool raised to 128 sockets with 5s acquire timeout.\n",
        );
        put_doc(
            &node,
            "ops/cache/redis",
            b"Redis eviction policy set to allkeys-lru with 4 GiB cap.\n",
        );
        put_doc(
            &node,
            "ops/net/tls",
            b"TLS handshake timeout tuned to 3s on ingress proxy.\n",
        );

        let opts = SearchOptions {
            rank: RankMode::Bm25,
            live_only: true,
        };
        let mut reader = IndexReader::new(&dir);

        // First phrasing misses "sockets"/"postgresql", second phrasing bridges the paraphrase.
        let res = reader
            .search_multi_query_rrf(
                &node,
                &[
                    "database wait deadline",
                    "postgresql connection pool timeout",
                    "acquire timeout sockets",
                ],
                None,
                "",
                10,
                opts,
            )
            .unwrap();

        assert!(!res.results.is_empty());
        assert_eq!(res.results[0].key, "ops/db/pool_v2");
        assert!(res.results.iter().all(|h| h.key != "ops/db/pool_v1"));
        // Verify RRF score is strictly higher for the doc matched by multiple phrasings (> 1/61).
        assert!(res.results[0].score.unwrap() > (1.0 / 61.0));
        // All phrasings reused the single verified snapshot.
        assert_eq!(reader.verification_count(), 1);

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn multi_query_rrf_rejects_invalid_bounds() {
        let dir = temp_store_dir("multi_query_rrf_bounds");
        let node = crate::open(&dir).unwrap();
        put_doc(&node, "test/rrf/doc_a", b"alpha beta gamma\n");
        let opts = SearchOptions {
            rank: RankMode::Bm25,
            live_only: true,
        };
        let mut reader = IndexReader::new(&dir);

        assert!(reader.search_multi_query_rrf(&node, &[], None, "", 10, opts).is_err());
        let nine = ["a"; 9];
        assert!(reader.search_multi_query_rrf(&node, &nine, None, "", 10, opts).is_err());
        let huge = "a ".repeat(600);
        assert!(reader
            .search_multi_query_rrf(&node, &[huge.as_str()], None, "", 10, opts)
            .is_err());
        assert!(reader
            .search_multi_query_rrf(&node, &["alpha", "   "], None, "", 10, opts)
            .is_err());

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn multi_query_rrf_ranking_and_total_invariant_across_display_limits() {
        let dir = temp_store_dir("multi_query_rrf_limit_invariance");
        let node = crate::open(&dir).unwrap();
        for i in 0..100usize {
            let key = format!("test/rrf/item_{i:03}");
            let body = if i == 42 {
                format!("alpha beta record {i}\n")
            } else if i % 2 == 0 {
                format!("alpha filler record {i}\n")
            } else {
                format!("beta filler record {i}\n")
            };
            put_doc(&node, &key, body.as_bytes());
        }

        let opts = SearchOptions {
            rank: RankMode::Bm25,
            live_only: true,
        };
        let mut reader = IndexReader::new(&dir);
        let qs = &["alpha", "beta"];
        let small = reader.search_multi_query_rrf(&node, qs, None, "", 3, opts).unwrap();
        let large = reader.search_multi_query_rrf(&node, qs, None, "", 20, opts).unwrap();

        assert_eq!(small.total, large.total);
        assert_eq!(small.total, 100);
        assert_eq!(small.results.len(), 3);
        assert_eq!(large.results.len(), 20);
        assert_eq!(small.results, large.results[..3]);
        assert_eq!(small.results[0].key, "test/rrf/item_042");

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }

    #[test]
    fn multi_query_rrf_explicit_historical_pin_excludes_newer_records() {
        let dir = temp_store_dir("multi_query_rrf_historical_pin");
        let node = crate::open(&dir).unwrap();
        put_doc(&node, "test/hist/v1", b"alpha baseline record\n");
        let snap1 = crate::snapshot(&node).unwrap();
        let pin1 = SnapshotPin::parse(&snap1).unwrap();

        // Advance head after snap1 with a record matching both phrasings.
        put_doc(&node, "test/hist/v2", b"alpha beta newer record after pin\n");

        let opts = SearchOptions {
            rank: RankMode::Bm25,
            live_only: true,
        };
        let mut reader = IndexReader::new(&dir);
        let res = reader
            .search_multi_query_rrf(&node, &["alpha", "beta"], Some(&pin1), "", 10, opts)
            .unwrap();

        assert_eq!(res.snapshot, snap1);
        assert_eq!(res.total, 1);
        assert_eq!(res.results.len(), 1);
        assert_eq!(res.results[0].key, "test/hist/v1");
        assert!(res.results.iter().all(|h| h.key != "test/hist/v2"));

        node.close().unwrap();
        let _ = dostoevsky_core::goos::remove_all(&dir);
    }
}
