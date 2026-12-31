//! Local, rebuildable exact-search runs. One writer owns the node. Committed
//! records beyond the last published footer are replayed on writer restart.
// A scoped choice per request. Never mutate the environment of a Python host.
thread_local! {static AGENT:std::cell::Cell<Option<bool>>=const{std::cell::Cell::new(None)};}
fn enabled(name: &str) -> bool {
    AGENT.get().unwrap_or_else(|| std::env::var_os(name).is_some())
}
// Only test builds pay for stage clocks. Timers are exclusive unless noted.
#[cfg(all(test, feature = "native-live"))]
thread_local! {static STAGES:std::cell::RefCell<[u64;10]>=const{std::cell::RefCell::new([0;10])};}
macro_rules! stage {
    ($slot:expr,$body:expr) => {{
        #[cfg(all(test, feature = "native-live"))]
        let since = Instant::now();
        let result = $body;
        #[cfg(all(test, feature = "native-live"))]
        STAGES.with(|s| s.borrow_mut()[$slot] += since.elapsed().as_nanos() as u64);
        result
    }};
}
#[cfg(feature = "bundle")]
thread_local! {static IO_CLASS:std::cell::Cell<usize>=const{std::cell::Cell::new(0)};}
#[cfg(feature = "bundle")]
struct IoScope(usize);
#[cfg(feature = "bundle")]
impl Drop for IoScope {
    fn drop(&mut self) {
        IO_CLASS.set(self.0)
    }
}
macro_rules! io_class {
    ($id:expr) => {
        #[cfg(feature = "bundle")]
        let _scope = IoScope(IO_CLASS.replace($id));
    };
}
#[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
thread_local! {
    static CLOCK_ROWS: std::cell::Cell<bool> = const {std::cell::Cell::new(true)};
    static PARTS: std::cell::Cell<[u64;5]> = const {std::cell::Cell::new([0;5])};
    static DETAIL: std::cell::Cell<[u64;3]> = const {std::cell::Cell::new([0;3])};
    static LAB_TIMES: std::cell::Cell<[u64;4]> = const {std::cell::Cell::new([0;4])};
}
#[cfg(feature = "experimental-v42")]
pub(crate) mod pages;
// The stand-in for the experimental page layer: its hooks are only used with that feature.
#[cfg(not(feature = "experimental-v42"))]
#[allow(dead_code, unused_imports)]
mod pages {
    use super::*;
    pub type PageFile = File;
    pub fn protected(_: &Path) -> bool {
        false
    }
    pub fn aligned27(_: &Path) -> bool {
        false
    }
    pub fn input(p: impl AsRef<Path>) -> std::io::Result<Input> {
        File::open(p).map(Input::Native)
    }
    pub use std::fs::{read as read_disk, rename as relocate};
}
use pages::PageFile;
fn staged(p: &Path, dst: &Path) -> std::io::Result<PageFile> {
    #[cfg(feature = "experimental-v42")]
    {
        PageFile::create(p, dst)
    }
    #[cfg(not(feature = "experimental-v42"))]
    {
        let _ = dst;
        File::create(p)
    }
}
#[cfg_attr(not(feature = "experimental-v42"), allow(dead_code))]
fn ephemeral(f: File, p: &Path) -> std::io::Result<PageFile> {
    #[cfg(feature = "experimental-v42")]
    {
        PageFile::scratch(f, p)
    }
    #[cfg(not(feature = "experimental-v42"))]
    {
        let _ = p;
        Ok(f)
    }
}
fn logical(f: &PageFile) -> std::io::Result<u64> {
    #[cfg(feature = "experimental-v42")]
    {
        f.len()
    }
    #[cfg(not(feature = "experimental-v42"))]
    {
        f.metadata().map(|m| m.len())
    }
}
mod current;
#[cfg(feature = "native-live")]
pub mod delta;
mod disk;
use super::*;
use crate::PreparedPut;
pub use current::CurrentIndex;
pub use disk::scrub;
use disk::Run;
use dostoevsky_core::{
    batch::Limits,
    node::{from_io, limit, Record},
    publish_batch::Publication,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, RwLock},
    thread::JoinHandle,
};

const REL: &str = ".dostoevsky-memory/segments-v1";
// A single record can still use the original 16 MiB admission ceiling.
const BUDGET: usize = 16 << 20;
#[cfg(test)]
type PrecomputedTerms<'a> = (&'a [&'a [u8]], [u8; 32], [u8; 32]);
const TARGET: usize = 8 << 20;
type Doc = (SearchHit, Option<String>);
#[derive(Default)]
struct Mem {
    docs: Vec<Doc>,
    terms: HashMap<Vec<u8>, Vec<u32>>,
    masks: HashMap<Vec<u8>, u64>,
    charge: usize,
}

fn mask(kind: u8, key: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(key.len() + 1);
    k.push(kind);
    k.extend_from_slice(key);
    k
}

// Ordinary documents fit the conservative token bound. For large documents,
// count distinct terms before appending so even a single record fits one table.
fn admission(value: &[u8]) -> Result<()> {
    if 4096 + 104 * value.len() <= BUDGET {
        return Ok(());
    }
    let (_, body) = stored_content(value).ok_or_else(|| invalid("invalid stored value"))?;
    let mut seen = std::collections::HashSet::new();
    let mut bytes = 4096 + 3 * value.len();
    tokenize_raw(body, |t| {
        if bytes <= BUDGET && seen.insert(t.to_ascii_lowercase()) {
            bytes += 136 + t.len()
        }
    });
    if bytes > BUDGET {
        return Err(limit());
    }
    Ok(())
}

impl Mem {
    #[allow(clippy::too_many_arguments)] // carried v42.28 code, kept as delivered
    fn add(
        &mut self,
        s: &mut Snapshot,
        r: &Record,
        prepared: bool,
        #[cfg(feature = "native-live")] shape: &mut delta::hints::Shape,
        #[cfg(feature = "native-live")] mut hints: Option<&mut delta::hints::Hints>,
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))] transition: Option<(
            u64,
            [u8; 32],
            [u8; 32],
        )>,
        #[cfg(test)] precomputed: Option<PrecomputedTerms<'_>>,
    ) -> Result<()> {
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let tick = CLOCK_ROWS.get().then(Instant::now);
        if r.offset != s.count as i64 {
            return Err(invalid("noncontiguous memory log"));
        }
        let (id, key, hash, order) = producer_parts(&r.id).ok_or_else(|| corrupt(r))?;
        if key != r.key {
            return Err(corrupt(r));
        }
        // Only newly published PreparedPut values have already passed digest validation.
        let (path, body) = if prepared {
            r.value.get().and_then(stored_content).ok_or_else(|| corrupt(r))?
        } else {
            checked_content(r, hash)?
        };
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        if let Some(tick) = tick {
            let mut v = PARTS.get();
            v[0] += tick.elapsed().as_nanos() as u64;
            PARTS.set(v);
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let tick = CLOCK_ROWS.get().then(Instant::now);
        let meta = extract_meta(body);
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        if let Some(tick) = tick {
            let mut v = PARTS.get();
            v[1] += tick.elapsed().as_nanos() as u64;
            PARTS.set(v);
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let detail_start = CLOCK_ROWS.get().then(Instant::now);
        #[cfg(feature = "native-live")]
        let mut tokens = hints.as_ref().map(|_| vec![0; 4]);
        let local = self.docs.len() as u32;
        self.charge +=
            256 + id.len() + key.len() + hash.len() + path.len() + meta.state_key.as_ref().map_or(0, String::len);
        let mut add_term = |raw: &[u8]| {
            let mut buf = [0u8; MAX_TERM_BYTES];
            let term = &mut buf[..raw.len()];
            term.copy_from_slice(raw);
            term.make_ascii_lowercase();
            let list = if let Some(v) = self.terms.get_mut(&*term) {
                v
            } else {
                self.charge += 128 + term.len();
                self.terms.entry(term.to_vec()).or_default()
            };
            if list.last() != Some(&local) {
                #[cfg(feature = "native-live")]
                if let Some(b) = &mut tokens {
                    b.push(term.len() as u8);
                    b.extend_from_slice(term);
                }
                list.push(local);
                self.charge += 8
            }
        };
        #[cfg(test)]
        if let Some((terms, _, _)) = precomputed {
            for term in terms {
                add_term(term);
            }
        } else {
            tokenize_raw(body, &mut add_term);
        }
        #[cfg(not(test))]
        tokenize_raw(body, &mut add_term);
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        if let Some(detail_start) = detail_start {
            let mut v = DETAIL.get();
            v[0] += detail_start.elapsed().as_nanos() as u64;
            DETAIL.set(v);
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let tick = CLOCK_ROWS.get().then(Instant::now);
        let mut update = |key: Vec<u8>, value: u64| {
            self.charge += 96 + key.len();
            let old = self.masks.entry(key).or_default();
            *old = (*old).max(value);
        };
        if order > 1 {
            update(mask(1, key.as_bytes()), order)
        }
        if let Some(k) = &meta.state_key {
            update(mask(2, k.as_bytes()), s.count + 1)
        }
        if let Some(t) = meta.supersedes_offset.filter(|t| *t < s.count) {
            update(mask(3, &t.to_le_bytes()), 1)
        }
        #[cfg(feature = "native-live")]
        let prev = s.chain;
        #[cfg(feature = "native-live")]
        shape.observe(
            s.count,
            key,
            order,
            meta.state_key.is_some() || meta.supersedes_offset.is_some(),
        );
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        if let Some(tick) = tick {
            let mut v = PARTS.get();
            v[2] += tick.elapsed().as_nanos() as u64;
            PARTS.set(v);
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let tick = CLOCK_ROWS.get().then(Instant::now);
        #[allow(unused_mut)]
        let mut advanced = false;
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        if let Some((at, prev, next)) = transition {
            if at != s.count || prev != s.chain {
                return Err(corrupt(r));
            }
            s.chain = next;
            s.count += 1;
            advanced = true;
        }
        if !advanced {
            #[cfg(test)]
            if let Some((_, previous, next)) = precomputed {
                if s.chain != previous {
                    return Err(corrupt(r));
                }
                s.count += 1;
                s.chain = next;
            } else {
                s.apply(s.count, key, &r.id, r.value.get().ok_or_else(|| corrupt(r))?);
            }
            #[cfg(not(test))]
            s.apply(s.count, key, &r.id, r.value.get().ok_or_else(|| corrupt(r))?);
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        if let Some(tick) = tick {
            let mut v = PARTS.get();
            v[3] += tick.elapsed().as_nanos() as u64;
            PARTS.set(v);
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let detail_start = CLOCK_ROWS.get().then(Instant::now);
        #[cfg(feature = "native-live")]
        if let (Some(h), Some(mut b)) = (hints.take(), tokens) {
            let n = (b.len() - 4) as u32;
            b[..4].copy_from_slice(&n.to_le_bytes());
            h.add(r, prev, s.chain, &meta, b);
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        if let Some(detail_start) = detail_start {
            let mut v = DETAIL.get();
            v[1] += detail_start.elapsed().as_nanos() as u64;
            DETAIL.set(v);
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let tick = CLOCK_ROWS.get().then(Instant::now);
        self.docs.push((
            SearchHit {
                offset: r.offset,
                key: key.to_owned(),
                revision_id: id.to_owned(),
                order,
                path: path.into(),
                sha256: hash.into(),
                score: None,
            },
            meta.state_key,
        ));

        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        if let Some(tick) = tick {
            let mut v = PARTS.get();
            v[4] += tick.elapsed().as_nanos() as u64;
            PARTS.set(v);
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct View {
    // Only a mounted full-cut snapshot may use the settled membership image.
    #[cfg(all(feature = "bundle", any(target_os = "linux", target_os = "macos")))]
    settled: Option<Input>,
    recovery: disk::Recovery,
    runs: Vec<Arc<Run>>,
    cache: disk::Cache,
    frozen: Option<Arc<Vec<Mem>>>,
    active: Vec<Mem>,
    charge: usize,
    head: Snapshot,
}

impl View {
    fn cut(&self) -> u64 {
        self.runs.last().map_or(0, |r| r.end)
    }
    fn newer(&self, key: &[u8], than: u64) -> Result<bool> {
        for m in self.active.iter().chain(self.frozen.iter().flat_map(|f| f.iter())) {
            if m.masks.get(key).is_some_and(|v| *v > than) {
                return Ok(true);
            }
        }
        for r in &self.runs {
            #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
            if r.has_masks {
                dostoevsky_core::seglayer::probe::add(10, 1)
            }
            if r.has_masks && r.value(key)? > than {
                return Ok(true);
            }
        }
        Ok(false)
    }
    fn masked(&self) -> bool {
        self.active.iter().any(|m| !m.masks.is_empty())
            || self
                .frozen
                .as_ref()
                .is_some_and(|tables| tables.iter().any(|m| !m.masks.is_empty()))
            || self.runs.iter().any(|r| r.has_masks)
    }
    fn visible(&self, h: &SearchHit, sk: Option<&str>) -> Result<bool> {
        #[cfg(all(feature = "bundle", any(target_os = "linux", target_os = "macos")))]
        if let Some(bits) = &self.settled {
            let off = h.offset as u64;
            if off >= self.head.count {
                return Err(invalid("out of range historical offset"));
            }
            let mut b = [0u8; 1];
            bits.read_exact_at(&mut b, off / 8).map_err(from_io)?;
            return Ok(b[0] & (1 << (off % 8)) != 0);
        }
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        let _mask = dostoevsky_core::seglayer::probe::timer(9);
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        dostoevsky_core::seglayer::probe::add(11, 1);
        if self.newer(&mask(1, h.key.as_bytes()), h.order)? || self.newer(&mask(3, &h.offset.to_le_bytes()), 0)? {
            return Ok(false);
        }
        if let Some(state) = sk {
            return Ok(!self.newer(&mask(2, state.as_bytes()), h.offset as u64 + 1)?);
        }
        Ok(true)
    }
    #[cfg(not(feature = "disk-live"))]
    fn live_count(&self, ctx: &Context) -> Result<usize> {
        ctx.err()?;
        if !self.masked() {
            return usize::try_from(self.head.count).map_err(|_| limit());
        }
        let mut n = 0;
        for r in &self.runs {
            for i in 0..r.end - r.start {
                ctx.err()?;
                let (h, sk) = r.doc(u32::try_from(i).map_err(|_| limit())?)?;
                n += self.visible(&h, sk.as_deref())? as usize;
            }
        }
        for m in self.active.iter().chain(self.frozen.iter().flat_map(|f| f.iter())) {
            for (h, sk) in &m.docs {
                ctx.err()?;
                n += self.visible(h, sk.as_deref())? as usize;
            }
        }
        Ok(n)
    }
    pub(super) fn check(&self, node: &Node) -> Result<()> {
        if self.end(node)? != self.head.count {
            return Err(invalid("unindexed log suffix, reopen SegmentWriter to replay"));
        }
        Ok(())
    }
    fn end(&self, node: &Node) -> Result<u64> {
        let range = node.retained_range(&Partition::new(TOPIC, 0))?;
        if range.start != 0 {
            return Err(dostoevsky_core::node::expired());
        }
        if range.end < self.head.count as i64 {
            return Err(invalid("index ahead of log"));
        }
        Ok(range.end as u64)
    }
    // Lexical keys determine rank. Equal keys need the full revision hash.
    // Fall back to the general comparator on ties. Short lists and old encodings use the catalogue for their key.
    fn ranked_page(&self, ctx: &Context, term: &[u8], prefix: &str, k: usize) -> Result<Option<LivePage>> {
        #[cfg(feature = "codec-probe")]
        if std::env::var_os("TRIAL_EAGER").is_some() {
            return Ok(None);
        }
        enum Candidate<'a> {
            Ready(SearchHit),
            Hint(&'a Run, u32, disk::Hint),
        }
        let mut top = BTreeMap::<String, Candidate>::new();
        for run in &self.runs {
            ctx.err()?;
            if top.len() == k && top.last_key_value().is_none_or(|(key, _)| key < &run.min) {
                continue;
            }
            let mut fallback = false;
            #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
            dostoevsky_core::seglayer::probe::add(12, 1);
            run.ranked(term, |id, hint| {
                ctx.err()?;
                let (key, candidate) = if let Some(h) = hint {
                    (h.key.clone(), Candidate::Hint(run, id, h))
                } else {
                    let i = run.groups.partition_point(|(end, _)| *end <= id);
                    let (_, min) = run.groups.get(i).ok_or_else(limit)?;
                    if top.len() == k && top.last_key_value().is_none_or(|(key, _)| key < min) {
                        return Ok(false);
                    }
                    let hit = run.doc(id)?.0;
                    (hit.key.clone(), Candidate::Ready(hit))
                };
                if top.len() == k && top.last_key_value().is_none_or(|(last, _)| last < &key) {
                    return Ok(false);
                }
                if !matches_prefix(&key, prefix) {
                    return Ok(true);
                }
                if top.insert(key, candidate).is_some() {
                    fallback = true;
                    return Ok(false);
                }
                if top.len() > k {
                    top.pop_last();
                }
                Ok(true)
            })?;
            if fallback {
                return Ok(None);
            }
        }
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        let _catalog = dostoevsky_core::seglayer::probe::timer(13);
        for m in self.active.iter().chain(self.frozen.iter().flat_map(|f| f.iter())) {
            for &id in m.terms.get(term).into_iter().flatten() {
                ctx.err()?;
                let h = &m.docs[id as usize].0;
                if !matches_prefix(&h.key, prefix)
                    || (top.len() == k && top.last_key_value().is_none_or(|(last, _)| last < &h.key))
                {
                    continue;
                }
                if top.insert(h.key.clone(), Candidate::Ready(h.clone())).is_some() {
                    return Ok(None);
                }
                if top.len() > k {
                    top.pop_last();
                }
            }
        }
        let mut results = Vec::with_capacity(top.len());
        for candidate in top.into_values() {
            ctx.err()?;
            results.push(match candidate {
                Candidate::Ready(hit) => hit,
                Candidate::Hint(run, id, h) => run.resolve(id, &h)?,
            });
        }
        Ok(Some(LivePage {
            indexed_count: self.cut(),
            snapshot: self.head.token(),
            results,
        }))
    }
    pub(super) fn search(&self, ctx: &Context, raw: &[&str], prefix: &str, k: usize) -> Result<LivePage> {
        ctx.err()?;
        let terms = parse_ascii_query_terms(raw)?;
        if terms.len() > 64 {
            return Err(limit());
        }
        let mut top = BTreeMap::new();
        let masks = self.masked();
        if !masks && terms.len() == 1 && self.runs.iter().all(|r| r.packed()) {
            #[cfg(feature = "ordered-runs")]
            if self.active.is_empty() && self.frozen.is_none() && self.runs.iter().all(|r| r.groups.len() == 1) {
                return disk::heads::select(self, ctx, terms[0].as_bytes(), prefix, k);
            }
            if let Some(page) = self.ranked_page(ctx, terms[0].as_bytes(), prefix, k)? {
                return Ok(page);
            }
        }
        let consider = |(h, sk): Doc, top: &mut BTreeMap<(String, String), SearchHit>| -> Result<bool> {
            let key = (h.key.clone(), h.revision_id.clone());
            if top.len() == k && top.last_key_value().is_none_or(|(last, _)| last <= &key) {
                return Ok(false);
            }
            if !matches_prefix(&h.key, prefix) {
                return Ok(true);
            }
            if masks && !self.visible(&h, sk.as_deref())? {
                return Ok(true);
            }
            top.insert(key, h);
            if top.len() > k {
                top.pop_last();
            }
            Ok(true)
        };
        for run in &self.runs {
            ctx.err()?;
            if top.len() == k && top.last_key_value().is_none_or(|((last, _), _)| last < &run.min) {
                continue;
            }
            if terms.len() == 1 && run.packed() {
                #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
                dostoevsky_core::seglayer::probe::add(12, 1);
                run.visit_term(terms[0].as_bytes(), |id| {
                    #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
                    let _candidate = dostoevsky_core::seglayer::probe::timer(13);
                    ctx.err()?;
                    let i = run.groups.partition_point(|(end, _)| *end <= id);
                    let (_, min) = run.groups.get(i).ok_or_else(|| invalid("out of range posting"))?;
                    if top.len() == k && top.last_key_value().is_none_or(|((last, _), _)| last < min) {
                        return Ok(false);
                    }
                    consider(run.doc(id)?, &mut top)
                })?;
                continue;
            }
            let ids = if run.packed() && terms.len() > 1 {
                run.conjunction(&terms)?
            } else {
                let mut ids = None;
                for term in &terms {
                    let list = run.postings(term.as_bytes())?;
                    intersect(&mut ids, &list);
                    if ids.as_ref().unwrap().is_empty() {
                        break;
                    }
                }
                ids.unwrap_or_default()
            };
            let mut rest = ids.as_slice();
            // The merged run concatenates locally sorted catalogues. Early
            // termination is valid within one such interval only.
            for (end, min) in &run.groups {
                let n = rest.partition_point(|i| i < end);
                let (group, next) = rest.split_at(n);
                rest = next;
                if top.len() == k && top.last_key_value().is_none_or(|((last, _), _)| last < min) {
                    continue;
                }
                for &id in group {
                    ctx.err()?;
                    if !consider(run.doc(id)?, &mut top)? {
                        break;
                    }
                }
            }
            if !rest.is_empty() {
                return Err(invalid("out of range posting"));
            }
        }
        for m in self.active.iter().chain(self.frozen.iter().flat_map(|f| f.iter())) {
            let mut ids = None;
            for term in &terms {
                let list = m.terms.get(term.as_bytes()).map_or(&[][..], Vec::as_slice);
                intersect(&mut ids, list);
                if ids.as_ref().unwrap().is_empty() {
                    break;
                }
            }
            for id in ids.unwrap_or_default() {
                ctx.err()?;
                consider(m.docs[id as usize].clone(), &mut top)?;
            }
        }
        Ok(LivePage {
            indexed_count: self.cut(),
            snapshot: self.head.token(),
            results: top.into_values().collect(),
        })
    }
}
fn intersect(ids: &mut Option<Vec<u32>>, list: &[u32]) {
    if let Some(v) = ids {
        v.retain(|id| list.binary_search(id).is_ok())
    } else {
        *ids = Some(list.to_vec())
    }
}

pub(super) fn open(node: &Node, dir: &Path) -> Result<Option<View>> {
    node.check_store_dir(dir)?;
    let root = dir.join(REL);
    if !root.join(MANIFEST_FILE).try_exists().map_err(from_io)? {
        return Ok(None);
    }
    disk::load(&root).map(Some)
}

/// Serialized publication with concurrent readers and at most one pending seal.
/// Use search on this handle while writing. A detached reader requires a flushed cut.
pub struct SegmentWriter {
    clock: Mutex<Instant>,
    #[cfg(feature = "native-live")]
    delta_job: Mutex<Option<delta::store::Job>>,
    #[cfg(feature = "native-live")]
    shape: Mutex<delta::hints::Shape>,
    #[cfg(feature = "native-live")]
    hints: Mutex<Option<delta::hints::Hints>>,
    #[cfg(feature = "native-live")]
    purge_busy: std::sync::atomic::AtomicBool,
    #[cfg(feature = "native-live")]
    delta: Mutex<Option<Arc<delta::LiveCut>>>,
    current: Mutex<Option<current::Projection>>,
    node: Arc<Node>,
    root: PathBuf,
    view: RwLock<View>,
    worker: Mutex<Job>,
    stats: Arc<disk::Stats>,
    recent: RwLock<Vec<Arc<dostoevsky_core::segmented_node::CheckedWindow>>>,
}
fn checkpoint_due(delta: u64, elapsed: std::time::Duration) -> bool {
    delta >= 32 << 20 || (delta > 0 && elapsed.as_secs() >= 10)
}
#[test]
fn checkpoint_bytes_or_time() {
    use std::time::Duration;
    assert!(!checkpoint_due(0, Duration::from_secs(11)));
    assert!(!checkpoint_due((32 << 20) - 1, Duration::from_secs(9)));
    assert!(checkpoint_due(32 << 20, Duration::ZERO));
    assert!(checkpoint_due(1, Duration::from_secs(10)));
}
// Only the publication owner may change the manifest. Workers build immutable
// outputs in separate slots and never hold a view lock or wait on one another.
#[derive(Default)]
struct Job {
    #[cfg(all(test, feature = "native-live"))]
    publishing: bool,
    flush: Option<JoinHandle<Result<Arc<Run>>>>,
    merge: Option<Compaction>,
    deep: Option<Compaction>,
}
struct Compaction {
    inputs: Vec<Arc<Run>>,
    handle: JoinHandle<Result<Run>>,
}
const MAX_RUNS: usize = 32;
// Allow a full base-eight carry even after five or more occupied levels.
// The pressure limit still bounds accumulated unmerged debt.
fn run_budget(level: u8) -> usize {
    MAX_RUNS.max(8 + 7 * (level as usize + 1))
}
fn at_pressure(runs: &[Arc<Run>]) -> bool {
    runs.len() >= MAX_RUNS && runs.len() >= run_budget(runs.iter().map(|r| r.level).max().unwrap_or(0))
}
fn pace(l0: usize) -> u64 {
    (l0.saturating_sub(12) * 50).min(200) as u64
}

impl SegmentWriter {
    /// Opt in for future merges. Level one uses LZ4, higher levels use Zstd.
    #[cfg(feature = "index-codecs")]
    pub fn compress_merges(&self) {
        self.stats.codec.store(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Select LZ4 for all future merged tiers. Existing runs retain their own codec.
    #[cfg(feature = "index-codecs")]
    pub fn compress_merges_lz4(&self) {
        self.stats.codec.store(2, std::sync::atomic::Ordering::Relaxed);
    }
    #[cfg(feature = "sealed-lz4")]
    pub fn enable_sealed_lz4(&self) -> Result<()> {
        self.node.enable_sealed_lz4()
    }
    /// Enable Rust-only Zstd framing before the first segment roll.
    #[cfg(feature = "sealed-zstd")]
    pub fn enable_sealed_zstd(&self) -> Result<()> {
        self.node.enable_sealed_zstd()
    }
    pub fn open(dir: &Path, ctx: &Context) -> Result<Self> {
        Self::open_inner(dir, ctx, true)
    }
    fn open_inner(dir: &Path, ctx: &Context, replay: bool) -> Result<Self> {
        let started = Instant::now();
        let node = crate::open(dir)?;
        node.use_route_filters();
        if std::env::var_os("DOST_PROFILE").is_some() {
            eprintln!("core_open_ms={:.3}", started.elapsed().as_secs_f64() * 1000.);
        }

        let root = dir.join(REL);
        goos::mkdir_all(&root).map_err(from_io)?;
        let history_started = Instant::now();
        let mut view = open(&node, dir)?.unwrap_or_default();
        let history = history_started.elapsed();
        let routes = Instant::now();
        let recovery = std::mem::take(&mut view.recovery);
        let current = Mutex::new(recovery.restore(&node, &root)?);
        if std::env::var_os("DOST_PROFILE").is_some() {
            eprintln!(
                "history_open_ms={:.3} routes_and_current_ms={:.3}",
                history.as_secs_f64() * 1000.,
                routes.elapsed().as_secs_f64() * 1000.
            );
        }
        let stats = Arc::new(disk::Stats::default());
        stats
            .last_checkpoint
            .store(recovery.wal, std::sync::atomic::Ordering::Relaxed);
        *stats.recovery.lock().unwrap() = recovery;
        let w = Self {
            node,
            root,
            view: RwLock::new(view),
            worker: Mutex::default(),
            stats,
            clock: Mutex::new(Instant::now()),
            #[cfg(feature = "native-live")]
            delta_job: Mutex::default(),
            #[cfg(feature = "native-live")]
            shape: Mutex::default(),
            #[cfg(feature = "native-live")]
            hints: Mutex::default(),
            #[cfg(feature = "native-live")]
            purge_busy: Default::default(),
            #[cfg(feature = "native-live")]
            delta: Mutex::default(),
            current,
            recent: Default::default(),
        };
        // The projection may lag a background seal. Catch up that prefix once,
        // then fan out the remaining suffix to both consumers.
        if let Some(p) = w.current.lock().unwrap().as_mut() {
            if !p.disk {
                p.refresh(&w, ctx)?;
            }
        }
        let replay_started = Instant::now();
        if replay {
            w.replay(ctx, &mut w.worker.lock().unwrap())?;
        }
        if std::env::var_os("DOST_PROFILE").is_some() {
            eprintln!(
                "history_replay_ms={:.3}",
                replay_started.elapsed().as_secs_f64() * 1000.
            );
        }
        Ok(w)
    }
    /// Published run count, initial run bytes, merge output bytes and manifest bytes since open.
    pub fn index_stats(&self) -> (usize, u64, u64, u64) {
        let v = self.view.read().unwrap();
        let [a, b, c] = self.stats.bytes();
        (v.runs.len(), a, b, c)
    }
    fn replay(&self, ctx: &Context, job: &mut Job) -> Result<()> {
        let p = Partition::new(TOPIC, 0);
        loop {
            let view = self.view.read().unwrap();
            let start = view.head.count;
            if view.end(&self.node)? == start {
                return Ok(());
            }
            drop(view);
            let page = self.node.read_batch(
                ctx,
                &p,
                start as i64,
                Limits {
                    records: 512,
                    bytes: 2 << 20,
                },
                false,
            )?;
            if page.records.is_empty() {
                return Err(invalid("missing memory suffix"));
            }
            self.apply(&page.records, job, false)?;
            if let Some(p) = self.current.lock().unwrap().as_mut() {
                for r in &page.records {
                    if p.head.count == r.offset as u64 {
                        p.apply(r)?
                    }
                }
            }
        }
    }
    fn publish_runs(&self, runs: &[Arc<Run>]) -> Result<()> {
        disk::publish_manifest(&self.root, runs, &self.stats, &self.stats.recovery.lock().unwrap())
    }
    fn compact(&self, job: &mut Job, drain: bool) -> Result<()> {
        #[cfg(all(test, feature = "native-live"))]
        if job.publishing {
            return Ok(());
        }
        loop {
            // Each worker owns a disjoint interval. The publisher alone
            // replaces inputs in the latest manifest, in either finish order.
            for deep in [false, true] {
                if (if deep { &job.deep } else { &job.merge }).is_some() {
                    continue;
                }
                let other = if deep { job.merge.as_ref() } else { job.deep.as_ref() };
                let view = self.view.read().unwrap();
                #[cfg(feature = "codec-probe")]
                let single = {
                    static SINGLE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
                    *SINGLE.get_or_init(|| std::env::var_os("TRIAL_SINGLE_MERGE").is_some())
                };
                #[cfg(not(feature = "codec-probe"))]
                let single = false;
                let plan = if single {
                    if deep || other.is_some() {
                        continue;
                    }
                    disk::merge::group(&view.runs)
                } else {
                    disk::merge::available(&view.runs, deep, other)
                };
                let Some(inputs) = plan else {
                    continue;
                };
                drop(view);
                let parts = inputs.clone();
                let root = self.root.clone();
                let stats = self.stats.clone();
                let handle = std::thread::Builder::new()
                    .name(if deep { "dost-deep" } else { "dost-l0" }.into())
                    .spawn(move || {
                        #[cfg(feature = "lab-heap")]
                        let _tag = crate::heap4213::enter(4);
                        disk::merge::merge(&root, &parts, &stats)
                    })
                    .map_err(from_io)?;
                let slot = if deep { &mut job.deep } else { &mut job.merge };
                *slot = Some(Compaction { inputs, handle });
            }
            if job.merge.is_none() && job.deep.is_none() {
                return Ok(());
            }
            if !drain
                && ![&job.merge, &job.deep]
                    .into_iter()
                    .flatten()
                    .any(|j| j.handle.is_finished())
            {
                return Ok(());
            }
            self.install_merge(job)?;
        }
    }
    fn install_merge(&self, job: &mut Job) -> Result<()> {
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        let t = Instant::now();
        let take_deep = job.merge.is_none()
            || (job.deep.as_ref().is_some_and(|t| t.handle.is_finished())
                && !job.merge.as_ref().is_some_and(|t| t.handle.is_finished()));
        let task = if take_deep { job.deep.take() } else { job.merge.take() }.ok_or_else(limit)?;
        let run = stage!(9, task.handle.join().map_err(|_| invalid("merge worker panicked"))??);
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        let joined = Instant::now();
        let mut runs = self.view.read().unwrap().runs.clone();
        let n = task.inputs.len();
        let i = runs
            .windows(n)
            .position(|group| group.iter().zip(&task.inputs).all(|(a, b)| Arc::ptr_eq(a, b)))
            .ok_or_else(|| invalid("merge inputs changed"))?;
        runs.splice(i..i + n, [Arc::new(run)]);
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        let publish = Instant::now();
        self.publish_runs(&runs)?;
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        let published = Instant::now();
        self.view.write().unwrap().runs = runs;
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        let installed = Instant::now();
        disk::merge::retire(&self.root, &task.inputs)?;
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        if std::env::var_os("TRIAL_PRESSURE").is_some() {
            eprintln!(
                "install level={} join_ns={} prepare_ns={} manifest_ns={} swap_ns={} retire_ns={}",
                task.inputs[0].level,
                (joined - t).as_nanos(),
                (publish - joined).as_nanos(),
                (published - publish).as_nanos(),
                (installed - published).as_nanos(),
                installed.elapsed().as_nanos()
            );
        }
        Ok(())
    }
    fn join(&self, job: &mut Job) -> Result<()> {
        if let Some(j) = job.flush.take() {
            let run = stage!(8, j.join().map_err(|_| invalid("seal worker panicked"))??);
            let mut runs = self.view.read().unwrap().runs.clone();
            runs.push(run);
            #[cfg(not(all(test, feature = "native-live")))]
            let published = false;
            #[cfg(all(test, feature = "native-live"))]
            let mut published = false;
            #[cfg(all(test, feature = "native-live"))]
            if std::mem::take(&mut job.publishing) {
                *self.clock.lock().unwrap() = Instant::now();
                published = true;
            }
            if !published {
                self.publish_runs(&runs)?;
            }
            let mut v = self.view.write().unwrap();
            v.runs = runs;
            let retired = v.frozen.take();
            drop(v);
            drop(retired);
        }
        if self.view.read().unwrap().frozen.is_some() {
            return Err(invalid("failed seal, reopen writer"));
        }
        self.compact(job, false)
    }
    fn freeze(&self, job: &mut Job) -> Result<()> {
        self.freeze_mode(job, false)
    }
    fn freeze_mode(&self, job: &mut Job, _checkpoint: bool) -> Result<()> {
        self.join(job)?;
        if self.view.read().unwrap().active.is_empty() {
            return Ok(());
        }
        // Reserve one slot before taking the frozen table. Only the hard
        // fan-out limit can force a foreground wait on a running compaction.
        while at_pressure(&self.view.read().unwrap().runs) {
            #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
            let wait = Instant::now();
            self.install_merge(job)?;
            #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
            if std::env::var_os("TRIAL_PRESSURE").is_some() {
                eprintln!(
                    "pressure_install_ns={} after_install_runs={}",
                    wait.elapsed().as_nanos(),
                    self.view.read().unwrap().runs.len()
                );
            }
            self.compact(job, false)?;
        }
        #[cfg(all(test, feature = "native-live"))]
        let checkpoint = if _checkpoint {
            Some(disk::FrozenCheckpoint::capture(self)?)
        } else {
            None
        };
        #[cfg(all(test, feature = "native-live"))]
        {
            job.publishing = _checkpoint;
        }
        let mut v = self.view.write().unwrap();
        if v.active.is_empty() {
            return Ok(());
        }
        let m = Arc::new(std::mem::take(&mut v.active));
        v.charge = 0;
        v.frozen = Some(m.clone());
        let root = self.root.clone();

        let stats = self.stats.clone();
        let chain = v.head.chain;
        let cache = v.cache.clone();
        job.flush = Some(
            std::thread::Builder::new()
                .name("dost-flush".into())
                .spawn(move || {
                    #[cfg(feature = "lab-heap")]
                    let _tag = crate::heap4213::enter(3);
                    let run = disk::seal(&root, &m, chain, cache, &stats)?;
                    #[cfg(all(test, feature = "native-live"))]
                    if let Some(cp) = checkpoint {
                        cp.install(&root, &stats, run.clone())?;
                    }
                    Ok(run)
                })
                .map_err(from_io)?,
        );
        Ok(())
    }
    fn apply(&self, records: &[Record], job: &mut Job, prepared: bool) -> Result<()> {
        self.apply_bound429(
            records,
            job,
            prepared,
            #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
            &[],
        )
    }
    #[allow(clippy::type_complexity)] // carried v42.28 code, kept as delivered
    fn apply_bound429(
        &self,
        records: &[Record],
        job: &mut Job,
        prepared: bool,
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))] links: &[Option<(
            u64,
            [u8; 32],
            [u8; 32],
        )>],
    ) -> Result<()> {
        // The publisher mutex serializes all builders. Construct an immutable
        // mini-index on a private snapshot, then publish both in one critical section.
        let (mut head, mut charge) = {
            let v = self.view.read().unwrap();
            (
                Snapshot {
                    count: v.head.count,
                    chain: v.head.chain,
                },
                v.charge,
            )
        };
        #[cfg(feature = "native-live")]
        let mut shape = self.shape.lock().unwrap();
        #[cfg(feature = "native-live")]
        let mut hints = self.hints.lock().unwrap();
        let mut batch = Mem::default();
        // The index is read only by the codec-probe link hints.
        #[allow(clippy::unused_enumerate_index)]
        for (_index, r) in records.iter().enumerate() {
            if r.offset < head.count as i64 {
                continue;
            }
            let value = r.value.get().ok_or_else(|| corrupt(r))?;
            if !prepared {
                admission(value)?
            }
            if charge + batch.charge > 0 && charge + batch.charge + 4096 + value.len() * 104 > TARGET {
                self.publish_table(std::mem::take(&mut batch), &head);
                self.freeze(job)?;
                charge = 0;
            }
            #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
            let add_start = CLOCK_ROWS.get().then(Instant::now);
            batch.add(
                &mut head,
                r,
                prepared,
                #[cfg(feature = "native-live")]
                &mut shape,
                #[cfg(feature = "native-live")]
                if prepared { hints.as_mut() } else { None },
                #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
                links.get(_index).copied().flatten(),
                #[cfg(test)]
                None,
            )?;
            #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
            if let Some(add_start) = add_start {
                let mut v = DETAIL.get();
                v[2] += add_start.elapsed().as_nanos() as u64;
                DETAIL.set(v);
            }
        }
        self.publish_table(batch, &head);
        if self.view.read().unwrap().charge >= TARGET {
            self.freeze(job)?;
        }
        Ok(())
    }
    fn publish_table(&self, batch: Mem, head: &Snapshot) {
        if batch.docs.is_empty() {
            return;
        }
        let mut v = self.view.write().unwrap();
        v.charge += batch.charge;
        // Only absorb tiny updates. Large batches are always pointer-sized publications.
        if batch.docs.len() <= 8 && batch.charge <= 16384 {
            if let Some(last) = v
                .active
                .last_mut()
                .filter(|m| m.docs.len() + batch.docs.len() <= 256 && m.charge < TARGET / 8)
            {
                let base = last.docs.len() as u32;
                last.docs.extend(batch.docs);
                last.charge += batch.charge;
                for (k, list) in batch.terms {
                    last.terms
                        .entry(k)
                        .or_default()
                        .extend(list.into_iter().map(|i| base + i));
                }
                for (k, n) in batch.masks {
                    let val = last.masks.entry(k).or_default();
                    *val = (*val).max(n);
                }
            } else {
                v.active.push(batch)
            }
        } else {
            v.active.push(batch)
        }
        v.head.count = head.count;
        v.head.chain = head.chain;
    }
    /// As with Node::publish_batch, retry partial failures with the same producer IDs.
    pub fn publish_batch(&self, ctx: &Context, items: Vec<PreparedPut>) -> Result<Vec<i64>> {
        self.publish_inner(
            ctx,
            items,
            #[cfg(feature = "native-live")]
            None,
        )
    }
    fn publish_inner(
        &self,
        ctx: &Context,
        items: Vec<PreparedPut>,
        #[cfg(feature = "native-live")] capture: Option<&mut Vec<Record>>,
    ) -> Result<Vec<i64>> {
        let mut job = self.worker.lock().unwrap();
        if job.flush.as_ref().is_some_and(|j| j.is_finished()) || job.flush.is_none() {
            self.join(&mut job)?
        } else {
            self.compact(&mut job, false)?
        }
        let delay = pace(self.view.read().unwrap().runs.iter().filter(|r| r.level == 0).count());
        if delay > 0 {
            std::thread::sleep(std::time::Duration::from_micros(delay))
        }
        self.replay(ctx, &mut job)?;
        // Bound the node batch and its returned record copies independently of the record count.
        if items.len() > 1024
            || items
                .iter()
                .map(|p| p.0.value.as_ref().map_or(0, Vec::len))
                .sum::<usize>()
                > 4 << 20
        {
            return Err(limit());
        }
        for p in &items {
            admission(p.0.value.as_deref().ok_or_else(|| invalid("empty prepared value"))?)?
        }
        let batch: Vec<_> = items
            .into_iter()
            .map(|p| Publication {
                topic: TOPIC.into(),
                message: p.0,
            })
            .collect();
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        let core = dostoevsky_core::seglayer::probe::timer(16);
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let probe_before = dostoevsky_core::sync::journal_probe();
        let wal_started = Instant::now();
        let records = stage!(0, self.node.publish_batch(ctx, &batch)?);
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        {
            let (n, dt) = dostoevsky_core::sync::journal_probe();
            LAB_TIMES.set([
                wal_started.elapsed().as_nanos() as u64,
                n - probe_before.0,
                dt - probe_before.1,
                0,
            ]);
        }
        if std::env::var_os("DOST_PROFILE").is_some() {
            eprintln!("wal_commit_ms={:.3}", wal_started.elapsed().as_secs_f64() * 1000.);
        }
        #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
        drop(core);
        // Resolve these extents once, before the next core batch takes the node lock.
        // The optimisation is optional, including on replay and deduplicated batches.
        let first = self.view.read().unwrap().head.count as i64;
        if let Some(last) = records.iter().map(|r| r.offset).max().filter(|x| *x >= first) {
            if let Ok(window) = self.node.pin_window(ctx, &Partition::new(TOPIC, 0), first, last + 1) {
                let mut recent = self.recent.write().unwrap();
                recent.insert(0, Arc::new(window));
                recent.truncate(2);
            }
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let apply_clock = {
            DETAIL.set([0; 3]);
            Instant::now()
        };
        stage!(1, self.apply(&records, &mut job, true)?);
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        {
            let mut parts = LAB_TIMES.get();
            parts[3] = apply_clock.elapsed().as_nanos() as u64;
            LAB_TIMES.set(parts);
        }
        // Background seals may advance only the lexical cut. Force a common
        // checkpoint periodically even when the owner never calls flush.
        let delta = self
            .node
            .segmented_bytes()?
            .saturating_sub(self.stats.last_checkpoint.load(std::sync::atomic::Ordering::Relaxed));
        let elapsed = self.clock.lock().unwrap().elapsed();
        if checkpoint_due(delta, elapsed) {
            #[cfg(all(feature = "codec-probe", feature = "index-codecs"))]
            let _cp = dostoevsky_core::seglayer::probe::timer(17);
            stage!(2, self.finish_checkpoint(&mut job)?);
        }
        let offsets = records.iter().map(|r| r.offset).collect();
        #[cfg(feature = "native-live")]
        if let Some(dst) = capture {
            *dst = records;
        }
        Ok(offsets)
    }
    pub fn search(&self, ctx: &Context, terms: &[&str], prefix: &str, k: usize) -> Result<LivePage> {
        let view = self.view.read().unwrap();
        view.search(ctx, terms, prefix, k)
    }
    pub fn fetch_checked(&self, page: &LivePage, ctx: &Context) -> Result<Vec<Vec<u8>>> {
        let windows = self.recent.read().unwrap().clone();
        fetch_recent(&page.snapshot, &page.results, &self.node, ctx, &windows)
    }
    /// Seal all indexed rows. A partially failed node batch must first be retried.
    pub fn flush(&self) -> Result<()> {
        let mut job = self.worker.lock().unwrap();
        let started = Instant::now();
        self.finish_checkpoint(&mut job)?;
        let checkpoint = started.elapsed();
        self.compact(&mut job, true)?;
        if std::env::var_os("DOST_PROFILE").is_some() {
            eprintln!(
                "history_checkpoint_ms={:.3} history_compact_ms={:.3}",
                checkpoint.as_secs_f64() * 1000.,
                (started.elapsed() - checkpoint).as_secs_f64() * 1000.
            );
        }
        #[cfg(all(feature = "native-live", not(feature = "disk-live")))]
        {
            let mut guard = self.current.lock().unwrap();
            if let Some(p) = guard.as_mut().filter(|p| p.disk) {
                disk::merge::native::Native::ensure(
                    &mut p.native,
                    &self.root,
                    &self.view.read().unwrap(),
                    &Context::background(),
                )?;
            }
        }
        Ok(())
    }
    fn finish_checkpoint(&self, job: &mut Job) -> Result<()> {
        self.freeze(job)?;
        self.join(job)?;
        self.view.read().unwrap().check(&self.node)?;
        disk::checkpoint(self)
    }
}
impl Drop for SegmentWriter {
    fn drop(&mut self) {
        if let Ok(job) = self.worker.get_mut() {
            if let Some(j) = job.flush.take() {
                let _ = j.join();
            }
            for j in [job.merge.take(), job.deep.take()].into_iter().flatten() {
                let _ = j.handle.join();
            }
        }
        #[cfg(feature = "native-live")]
        if let Some(job) = self.delta_job.get_mut().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = job.join();
        }
        let _ = self.node.close();
    }
}

#[cfg(test)]
mod tests {
    #[cfg(all(feature = "native-live", not(feature = "disk-live")))]
    #[test]
    fn native_delta_reuses_unaffected_shards() {
        use std::os::unix::fs::MetadataExt;
        let root = temp_store_dir("native-reuse");
        let ctx = Context::background();
        let w = SegmentWriter::open(&root, &ctx).unwrap();
        *w.current.lock().unwrap() = Some(current::Projection::on_disk());
        for (k, body) in [("a", "old"), ("b", "retained")] {
            w.publish_batch(&ctx, vec![put(k, body, 2)]).unwrap();
            w.flush().unwrap();
        }
        let files = |id: u64| w.root.join(format!("current-{id:016x}.live"));
        let prior = [File::open(files(0)).unwrap(), File::open(files(1)).unwrap()];
        w.publish_batch(&ctx, vec![put("a", "replacement", 3)]).unwrap();
        w.flush().unwrap();
        assert_ne!(
            prior[0].metadata().unwrap().ino(),
            fs::metadata(files(0)).unwrap().ino()
        );
        assert_eq!(
            prior[1].metadata().unwrap().ino(),
            fs::metadata(files(1)).unwrap().ino()
        );
        let mut live = w.current_index();
        assert_eq!(live.refresh(&ctx).unwrap(), 2);
        assert!(live.search(&ctx, &["old"], "", 1).unwrap().results.is_empty());
        for (body, n) in [("---\nsupersedes_offset: 2\n---\nreject", 1), ("stale", 2)] {
            w.publish_batch(&ctx, vec![put("a", body, n)]).unwrap();
            w.flush().unwrap();
            assert_eq!(live.refresh(&ctx).unwrap(), 1);
            assert_eq!(live.search(&ctx, &["retained"], "", 1).unwrap().results[0].offset, 1);
        }
        drop(w);
        dostoevsky_core::goos::remove_all(&root).unwrap();
    }
    #[test]
    fn oldest_carry_and_fragmented_level_recovery() {
        let root = temp_store_dir("fragment");
        let c = Context::background();
        let w = SegmentWriter::open(&root, &c).unwrap();
        w.publish_batch(&c, vec![put("a", "match", 1)]).unwrap();
        let mut m = w.view.write().unwrap().active.pop().unwrap();
        let mut runs = vec![];
        for i in 0..32 {
            m.docs[0].0.offset = i;
            let run = disk::seal(&w.root, std::slice::from_ref(&m), [0; 32], Default::default(), &w.stats).unwrap();
            runs.push(run)
        }
        assert_eq!(disk::merge::group(&runs[..9]).unwrap()[0].start, 0);
        for (i, r) in runs.iter_mut().enumerate() {
            Arc::get_mut(r).unwrap().level = (i % 2) as u8;
        }
        assert!(disk::merge::group(&runs[..31]).is_none());
        let parts = disk::merge::group(&runs).unwrap();
        let parent = disk::merge::merge(&w.root, &parts, &w.stats).unwrap();
        assert_eq!(parent.level, 2);
        assert_eq!(parent.postings(b"match").unwrap(), (0..8).collect::<Vec<u32>>());
        drop(w);
        dostoevsky_core::goos::remove_all(&root).unwrap()
    }
    #[test]
    fn dense_ranked_prefix_continuation_and_merged_order() {
        let root = temp_store_dir("dense-rank");
        let c = Context::background();
        let w = SegmentWriter::open(&root, &c).unwrap();
        for batch in 0..9 {
            let n = if batch == 0 { 4097 } else { 130 };
            for start in (0..n).step_by(512) {
                w.publish_batch(
                    &c,
                    (start..n.min(start + 512))
                        .map(|i| put(&format!("k{}-{i:05}", 9 - batch), "dense common", 1))
                        .collect(),
                )
                .unwrap();
            }
            if batch != 8 {
                w.flush().unwrap();
            }
            #[cfg(feature = "ordered-runs")]
            if batch == 7 {
                let view = w.view.read().unwrap();
                assert_eq!(view.runs.len(), 1);
                assert_eq!(view.runs[0].groups.len(), 1);
            }
            if batch == 0 {
                let v = w.view.read().unwrap();
                assert_eq!(v.runs.len(), 1);
                let mut hinted = 0;
                v.runs[0]
                    .ranked(b"dense", |_, h| {
                        hinted += usize::from(h.is_some());
                        Ok(true)
                    })
                    .unwrap();
                assert_eq!(hinted, 101);
            }
            let n = 4097 + batch * 130;
            for k in [0, 100, 101, 102, n] {
                let got = w.search(&c, &["dense"], "", k).unwrap();
                assert_eq!(got.results.len(), k);
                assert_eq!(got.results, w.search(&c, &["common", "dense"], "", k).unwrap().results);
                if k > 0 {
                    assert_eq!(got.results[0].key, format!("p/s/k{}-00000", 9 - batch));
                }
            }
            assert_eq!(
                w.search(&c, &["dense"], "p/s/k9-04096", 1).unwrap().results[0].offset,
                4096
            );
        }
        drop(w);
        dostoevsky_core::goos::remove_all(&root).unwrap();
    }
    #[cfg(all(feature = "native-live", not(feature = "disk-live")))]
    #[test]
    fn retract_ties_never_restores_a_lower_order() {
        let root = temp_store_dir("ties");
        let c = Context::background();
        let w = SegmentWriter::open(&root, &c).unwrap();
        *w.current.lock().unwrap() = Some(current::Projection::on_disk());
        let mut live = w.current_index();
        for (key, text, n, wanted) in [
            ("a", "task draft", 1, vec![0]),
            ("a", "task pending", 2, vec![1]),
            ("a", "task approved", 3, vec![2]),
            ("a", "task sibling", 3, vec![2, 3]),
            ("b", "---\nsupersedes_offset: 2\n---\nfirst", 1, vec![3]),
            ("b", "---\nsupersedes_offset: 3\n---\nsecond", 2, vec![]),
            ("a", "task late", 2, vec![]),
            ("c", "---\nsupersedes_offset: 5\n---\nthird", 1, vec![]),
            ("a", "task replacement", 4, vec![8]),
        ] {
            w.publish_batch(&c, vec![put(key, text, n)]).unwrap();
            w.flush().unwrap();
            let actual = live.search(&c, &["task"], "", 20).unwrap();
            assert_eq!(actual.results, w.search(&c, &["task"], "", 20).unwrap().results);
            let mut got: Vec<_> = actual.results.iter().map(|x| x.offset).collect();
            got.sort_unstable();
            assert_eq!(got, wanted);
        }
        drop(w);
        dostoevsky_core::goos::remove_all(&root).unwrap();
    }
    #[cfg(all(feature = "native-live", not(feature = "disk-live")))]
    #[test]
    fn native_bottom_merge_and_chain_change() {
        let root = temp_store_dir("native");
        let c = Context::background();
        let w = SegmentWriter::open(&root, &c).unwrap();
        *w.current.lock().unwrap() = Some(current::Projection::on_disk());
        let mut live = w.current_index();
        for (key, text, n) in [
            ("a", "---\nstate_key: auth\n---\nvisible older", 3),
            ("b", "---\nstate_key: auth\n---\nvisible newer", 1),
            ("a", "---\nsupersedes_offset: 1\n---\nvisible stale", 2),
            ("a", "visible winner", 4),
            ("a", "visible winner second", 4),
            ("c", "visible third", 1),
            ("d", "visible fourth", 1),
            ("e", "visible fifth", 1),
        ] {
            w.publish_batch(&c, vec![put(key, text, n)]).unwrap();
            w.flush().unwrap();
            for term in ["older", "winner", "stale", "newer", "visible"] {
                assert_eq!(
                    live.search(&c, &[term], "", 200).unwrap().results,
                    w.search(&c, &[term], "", 200).unwrap().results
                );
            }
        }
        assert_eq!(live.refresh(&c).unwrap(), 5);
        assert_eq!(
            live.search(&c, &["visible", "winner"], "p/s/a", 9)
                .unwrap()
                .results
                .len(),
            2
        );
        let path = w.root.join("current-0000000000000000.live");
        drop(w);
        let f = fs::OpenOptions::new().write(true).open(&path).unwrap();
        use std::os::unix::fs::FileExt;
        f.write_all_at(b"broken", 0).unwrap();
        drop(f);
        let w = SegmentWriter::open(&root, &c).unwrap();
        assert!(w.current_index().search(&c, &["visible"], "", 8).is_err());
        drop(w);
        fs::remove_file(path).unwrap();
        let w = SegmentWriter::open(&root, &c).unwrap();
        assert_eq!(w.current_index().refresh(&c).unwrap(), 5);
        drop(w);
        dostoevsky_core::goos::remove_all(&root).unwrap()
    }
    use super::super::tests::temp_store_dir;
    use super::*;
    pub(super) fn put(k: &str, s: &str, order: u64) -> PreparedPut {
        let h = sha256::hex(&sha256::digest(s.as_bytes()));
        PreparedPut::from_bytes(&format!("p/s/{k}/r/{h}"), &h, s.as_bytes(), order, "doc").unwrap()
    }
    #[test]
    fn ranked_postings_keep_lexical_ties_and_later_leaf_winners() {
        let root = temp_store_dir("ranked");
        let c = Context::background();
        let w = SegmentWriter::open(&root, &c).unwrap();
        for i in (0..8).rev() {
            let rows = (0..16)
                .rev()
                .map(|j| put(&format!("leaf{i}-{j}"), "shared alpha", 1))
                .collect();
            w.publish_batch(&c, rows).unwrap();
            w.flush().unwrap();
        }
        let expected = w.search(&c, &["shared", "alpha"], "", 9).unwrap();
        let got = w.search(&c, &["shared"], "", 9).unwrap();
        assert_eq!(expected.results, got.results);
        assert_eq!(got.results[0].key, "p/s/leaf0-0");
        assert_eq!(got.results[2].key, "p/s/leaf0-10");
        assert_eq!(w.fetch_checked(&got, &c).unwrap().len(), 9);
        assert_eq!(
            w.search(&c, &["shared"], "p/s/leaf4-3", 1).unwrap().results[0].key,
            "p/s/leaf4-3"
        );
        w.publish_batch(
            &c,
            vec![put("a", "shared alpha one", 1), put("a", "shared alpha two", 1)],
        )
        .unwrap();
        w.flush().unwrap();
        drop(w);
        let w = SegmentWriter::open(&root, &c).unwrap();
        assert_eq!(
            w.search(&c, &["shared"], "", 2).unwrap().results,
            w.search(&c, &["shared", "alpha"], "", 2).unwrap().results
        );
        assert!(w.search(&c, &["shared"], "", 0).unwrap().results.is_empty());
        assert_eq!(run_budget(2), 32);
        assert!(run_budget(5) > 42);
        dostoevsky_core::goos::remove_all(&root).unwrap()
    }
    #[cfg(feature = "disk-live")]
    #[test]
    fn disk_current_purge_rebuild_and_stale_state_parity() {
        let root = temp_store_dir("live-only");
        let c = Context::background();
        let w = SegmentWriter::open(&root, &c).unwrap();
        *w.current.lock().unwrap() = Some(current::Projection::on_disk());
        let mut live = w.current_index();
        for (key, body, n) in [
            ("a", "---\nstate_key: auth\n---\nvisible older", 3),
            ("b", "---\nstate_key: auth\n---\nvisible newer", 1),
            ("a", "---\nsupersedes_offset: 1\n---\nvisible stale", 2),
            ("a", "visible winner", 4),
            ("a", "visible winner second", 4),
            ("c", "visible third", 1),
        ] {
            w.publish_batch(&c, vec![put(key, body, n)]).unwrap();
            for q in ["visible", "older", "newer", "winner", "stale"] {
                assert_eq!(
                    live.search(&c, &[q], "", 10).unwrap().results,
                    w.search(&c, &[q], "", 10).unwrap().results
                );
            }
        }
        assert_eq!(live.refresh(&c).unwrap(), 3);
        assert_eq!(
            live.search(&c, &["visible", "winner"], "p/s/a", 9)
                .unwrap()
                .results
                .len(),
            2
        );
        w.flush().unwrap();
        let path = w.root.join("current-v1.sqlite");
        drop(w);
        fs::remove_file(path).unwrap();
        let w = SegmentWriter::open(&root, &c).unwrap();
        assert_eq!(w.current_index().refresh(&c).unwrap(), 3);
        drop(w);
        dostoevsky_core::goos::remove_all(root).unwrap();
    }
    #[test]
    fn disk_current_counts_visible_records_across_seal() {
        let dir = temp_store_dir("disk-current");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        w.publish_batch(&c, vec![put("a", "old", 1), put("b", "keep", 1)])
            .unwrap();
        w.flush().unwrap();
        w.publish_batch(
            &c,
            vec![put("a", "fresh", 2), put("z", "---\nsupersedes_offset: 1\n---\nend", 1)],
        )
        .unwrap();
        let mut cur = w.current_index();
        w.current.lock().unwrap().as_mut().unwrap().disk = true;
        for _ in 0..2 {
            assert_eq!(cur.refresh(&c).unwrap(), 2);
            for term in ["old", "keep", "fresh", "end"] {
                assert_eq!(
                    cur.search(&c, &[term], "", 5).unwrap().results.len(),
                    usize::from(matches!(term, "fresh" | "end"))
                );
            }
            w.flush().unwrap();
        }
        drop(w);
        let w = SegmentWriter::open(&dir, &c).unwrap();
        assert!(w.current.lock().unwrap().as_ref().unwrap().disk);
        assert_eq!(w.current_index().refresh(&c).unwrap(), 2);
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
    #[test]
    fn staggered_recovery_preserves_missing_heads_and_detects_damage() {
        let dir = temp_store_dir("recover-staggered");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        w.publish_batch(
            &c,
            vec![put("k", "old", 5), put("x", "---\nsupersedes_offset: 0\n---\ndone", 1)],
        )
        .unwrap();
        assert_eq!(w.current_index().refresh(&c).unwrap(), 1);
        w.flush().unwrap();
        w.publish_batch(&c, vec![put("k", "stale", 3)]).unwrap();
        {
            let mut job = w.worker.lock().unwrap();
            w.freeze(&mut job).unwrap();
            w.join(&mut job).unwrap();
        }
        w.publish_batch(&c, vec![put("z", "new", 1)]).unwrap();
        drop(w);
        let w = SegmentWriter::open(&dir, &c).unwrap();
        assert_eq!(w.view.read().unwrap().cut(), 3);
        assert_eq!(w.current.lock().unwrap().as_ref().unwrap().head.count, 4);
        let mut current = w.current_index();
        assert_eq!(current.refresh(&c).unwrap(), 2);
        for term in ["old", "stale", "done", "new"] {
            assert_eq!(
                w.search(&c, &[term], "", 8).unwrap().results,
                current.search(&c, &[term], "", 8).unwrap().results
            );
        }
        w.flush().unwrap();
        drop(w);
        let path = dir.join(REL).join("live-0000000000000004.bin");
        let mut data = fs::read(&path).unwrap();
        data[21] ^= 1;
        fs::write(path, data).unwrap();
        assert!(SegmentWriter::open(&dir, &c).is_err());
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
    #[test]
    fn timed_rotation18() {
        for page in [4096, 16384] {
            let dir = temp_store_dir("slow18");
            let c = Context::background();
            let w = SegmentWriter::open(&dir, &c).unwrap();
            assert!(!checkpoint_due(page, std::time::Duration::ZERO));
            assert!(checkpoint_due(page, std::time::Duration::from_secs(11)));
            *w.clock.lock().unwrap() = Instant::now() - std::time::Duration::from_secs(11);
            w.publish_batch(&c, vec![put("k", "former", 1)]).unwrap();
            assert!(w.view.read().unwrap().active.is_empty());
            w.publish_batch(&c, vec![put("k", "latest", 2)]).unwrap();
            w.flush().unwrap();
            drop(w);
            let w = SegmentWriter::open(&dir, &c).unwrap();
            assert_eq!(w.search(&c, &["latest"], "", 1).unwrap().results.len(), 1);
            drop(w);
            dostoevsky_core::goos::remove_all(&dir).unwrap();
        }
    }
    #[test]
    fn coalesced_singletons_and_current_projection_agree_across_reopen() {
        let dir = temp_store_dir("current-tiny");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        let mut live = w.current_index();
        // Isolate coalescing from the real time checkpoint. Slow fsync on
        // Darwin can legitimately rotate this table before the 513th put.
        for i in 0..513 {
            *w.clock.lock().unwrap() = Instant::now() + std::time::Duration::from_secs(60);
            w.publish_batch(&c, vec![put("k", &format!("item token{i}"), i + 1)])
                .unwrap();
        }
        *w.clock.lock().unwrap() = Instant::now();
        let lengths: Vec<_> = w.view.read().unwrap().active.iter().map(|m| m.docs.len()).collect();
        assert_eq!(lengths, [256, 256, 1]);
        assert_eq!(live.refresh(&c).unwrap(), 1);
        let pinned = live.search(&c, &["token512"], "", 2).unwrap();
        assert_eq!(pinned.results.len(), 1);
        w.publish_batch(
            &c,
            vec![
                put("k", "item tied", 513),
                put("b", "---\nstate_key: auth\n---\nitem", 1),
            ],
        )
        .unwrap();
        assert_eq!(live.refresh(&c).unwrap(), 3);
        w.publish_batch(
            &c,
            vec![put(
                "k",
                "---\nstate_key: auth\nsupersedes_offset: 512\n---\nitem stale",
                1,
            )],
        )
        .unwrap();
        assert_eq!(live.refresh(&c).unwrap(), 1);
        assert_eq!(w.fetch_checked(&pinned, &c).unwrap()[0], b"item token512");
        w.flush().unwrap();
        let disk = w.search(&c, &["item"], "", 5).unwrap();
        assert_eq!(disk.results, live.search(&c, &["item"], "", 5).unwrap().results);
        drop(w);
        let w = SegmentWriter::open(&dir, &c).unwrap();
        assert_eq!(
            disk.results,
            w.current_index().search(&c, &["item"], "", 5).unwrap().results
        );
        drop(w);
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
    #[test]
    fn partial_checkpoint_runs_cannot_block_tier_carries() {
        let dir = temp_store_dir("tier-skew");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        for i in 0..8 {
            let n = if i % 2 == 0 { 1 } else { 128 };
            w.publish_batch(&c, (0..n).map(|j| put(&format!("s{i}x{j}"), "match", 1)).collect())
                .unwrap();
            w.flush().unwrap();
        }
        assert_eq!(w.index_stats().0, 1);
        assert_eq!(w.search(&c, &["match"], "", 600).unwrap().results.len(), 516);
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
    #[test]
    fn intermediate_merge_preserves_external_masks_and_retired_reader() {
        let dir = temp_store_dir("tier-retain");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        w.publish_batch(
            &c,
            vec![
                put("old", "match old", 1),
                put("state", "---\nstate_key: auth\n---\nmatch", 1),
                put("rev", "match", 1),
            ],
        )
        .unwrap();
        w.flush().unwrap();
        // Promote the prefix separately, leaving its targets outside the suffix merge.
        for i in 0..7 {
            w.publish_batch(&c, vec![put(&format!("filler{i}"), "other", 1)])
                .unwrap();
            w.flush().unwrap();
        }
        assert_eq!(w.index_stats().0, 1);
        let mut pinned = None;
        for i in 0..8 {
            let mut batch: Vec<_> = (0..128)
                .map(|j| put(&format!("k{}x{j}", 7 - i), &format!("match tag{j}"), 1))
                .collect();
            if i == 7 {
                batch.extend([
                    put("delete", "---\nsupersedes_offset: 0\n---\ngone", 1),
                    put("later", "---\nstate_key: auth\n---\ngone", 1),
                    put("rev", "new", 2),
                ]);
            }
            w.publish_batch(&c, batch).unwrap();
            w.flush().unwrap();
            if i == 6 {
                let old = disk::load(&w.root).unwrap();
                assert_eq!(old.search(&c, &["match"], "", 2000).unwrap().results.len(), 899);
                pinned = Some(old);
            }
        }
        let (runs, _, merged, _) = w.index_stats();
        assert_eq!(runs, 2);
        assert!(merged > 0);
        let before = pinned.unwrap();
        // Evict cached bytes to force old descriptors to serve the old cut.
        before.cache.lock().unwrap().clear();
        assert_eq!(before.search(&c, &["match"], "", 2000).unwrap().results.len(), 899);
        assert_eq!(w.search(&c, &["match"], "", 2000).unwrap().results.len(), 1024);
        let page = w.search(&c, &["match", "tag1"], "", 2).unwrap();
        assert_eq!(
            page.results.iter().map(|h| h.key.as_str()).collect::<Vec<_>>(),
            ["p/s/k0x1", "p/s/k1x1"]
        );
        let mut wrong = page;
        wrong.results[0].revision_id.push('x');
        assert!(w.fetch_checked(&wrong, &c).is_err());
        drop(w);
        let node = crate::open(&dir).unwrap();
        let fresh = LiveReader::open(&node, &dir).unwrap();
        assert_eq!(fresh.search(&c, &["match"], "", 2000).unwrap().results.len(), 1024);
        scrub(&node, &dir, &c).unwrap();
        node.close().unwrap();
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }

    #[test]
    fn merge_rejects_cached_damage_and_preserves_unmerged_inputs() {
        let dir = temp_store_dir("tier-damage");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        for i in 0..7 {
            w.publish_batch(&c, vec![put(&format!("k{i}"), "match", 1)]).unwrap();
            w.flush().unwrap();
        }
        assert_eq!(w.search(&c, &["match"], "", 10).unwrap().results.len(), 7);
        let manifest = w.root.join(MANIFEST_FILE);
        let path = w.root.join("0000000000000000.run");
        let mut bad = fs::read(&path).unwrap();
        bad[17] ^= 1;
        fs::write(&path, bad).unwrap();
        w.publish_batch(&c, vec![put("k7", "match", 1)]).unwrap();
        assert!(w.flush().is_err());
        // A durable L0 publication may precede the failed merge. No input may retire.
        assert!(manifest.exists());
        assert_eq!(disk::load(&w.root).unwrap().runs.len(), 8);
        assert!(disk::load(&w.root).unwrap().search(&c, &["match"], "", 10).is_err());
        drop(w);
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }

    #[test]
    fn oversize_vocabulary_fails_before_publish() {
        let dir = temp_store_dir("admission");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        let body = (0..125000).map(|i| format!("{i} ")).collect::<String>();
        assert!(w
            .publish_batch(&c, vec![put("large", &body, 1)])
            .unwrap_err()
            .is(Kind::Limit));
        assert_eq!(w.publish_batch(&c, vec![put("small", "alpha", 1)]).unwrap(), [0]);
        drop(w);
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
    #[test]
    fn structural_open_lazy_data_and_uncached_scrub() {
        let dir = temp_store_dir("frames");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        w.publish_batch(&c, vec![put("a", "alpha", 1)]).unwrap();
        w.flush().unwrap();
        drop(w);
        let node = crate::open(&dir).unwrap();
        let path = dir.join(REL).join("0000000000000000.run");
        let manifest = dir.join(REL).join(MANIFEST_FILE);
        let good = fs::read(&path).unwrap();
        let reader = LiveReader::open(&node, &dir).unwrap();
        assert_eq!(reader.search(&c, &["alpha"], "", 1).unwrap().results.len(), 1);
        assert_eq!(scrub(&node, &dir, &c).unwrap(), 1);
        let mut bytes = good.clone();
        bytes[16] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert!(scrub(&node, &dir, &c).is_err());
        let reopened = LiveReader::open(&node, &dir).unwrap();
        assert!(reopened.search(&c, &["alpha"], "", 1).is_err());
        let mut bytes = good.clone();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&path, bytes).unwrap();
        assert!(LiveReader::open(&node, &dir).is_err());
        fs::write(&path, &good[..good.len() - 1]).unwrap();
        assert!(LiveReader::open(&node, &dir).is_err());
        fs::write(&path, good).unwrap();
        let mut bytes = fs::read(&manifest).unwrap();
        bytes[10] ^= 1;
        fs::write(manifest, bytes).unwrap();
        assert!(LiveReader::open(&node, &dir).is_err());
        node.close().unwrap();
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
    #[test]
    fn suffix_replay_dedup_and_cross_run_visibility() {
        let dir = temp_store_dir("runs");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        w.publish_batch(
            &c,
            vec![
                put("a", "---\nstate_key: active\n---\nRed Blue", 1),
                put("b", "red blue", 1),
                put("c", "red blue", 1),
                put("d", "red blue", 1),
            ],
        )
        .unwrap();
        w.flush().unwrap();
        w.publish_batch(
            &c,
            vec![
                put("x", "---\nstate_key: active\n---\ngreen", 1),
                put("y", "---\nsupersedes_offset: 1\n---\ngreen", 1),
                put("c", "green", 2),
            ],
        )
        .unwrap();
        w.publish_batch(&c, (0..600).map(|i| put(&format!("z{i}"), "blue", 1)).collect())
            .unwrap();
        let page = w.search(&c, &["red", "BLUE"], "p/s", 1).unwrap();
        assert_eq!(page.results[0].offset, 3);
        assert_eq!(page.indexed_count, 4);
        drop(w);
        let node = crate::open(&dir).unwrap();
        assert!(LiveReader::open(&node, &dir).is_err());
        node.close().unwrap();
        drop(node);
        let w = SegmentWriter::open(&dir, &c).unwrap();
        assert_eq!(w.publish_batch(&c, vec![put("c", "green", 2)]).unwrap(), [6]);
        assert_eq!(w.search(&c, &["blue"], "", 1000).unwrap().results.len(), 601);
        w.flush().unwrap();
        drop(w);
        let node = crate::open(&dir).unwrap();
        let live = LiveReader::open(&node, &dir).unwrap();
        let sealed = live.search(&c, &["red", "blue"], "", 10).unwrap();
        assert_eq!(sealed.results, page.results);
        assert_eq!(sealed.snapshot, page.snapshot);
        assert_eq!(sealed.indexed_count, 607);
        node.close().unwrap();
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
    #[test]
    #[cfg(feature = "index-codecs")]
    fn compressed_tiers_reopen_and_reject_redirected_frame() {
        compressed_check(false);
        compressed_check(true);
    }
    #[cfg(feature = "index-codecs")]
    fn compressed_check(fast: bool) {
        let dir = temp_store_dir("index-codecs");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        if fast {
            w.compress_merges_lz4()
        } else {
            w.compress_merges()
        }
        for i in 0..64 {
            let batch = (0..4).map(|j| put(&format!("k{i:03}x{j}"), "tag", 1)).collect();
            w.publish_batch(&c, batch).unwrap();
            w.flush().unwrap();
        }
        assert_eq!(w.index_stats().0, 1);
        drop(w);
        let w = SegmentWriter::open(&dir, &c).unwrap();
        let page = w.search(&c, &["tag"], "", 257).unwrap();
        assert_eq!(page.results.len(), 256);
        assert!(scrub(&w.node, &dir, &c).unwrap() > 1);
        let root = w.root.clone();
        let run = w.view.read().unwrap().runs[0].clone();
        assert_eq!(run.level, 2);
        let path = root.join("0000000000000000-0000000000000100-2.run");
        let mut b = fs::read(&path).unwrap();
        assert!(run.footer.starts_with(b"DMRUN006"));
        assert_eq!(run.footer[8], if fast { 2 } else { 1 });
        let pages = scrub(&w.node, &dir, &c).unwrap() as usize;
        let table = b.len() - run.footer.len() - 8 * pages;
        b.copy_within(table + 8..table + 16, table);
        fs::write(path, b).unwrap();
        assert!(scrub(&w.node, &dir, &c).is_err());
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
    #[test]
    fn stalled_merge_allows_flush_and_preserves_new_suffix() {
        assert_eq!([pace(12), pace(13), pace(15), pace(31)], [0, 50, 150, 200]);
        let dir = temp_store_dir("slow-merge");
        let ctx = Context::background();
        let w = SegmentWriter::open(&dir, &ctx).unwrap();
        for i in 0..7 {
            w.publish_batch(&ctx, vec![put(&format!("k{i}"), "tag", 1)]).unwrap();
            w.flush().unwrap();
        }
        let inputs = w.view.read().unwrap().runs.clone();
        let parts = inputs.clone();
        let root = w.root.clone();
        let stats = w.stats.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
            disk::merge::merge(&root, &parts, &stats)
        });
        w.worker.lock().unwrap().merge = Some(Compaction { inputs, handle });
        for i in 7..16 {
            w.publish_batch(&ctx, vec![put(&format!("k{i}"), "tag", 1)]).unwrap();
            w.finish_checkpoint(&mut w.worker.lock().unwrap()).unwrap();
        }
        assert_eq!(disk::load(&w.root).unwrap().cut(), 16);
        assert_eq!(w.index_stats().0, 16);
        tx.send(()).unwrap();
        w.flush().unwrap();
        drop(w);
        let w = SegmentWriter::open(&dir, &ctx).unwrap();
        assert_eq!(w.search(&ctx, &["tag"], "", 32).unwrap().results.len(), 16);
        assert_eq!(w.index_stats().0, 3);
        drop(w);
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
    #[test]
    fn frozen_is_visible_while_sealing_and_after_swap() {
        let dir = temp_store_dir("frozen");
        let c = Context::background();
        let w = SegmentWriter::open(&dir, &c).unwrap();
        w.publish_batch(&c, vec![put("a", "red", 1)]).unwrap();
        w.freeze(&mut w.worker.lock().unwrap()).unwrap();
        assert_eq!(w.search(&c, &["red"], "", 1).unwrap().results[0].offset, 0);
        std::thread::scope(|scope| {
            let q = scope.spawn(|| {
                for _ in 0..50 {
                    let p = w.search(&c, &["red"], "", 2).unwrap();
                    assert!(!p.results.is_empty());
                    assert_eq!(p.results[0].offset, 0);
                }
            });
            w.publish_batch(&c, vec![put("b", "red", 1)]).unwrap();
            w.flush().unwrap();
            q.join().unwrap();
        });
        assert_eq!(w.search(&c, &["red"], "", 2).unwrap().results.len(), 2);
        drop(w);
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
}

use dostoevsky_core::extent::Input;
#[cfg(all(feature = "bundle", any(target_os = "linux", target_os = "macos")))]
pub mod bundle;
type Resolver<'a> = dyn Fn(&Path) -> Result<Input> + 'a;
#[derive(Default)]
struct Source<'a> {
    #[cfg(feature = "native-live")]
    flat_count: Option<u64>,
    #[cfg(feature = "native-live")]
    guided: bool,
    #[cfg(feature = "native-live")]
    collect: Option<&'a std::cell::RefCell<BTreeMap<PathBuf, Vec<u8>>>>,
    defer: bool,
    // Every path is generated by the native loader. A mounted namespace
    // never falls back to the host filesystem on a missing entry.
    resolve: Option<&'a Resolver<'a>>,
}
impl Source<'_> {
    fn open(&self, path: impl AsRef<Path>) -> Result<Input> {
        match self.resolve {
            Some(f) => f(path.as_ref()),
            None => pages::input(path).map_err(from_io),
        }
    }
    fn bytes(&self, path: impl AsRef<Path>, cap: u64) -> Result<Vec<u8>> {
        let f = self.open(path)?;
        if f.byte_len().map_err(from_io)? > cap {
            return Err(limit());
        }
        let mut b = vec![];
        f.cursor(0)
            .map_err(from_io)?
            .take(cap + 1)
            .read_to_end(&mut b)
            .map_err(from_io)?;
        if b.len() as u64 > cap {
            return Err(limit());
        }
        Ok(b)
    }
    fn identity(&self, root: &Path) -> Result<Vec<u8>> {
        if self.resolve.is_some() && root == Path::new("/@dostf001") {
            Ok([b"DMRUN001".as_slice(), &[0; 16]].concat())
        } else {
            disk::identity(root)
        }
    }
}

#[cfg(all(feature = "bundle", any(target_os = "linux", target_os = "macos")))]
use bundle::freeze::retire as retire_export_file;
#[cfg(not(all(feature = "bundle", any(target_os = "linux", target_os = "macos"))))]
use std::fs::remove_file as retire_export_file;

// Native immutable tables only. Keep one generation per handle, check identity
// on first use and reuse the descriptor. Never resolve a portable extent here.
struct DeferredFile {
    path: PathBuf,
    identity: (u64, u64, u64, i64, i64),
    footer: Vec<u8>,
    fd: std::sync::OnceLock<File>,
}
fn stamp(m: &fs::Metadata) -> (u64, u64, u64, i64, i64) {
    use std::os::unix::fs::MetadataExt;
    (m.dev(), m.ino(), m.len(), m.ctime(), m.ctime_nsec())
}
impl dostoevsky_core::extent::ExtentReader for DeferredFile {
    fn byte_len(&self) -> std::io::Result<u64> {
        Ok(self.identity.2)
    }
    fn read_exact_at(&self, buf: &mut [u8], off: u64) -> std::io::Result<()> {
        use std::os::unix::fs::FileExt;
        let bad = || std::io::Error::other("stale deferred table");
        if off.checked_add(buf.len() as u64).is_none_or(|n| n > self.identity.2) {
            return Err(bad());
        }
        if self.fd.get().is_none() {
            let f = File::open(&self.path)?;
            if stamp(&f.metadata()?) != self.identity {
                return Err(bad());
            }
            if !self.footer.is_empty() {
                let mut check = vec![0; self.footer.len()];
                f.read_exact_at(
                    &mut check,
                    self.identity.2.checked_sub(self.footer.len() as u64).ok_or_else(bad)?,
                )?;
                if check != self.footer {
                    return Err(bad());
                }
            }
            let _ = self.fd.set(f);
        }
        self.fd.get().ok_or_else(bad)?.read_exact_at(buf, off)
    }
}
impl Source<'_> {
    fn lazy_native(&self) -> bool {
        self.resolve.is_none() && enabled("DOST_LAZY_FILES")
    }
    fn table(&self, path: &Path, footer: &[u8]) -> Result<Input> {
        if pages::protected(path) || !self.lazy_native() {
            return self.open(path);
        }
        let md = fs::symlink_metadata(path).map_err(from_io)?;
        if !md.is_file() {
            return Err(invalid("expected native file"));
        }
        Ok(Input::Virtual(Arc::new(DeferredFile {
            path: path.into(),
            identity: stamp(&md),
            footer: footer.to_vec(),
            fd: std::sync::OnceLock::new(),
        })))
    }
}

/// Publisher-thread timings for the last successful synthetic publication.
/// The native stage includes the journal sync subset.
#[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
pub fn last_lab_stages() -> [u64; 4] {
    LAB_TIMES.get()
}
