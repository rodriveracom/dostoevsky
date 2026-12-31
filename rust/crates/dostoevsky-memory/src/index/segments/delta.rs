//! Opt-in incremental current-state projection. The journal remains authoritative.
//! Eight-way streaming consolidation retains complete key-state images.
use super::*;
mod backlog;
mod buffered;
mod cluster;
mod counter;
mod debt;
mod exact;
#[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
mod inversion;
#[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
mod lab14;
#[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
mod lab16;
#[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
thread_local! {
 static FUSED16:std::cell::Cell<u64>=const{std::cell::Cell::new(0)};
 static MODE4212:std::cell::Cell<u8>=const{std::cell::Cell::new(0)};
 static SUB4212:std::cell::Cell<[u64;6]>=const{std::cell::Cell::new([0;6])};
}
#[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
fn split4212(at: &mut Option<std::time::Instant>, i: usize) {
    if let Some(before) = at {
        let now = std::time::Instant::now();
        let mut v = SUB4212.get();
        v[i] += (now - *before).as_nanos() as u64;
        SUB4212.set(v);
        *before = now;
    }
}
pub use buffered::BufferedLive;
#[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
pub use buffered::WaveLab;
#[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
thread_local! {static TIMES4211:std::cell::Cell<[u64;5]>=const{std::cell::Cell::new([0;5])};}
#[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
fn add4211(k: usize, t: std::time::Instant) {
    let mut a = TIMES4211.get();
    a[k] += t.elapsed().as_nanos() as u64;
    TIMES4211.set(a);
}
mod directory;
mod forward;
pub(super) mod hints;
#[cfg(test)]
mod immediate;
mod multiget;
#[cfg(feature = "live-arena")]
#[path = "delta/arena.rs"]
mod packed;
#[cfg(not(feature = "live-arena"))]
mod packed;
#[cfg(test)]
mod pipeline;
mod postings;
pub(super) mod semantic;
pub(super) mod store;
#[cfg(test)]
mod verified;
mod versions;
#[cfg(test)]
mod wide;
use postings::Postings;
const MAX_ROW: usize = 16 << 20;
// Row header (8), key namespace (1), UTF-8 key bytes and high order (8).
fn check_ties(key_bytes: usize, count: usize) -> Result<()> {
    let remaining = MAX_ROW
        .checked_sub(17)
        .and_then(|n| n.checked_sub(key_bytes))
        .ok_or_else(limit)?;
    if count > remaining / 8 {
        return Err(limit());
    }
    Ok(())
}
fn bad() -> Error {
    invalid("invalid incremental live view")
}
#[cfg(all(not(feature = "live-arena"), feature = "live-flat"))]
mod flat;
#[cfg(all(not(feature = "live-arena"), feature = "live-flat"))]
type Writes = flat::Tape;
#[cfg(not(any(feature = "live-arena", feature = "live-flat")))]
type Writes = Rows;
#[cfg(feature = "live-flat")]
type FoldMap<K, V> = HashMap<K, V>;
#[cfg(not(feature = "live-flat"))]
type FoldMap<K, V> = BTreeMap<K, V>;
fn post(out: &mut Writes, key: Vec<u8>, off: u64) {
    #[cfg(all(not(feature = "live-arena"), feature = "live-flat"))]
    out.post(&key, off);
    #[cfg(any(feature = "live-arena", not(feature = "live-flat")))]
    write_u64(out.entry(key).or_default(), off);
}
#[cfg(feature = "live-arena")]
type Writes = HashMap<Vec<u8>, Vec<u8>>;
type Rows = BTreeMap<Vec<u8>, Vec<u8>>;
fn sorted(rows: Writes) -> Rows {
    #[cfg(all(not(feature = "live-arena"), feature = "live-flat"))]
    let rows = rows.rows().into_iter().collect();
    #[cfg(feature = "live-arena")]
    let rows = rows.into_iter().collect();
    rows
}
#[derive(Default)]
pub struct LiveCut {
    semantic: Option<Arc<Mutex<semantic::Chain>>>,
    #[cfg(not(feature = "live-arena"))]
    mask: Option<Arc<packed::Transposed>>,
    levels: Option<Arc<store::levels::Levels>>,
    forward: Option<Arc<forward::Forward>>,
    blind: bool,
    clustered: bool,
    candidates: Arc<Mutex<exact::Tracker>>,
    exact: bool,
    mem: Vec<Arc<packed::Batch>>,
    operands: bool,
    serial: u64,
    debt: debt::Debt,
    head: Snapshot,
    last_id: u32,
    runs: Vec<Arc<store::Run>>,
    cache: Arc<Mutex<store::Cache>>,
}
#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub struct Counts {
    pub physical: u64,
    pub live: u64,
}
impl Counts {
    /// Optional absolute slack for tiny lists. This bounds entries, not I/O.
    pub fn exceeds_slack(self) -> bool {
        self.physical.saturating_sub(self.live) > self.live.max(32)
    }
    pub fn needs_purge(self) -> bool {
        self.physical.saturating_sub(self.live) > self.live
    }
    fn encode(self) -> Vec<u8> {
        let mut b = Vec::new();
        write_u64(&mut b, self.physical);
        write_u64(&mut b, self.live);
        b
    }
}
fn number(v: &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(v.try_into().map_err(|_| bad())?))
}
fn id_key(k: u8, id: u32) -> Vec<u8> {
    mask(k, &id.to_be_bytes())
}
fn doc_key(off: u64) -> Vec<u8> {
    mask(b'd', &off.to_be_bytes())
}
struct DocRow {
    producer: String,
    path: String,
    state: Option<String>,
    terms: Vec<u32>,
}
impl DocRow {
    fn encode(&self) -> Vec<u8> {
        let mut b = Vec::new();
        write_str(&mut b, &self.producer);
        write_str(&mut b, &self.path);
        b.push(self.state.is_some() as u8);
        if let Some(s) = &self.state {
            write_str(&mut b, s)
        }
        for &t in &self.terms {
            write_u32(&mut b, t)
        }
        b
    }
    fn decode(v: &[u8]) -> Result<Self> {
        let mut c = Cursor::new(v);
        let producer = c.str().ok_or_else(bad)?;
        let path = c.str().ok_or_else(bad)?;
        let state = match c.u8() {
            Some(1) => Some(c.str().ok_or_else(bad)?),
            Some(0) => None,
            _ => return Err(bad()),
        };
        let mut terms = Vec::new();
        while !c.finished() {
            terms.push(c.u32().ok_or_else(bad)?)
        }
        Ok(Self {
            producer,
            path,
            state,
            terms,
        })
    }
}
impl LiveCut {
    fn latest(&self, k: &[u8]) -> Option<Vec<u8>> {
        let mut v = self.latest_raw(k)?;
        if k.first() == Some(&b'd') && v.len() == 4 && self.forward.as_ref().is_some_and(|f| f.accounted) {
            v.clear()
        }
        Some(v)
    }
    fn latest_raw(&self, k: &[u8]) -> Option<Vec<u8>> {
        #[cfg(not(feature = "live-arena"))]
        if let (Some(filter), Some(b'k' | b's' | b'd')) = (&self.mask, k.first()) {
            #[cfg(test)]
            let t = Instant::now();
            let v = filter.latest(&self.mem, k);
            #[cfg(test)]
            pipeline::add(4, t.elapsed().as_nanos() as u64);
            return v;
        }
        packed::values(&self.mem, k).next()
    }
    fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(v) = self.latest(k) {
            return Ok((!v.is_empty()).then_some(v));
        }
        if let (Some(b'd'), Some(f)) = (k.first(), &self.forward) {
            return f.get(u64::from_be_bytes(k[1..].try_into().map_err(|_| bad())?));
        }
        if let (Some(b'k'), Some(l)) = (k.first(), &self.levels) {
            let mut out = FoldMap::new();
            l.resolve(&[k.to_vec()], &mut out)?;
            return Ok(out.remove(k));
        }
        for (i, r) in self.runs.iter().enumerate().rev() {
            if let Some(v) = r.lookup(k, self, i)? {
                return Ok((!v.is_empty()).then_some(v));
            }
        }
        Ok(None)
    }
    // Resolve newest first. Within each run, sorted keys visit leaves in
    // nondecreasing order. A tombstone consumes the probe even without a value.
    fn resolve(&self, keys: impl Iterator<Item = Vec<u8>>) -> Result<FoldMap<Vec<u8>, Vec<u8>>> {
        let mut pending: Vec<_> = keys.collect();
        pending.sort_unstable();
        pending.dedup();
        #[cfg(test)]
        if pending.first().is_some_and(|k| k[0] == b't') {
            PROBES.with(|p| p.borrow_mut()[0] += pending.len());
        }
        let mut rows = FoldMap::new();
        if !self.mem.is_empty() {
            pending.retain(|k| match self.latest(k) {
                None => true,
                Some(v) => {
                    if !v.is_empty() {
                        rows.insert(k.clone(), v);
                    }
                    false
                }
            });
        }
        if let Some(l) = &self.levels {
            if (256..=4096).contains(&pending.len())
                && self.forward.as_ref().is_some_and(|f| f.hinted)
                && multiget::enabled()
                && pending.iter().all(|k| k.first() == Some(&b'k'))
            {
                multiget::states(l, pending, &mut rows)?;
                return Ok(rows);
            }
            l.resolve(&pending, &mut rows)?;
            pending.retain(|k| k.first() != Some(&b'k'));
        }
        for r in self.runs.iter().rev() {
            if pending.is_empty() {
                break;
            }
            let mut missing = Vec::new();
            let mut cursor = r.ordered();
            for key in pending {
                match cursor.find(&key)? {
                    Some(v) if v.is_empty() => (),
                    Some(v) => {
                        rows.insert(key, v);
                    }
                    None => missing.push(key),
                }
            }
            pending = missing;
        }
        Ok(rows)
    }
    fn id(&self, t: &[u8]) -> Result<Option<u32>> {
        self.get(&mask(b't', t))?
            .map(|v| Ok(u32::from_le_bytes(v.as_slice().try_into().map_err(|_| bad())?)))
            .transpose()
    }
    fn counts(&self, id: u32) -> Result<Counts> {
        #[cfg(test)]
        PROBES.with(|p| p.borrow_mut()[1] += 1);
        self.resolve_count(&id_key(b'c', id))
    }
    fn decode_counts(v: &[u8]) -> Result<Counts> {
        if v.len() != 16 {
            return Err(bad());
        }
        let n = Counts {
            physical: number(&v[..8])?,
            live: number(&v[8..])?,
        };
        if n.live > n.physical {
            return Err(bad());
        }
        Ok(n)
    }
    /// Counts for one normalized token. Physical counts exclude retired lists.
    pub fn term_counts(&self, t: &[u8]) -> Result<Counts> {
        if self.blind {
            return self.resolve_count(&mask(b'c', &exact::id(t)?));
        }
        if self.exact {
            return self
                .get(&mask(b'c', &exact::id(t)?))?
                .map(|v| Self::decode_counts(&v))
                .transpose()
                .map(Option::unwrap_or_default);
        }
        Ok(self.id(t)?.map(|id| self.counts(id)).transpose()?.unwrap_or_default())
    }
    fn visit(
        &self,
        ctx: &Context,
        id: &[u8],
        n: Counts,
        mut emit: impl FnMut(u64, DocRow, Vec<Vec<u8>>) -> Result<()>,
    ) -> Result<()> {
        if n.live == 0 {
            return Ok(());
        }
        let mut seen = Counts::default();
        let mut offsets = Postings::new(self, id)?;
        while let Some(off) = offsets.read()? {
            ctx.err()?;
            seen.physical += 1;
            let value = if let Some(f) = self.forward.as_ref().filter(|f| f.vertical) {
                match self.latest(&doc_key(off)) {
                    Some(v) => (!v.is_empty()).then_some(v),
                    None => f.read_mode(off, &mut forward::Frame::default(), true)?,
                }
            } else {
                self.get(&doc_key(off))?
            };
            if let Some(d) = value {
                let d = self.expand_doc(off, d)?;
                let (row, terms) = if self.exact {
                    exact::decode(&d)?
                } else {
                    (DocRow::decode(&d)?, vec![])
                };
                if !postings::contains(self.exact, &row, &terms, id) {
                    return Err(bad());
                }
                seen.live += 1;
                emit(off, row, terms)?
            }
        }
        if seen != n {
            return Err(bad());
        }
        Ok(())
    }
    /// Exact conjunction on a pinned view, including ties in lexical order.
    pub fn search(&self, ctx: &Context, raw: &[&str], prefix: &str, k: usize) -> Result<LivePage> {
        ctx.err()?;
        let terms = parse_ascii_query_terms(raw)?;
        if terms.len() > 64 {
            return Err(limit());
        }
        let mut top = BTreeMap::new();
        let mut ids = Vec::new();
        for t in terms {
            io_class!(2);
            let n = self.term_counts(t.as_bytes())?;
            let id = if self.exact {
                exact::id(t.as_bytes())?
            } else if let Some(id) = self.id(t.as_bytes())? {
                id.to_be_bytes().to_vec()
            } else {
                ids.clear();
                break;
            };
            if n.live == 0 {
                ids.clear();
                break;
            }
            ids.push((id, n))
        }
        if let Some((id, n)) = ids.iter().min_by_key(|(_, n)| n.physical).filter(|_| k > 0) {
            if self.forward.as_ref().is_some_and(|f| f.vertical) {
                return self.vertical_search(ctx, &ids, id, *n, prefix, k);
            }
            self.visit(ctx, id, *n, |off, row, terms| {
                let (rev, key, hash, order) = producer_parts(&row.producer).ok_or_else(bad)?;
                if matches_prefix(key, prefix)
                    && ids.iter().all(|(t, _)| postings::contains(self.exact, &row, &terms, t))
                {
                    let hit = SearchHit {
                        offset: off as i64,
                        key: key.into(),
                        revision_id: rev.into(),
                        sha256: hash.into(),
                        path: row.path,
                        order,
                        score: None,
                    };
                    top.insert((hit.key.clone(), hit.revision_id.clone()), hit);
                    if top.len() > k {
                        top.pop_last();
                    }
                }
                Ok(())
            })?
        }
        Ok(LivePage {
            indexed_count: self.head.count,
            snapshot: self.head.token(),
            results: top.into_values().collect(),
        })
    }
    fn fork(&self) -> Self {
        Self {
            semantic: self.semantic.clone(),
            levels: self.levels.clone(),
            forward: self.forward.clone(),
            blind: self.blind,
            clustered: self.clustered,
            candidates: self.candidates.clone(),
            exact: self.exact,
            mem: self.mem.clone(),
            #[cfg(not(feature = "live-arena"))]
            mask: self.mask.clone(),
            operands: self.operands,
            serial: self.serial,
            debt: self.debt.clone(),
            head: Snapshot {
                count: self.head.count,
                chain: self.head.chain,
            },
            last_id: self.last_id,
            runs: self.runs.clone(),
            cache: self.cache.clone(),
        }
    }
}
// Fold journal effects before ordering any probes. A losing row still
// invalidates its explicit target and displaces the previous state owner.
#[derive(Default)]
struct Fold {
    high: FoldMap<String, u64>,
    state: FoldMap<String, u64>,
    removed: BTreeSet<u64>,
}
impl Fold {
    fn observe<'a>(
        &mut self,
        r: &Record,
        head: &mut Snapshot,
        cached: Option<&'a [u8]>,
        #[cfg(test)] direct: Option<hints::Hint<'a>>,
    ) -> Result<(Option<String>, Option<&'a [u8]>)> {
        let (_, key, hash, order) = producer_parts(&r.id).ok_or_else(|| corrupt(r))?;
        if r.offset != head.count as i64 || key != r.key {
            return Err(corrupt(r));
        }
        let off = head.count;
        let checked = cached.and_then(|b| hints::check(b, r, head.chain));
        #[cfg(test)]
        let checked = direct.or(checked);
        let (state, target, tokens) = if let Some(h) = checked {
            head.count += 1;
            head.chain = h.chain;
            (h.state, h.target, Some(h.tokens))
        } else {
            let (_, body) = checked_content(r, hash)?;
            let m = extract_meta(body);
            head.apply(off, key, &r.id, r.value.get().ok_or_else(bad)?);
            (m.state_key, m.supersedes_offset, None)
        };
        if let Some(x) = target.filter(|&x| x < off) {
            self.removed.insert(x);
        }
        if let Some(k) = &state {
            self.state.insert(k.clone(), off);
        }
        let h = self.high.entry(key.into()).or_default();
        *h = (*h).max(order);
        Ok((state, tokens))
    }
}
#[derive(Default)]
struct Stream {
    // None is a legacy empty image without an explanation.
    cause: Option<Option<u64>>,
    death: Option<(u64, bool)>,
    high: u64,
    #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
    ids: lab14::Winners,
    #[cfg(not(all(feature = "experimental-v42", feature = "codec-probe")))]
    ids: BTreeSet<u64>,
}
impl Stream {
    fn note_death(
        &mut self,
        key: &str,
        off: u64,
        records: &[Record],
        deaths: &HashMap<u64, (usize, bool)>,
    ) -> Result<()> {
        if let Some(&(i, state)) = deaths.get(&off) {
            let rank = (i as u64, state);
            if self.death.is_none_or(|last| last < rank) {
                self.death = Some(rank);
                self.cause = Some((state && records[i].key != key).then_some(off));
            }
        }
        Ok(())
    }
}
impl LiveCut {
    fn stream(&self, key: &str) -> Result<Stream> {
        let mut row = self.get(&mask(b'k', key.as_bytes()))?;
        if self.forward.as_ref().is_some_and(|f| f.hinted) {
            if let Some(v) = &mut row {
                forward::strip(v, |_, _| {})?
            }
        }
        Self::decode_stream(row)
    }
    fn decode_stream(row: Option<Vec<u8>>) -> Result<Stream> {
        let Some(v) = row else {
            return Ok(Stream::default());
        };
        let mut c = Cursor::new(&v);
        let high = c.u64().ok_or_else(bad)?;
        if v.len() == 9 || v.len() == 17 {
            let cause = match (v.len(), v[8]) {
                (9, 0) => None,
                (17, 1) => Some(number(&v[9..])?),
                _ => return Err(bad()),
            };
            return Ok(Stream {
                high,
                cause: Some(cause),
                ..Default::default()
            });
        }
        let mut ids = Stream::default().ids;
        while !c.finished() {
            ids.insert(c.u64().ok_or_else(bad)?);
        }
        Ok(Stream {
            high,
            ids,
            ..Default::default()
        })
    }
    // One aggregate per term. Check decrements before adding new winners.
    fn settle(
        &mut self,
        start_id: u32,
        changes: BTreeMap<u32, (u64, u64)>,
        mut emit: impl FnMut(Vec<u8>, Vec<u8>) -> Result<()>,
    ) -> Result<()> {
        let mut cursors: Vec<_> = self.runs.iter().rev().map(|r| r.ordered()).collect();
        for (id, (removed, added)) in changes {
            let key = id_key(b'c', id);
            if self.operands && id <= start_id {
                if removed != 0 || self.debt.queued(id) {
                    self.debt.recheck(id);
                }
                emit(key, counter::delta(removed, added))?;
                continue;
            }
            let mut n = Counts::default();
            if id <= start_id && !self.mem.is_empty() {
                n = self.resolve_count(&key)?;
            } else if id <= start_id {
                #[cfg(test)]
                PROBES.with(|p| p.borrow_mut()[1] += 1);
                let mut found = None;
                for cursor in &mut cursors {
                    if let Some(v) = cursor.find(&key)? {
                        found = Some(Self::decode_counts(&v)?);
                        break;
                    }
                }
                n = found.ok_or_else(bad)?;
            }
            n.live = n
                .live
                .checked_sub(removed)
                .ok_or_else(bad)?
                .checked_add(added)
                .ok_or_else(limit)?;
            n.physical = n.physical.checked_add(added).ok_or_else(limit)?;
            self.debt.update(id, n);
            emit(key, n.encode())?;
        }
        emit(debt::KEY.to_vec(), self.debt.encode())
    }
    fn apply_rows(&mut self, records: &[Record], cached: &HashMap<u64, Box<[u8]>>) -> Result<Rows> {
        self.fold_records(
            records,
            |off| cached.get(&off).map(AsRef::as_ref),
            false,
            #[cfg(test)]
            None,
        )
        .map(sorted)
    }
    fn fold_records<'a>(
        &mut self,
        records: &[Record],
        mut lookup: impl FnMut(u64) -> Option<&'a [u8]>,
        parallel: bool,
        #[cfg(test)] verified_input: Option<&verified::VerifiedBatch>,
    ) -> Result<Writes> {
        #[cfg(not(test))]
        let _ = parallel;
        #[cfg(test)]
        PROBES.with(|p| *p.borrow_mut() = [0; 3]);
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let visibility4211 = std::time::Instant::now();
        let mut f = Fold::default();
        let mut metadata = Vec::with_capacity(records.len());
        #[cfg(all(test, not(feature = "no-fold-trace")))]
        let observation_start = Instant::now();
        stage!(3, {
            for r in records {
                #[cfg(test)]
                let hint = verified_input
                    .map(|d| d.metadata_at(metadata.len(), verified::borrowed(r)?, self.head.chain))
                    .transpose()?;
                metadata.push(f.observe(
                    r,
                    &mut self.head,
                    lookup(r.offset as u64),
                    #[cfg(test)]
                    hint,
                )?)
            }
        });
        #[cfg(all(test, not(feature = "no-fold-trace")))]
        pipeline::detail(0, observation_start.elapsed());
        // Earliest removal of each offset, ordered explicit before state within a record.
        let mut deaths = HashMap::new();
        let mut owners = HashMap::new();
        let mut first_claim = HashMap::new();
        if self.forward.as_ref().is_some_and(|v| v.managed) && (!f.removed.is_empty() || !f.state.is_empty()) {
            for (i, (r, (state, _))) in records.iter().zip(&metadata).enumerate() {
                let off = r.offset as u64;
                if !f.removed.is_empty() {
                    let (_, body) = stored_content(r.value.get().ok_or_else(bad)?).ok_or_else(bad)?;
                    if let Some(t) = extract_meta(body).supersedes_offset.filter(|&t| t < off) {
                        deaths.entry(t).or_insert((i, false));
                    }
                }
                if let Some(s) = state {
                    first_claim.entry(s.clone()).or_insert(i);
                    if let Some(t) = owners.insert(s.clone(), off) {
                        deaths.entry(t).or_insert((i, true));
                    }
                }
            }
        }
        let mut out = Writes::default();
        #[cfg(all(not(feature = "live-arena"), feature = "live-flat"))]
        out.prepare(records.len(), self.clustered);
        let mut cluster = cluster::Images::default();
        let mut direct = HashMap::new();
        let mut streams = FoldMap::new();
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let hashed = MODE4212.get() >= 8 && !self.clustered;
        #[cfg(not(all(feature = "experimental-v42", feature = "codec-probe")))]
        let hashed = false;
        let mut buckets = HashMap::<String, Stream>::new();
        let start_id = self.last_id;
        let mut counts: BTreeMap<u32, (u64, u64)> = BTreeMap::new();
        stage!(4, {
            #[cfg(test)]
            if parallel && !self.clustered {
                let groups = pipeline::shards(self, std::mem::take(&mut f.high))?;
                for (keys, removed) in groups {
                    streams.extend(keys);
                    f.removed.extend(removed);
                }
            }
            #[cfg(test)]
            let resolve = Instant::now();
            let mut base = self.resolve(
                f.state
                    .keys()
                    .map(|s| mask(b's', s.as_bytes()))
                    .chain(f.high.keys().map(|s| mask(b'k', s.as_bytes()))),
            )?;
            #[cfg(test)]
            pipeline::add(7, resolve.elapsed().as_nanos() as u64);
            for s in f.state.keys() {
                let k = mask(b's', s.as_bytes());
                if let Some(v) = base.remove(&k) {
                    let prev = number(&v)?;
                    if let Some(&i) = first_claim.get(s) {
                        let when = (i, true);
                        let t = deaths.entry(prev).or_insert(when);
                        *t = (*t).min(when);
                    }
                    f.removed.insert(prev);
                }
                out.insert(k, vec![]);
            }
            for (key, high) in std::mem::take(&mut f.high) {
                let mut raw = base.remove(&mask(b'k', key.as_bytes()));
                if self.forward.as_ref().is_some_and(|f| f.hinted) {
                    if let Some(v) = &mut raw {
                        forward::strip(v, |o, h| {
                            direct.insert(o, h);
                        })?
                    }
                }
                let mut s = if self.clustered {
                    cluster.read(raw)?
                } else {
                    Self::decode_stream(raw)?
                };
                if high > s.high {
                    s.high = high;
                    f.removed.extend(std::mem::take(&mut s.ids))
                }
                if hashed {
                    buckets.insert(key, s);
                } else {
                    streams.insert(key, s);
                }
            }
        });
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        add4211(0, visibility4211);
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let membership4211 = std::time::Instant::now();
        let start = self.head.count - records.len() as u64;
        #[cfg(test)]
        let mut wide_changes = wide::Changes::new();
        let mut exact_changes = exact::Changes::new();
        let mut membership = store::Membership::new(self);
        let dense = f
            .removed
            .first()
            .zip(f.removed.last())
            .is_some_and(|(a, b)| b - a < 2 * f.removed.len() as u64);
        #[cfg(not(all(feature = "experimental-v42", feature = "codec-probe")))]
        let partitioned = false;
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        #[allow(unused_mut)]
        let mut partitioned;
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let (mut displaced, retirements) = {
            let p = lab16::width();
            partitioned = p > 1
                && self.exact
                && self.blind
                && !self.clustered
                && records.len() <= postings::PER_BLOCK as usize
                && f.removed.len() <= 1024;
            #[cfg(test)]
            if verified_input.is_some() {
                partitioned = false
            }
            if partitioned {
                lab16::removed(self, &f.removed, start, &direct, dense, p)?
            } else {
                (vec![], vec![])
            }
        };
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let mut deaths16 = displaced.drain(..);
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let read_pair =
            MODE4212.get() == 20 && self.exact && self.blind && !self.clustered && (2..=512).contains(&f.removed.len());
        #[cfg(not(all(feature = "experimental-v42", feature = "codec-probe")))]
        let read_pair = false;
        let mut ready = if read_pair {
            #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
            {
                let ids: Vec<_> = f.removed.range(..start).copied().collect();
                let (left, right) = ids.split_at(ids.len() / 2);
                let parts = stage!(
                    5,
                    lab16::map(2, vec![left, right], |part| {
                        let mut reader = store::Membership::new(self);
                        part.iter()
                            .map(|&o| {
                                let hint = if dense { None } else { direct.get(&o).copied() };
                                Ok((o, reader.hinted(o, hint)?))
                            })
                            .collect::<Result<Vec<_>>>()
                    })?
                );
                parts.into_iter().flatten().collect()
            }
            #[cfg(not(all(feature = "experimental-v42", feature = "codec-probe")))]
            unreachable!()
        } else if !partitioned && !dense && (256..=4096).contains(&direct.len()) && multiget::enabled() {
            let requests = f
                .removed
                .range(..start)
                .filter_map(|o| direct.get(o).map(|h| (*o, *h)))
                .collect::<Vec<_>>();
            if requests.len() >= 256
                && requests
                    .iter()
                    .map(|(_, h)| u16::from_le_bytes([h[8], h[9]]) as usize)
                    .sum::<usize>()
                    <= 2 << 20
            {
                stage!(5, multiget::forwards(self, requests)?)
            } else {
                vec![]
            }
        } else {
            vec![]
        }
        .into_iter()
        .peekable();
        for &off in f.removed.range(..start) {
            let k = doc_key(off);
            let (row, framed_len) = if partitioned {
                #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
                {
                    let (found, entry) = deaths16.next().ok_or_else(bad)?;
                    if found != off {
                        return Err(bad());
                    }
                    let Some(info) = entry else { continue };
                    info
                }
                #[cfg(not(all(feature = "experimental-v42", feature = "codec-probe")))]
                unreachable!()
            } else {
                let Some(v) = (if ready.peek().is_some_and(|(o, _)| *o == off) {
                    ready.next().ok_or_else(bad)?.1
                } else if self.clustered {
                    stage!(5, cluster.removed(self, &mut membership, &mut streams, off)?)
                } else {
                    stage!(
                        5,
                        membership.hinted(
                            off,
                            if dense && f.removed.len() > 1 {
                                None
                            } else {
                                direct.get(&off).copied()
                            }
                        )?
                    )
                }) else {
                    continue;
                };
                #[cfg(test)]
                let row = if self.exact {
                    stage!(5, exact::remove(&v, &mut exact_changes)?)
                } else if wide::enabled() {
                    stage!(5, wide::remove(&v, &mut wide_changes)?)
                } else {
                    stage!(5, DocRow::decode(&v)?)
                };
                #[cfg(not(test))]
                let row = if self.exact {
                    #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
                    let private = matches!(MODE4212.get(), 5 | 7..=15 | 19 | 20);
                    #[cfg(not(all(feature = "experimental-v42", feature = "codec-probe")))]
                    let private = false;
                    if private {
                        exact::remove_impl(&v, &mut exact_changes, true)?
                    } else {
                        exact::remove(&v, &mut exact_changes)?
                    }
                } else {
                    DocRow::decode(&v)?
                };
                (row, v.len())
            };
            let key = if self.forward.as_ref().is_some_and(|f| f.vertical) && crate::valid_key(&row.producer) {
                row.producer.as_str()
            } else {
                producer_parts(&row.producer).ok_or_else(bad)?.1
            };
            let stream = if hashed {
                if let Some(s) = buckets.get_mut(key) {
                    s
                } else {
                    buckets.entry(key.to_owned()).or_insert(self.stream(key)?)
                }
            } else if let Some(s) = streams.get_mut(key) {
                s
            } else {
                streams.entry(key.to_owned()).or_insert(self.stream(key)?)
            };
            if stream.ids.remove(&off) {
                stream.note_death(key, off, records, &deaths)?;
            }
            if let Some(s) = row.state {
                out.insert(mask(b's', s.as_bytes()), vec![]);
            }
            stage!(6, {
                for id in row.terms {
                    counts.entry(id).or_default().0 += 1;
                }
            });
            // Four bytes cannot encode an exact document. Preserve the verified
            // frame length until the flushing owner can test the durable bit.
            let debit = if self.forward.as_ref().is_some_and(|f| f.accounted) {
                u32::try_from(framed_len + 16)
                    .map_err(|_| limit())?
                    .to_le_bytes()
                    .to_vec()
            } else {
                vec![]
            };
            out.insert(k, debit);
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        add4211(1, membership4211);
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        let mut sel = (MODE4212.get() != 0).then(std::time::Instant::now);
        // Retain positions, not a second copy of all documents and term strings.
        let mut winners = Vec::new();
        #[cfg(test)]
        if std::env::var_os("DELTA_WAVE_KEYS").is_some() {
            eprintln!(
                "reuse={}/{}",
                metadata.iter().filter(|(_, t)| t.is_some()).count(),
                records.len()
            )
        }
        #[cfg(all(test, not(feature = "no-fold-trace")))]
        let winner_start = Instant::now();
        for (r, (state, hint)) in records.iter().zip(metadata) {
            let off = r.offset as u64;
            let (_, key, _, order) = producer_parts(&r.id).ok_or_else(bad)?;
            let stream = if hashed {
                buckets.get_mut(key)
            } else {
                streams.get_mut(key)
            }
            .ok_or_else(bad)?;
            if order == stream.high {
                stream.note_death(key, off, records, &deaths)?;
            }
            if order != stream.high || f.removed.contains(&off) {
                continue;
            }

            if let Some(s) = &state {
                if f.state.get(s) != Some(&off) {
                    continue;
                }
                out.insert(mask(b's', s.as_bytes()), off.to_le_bytes().to_vec());
            }
            stream.ids.insert(off);
            winners.push((r, state, hint));
        }
        #[cfg(all(test, not(feature = "no-fold-trace")))]
        pipeline::detail(1, winner_start.elapsed());
        drop(f);
        if self.clustered {
            let serial = self.serial.checked_add(1).ok_or_else(limit)?;
            stage!(
                8,
                exact::write(
                    self,
                    &mut out,
                    exact_changes,
                    serial,
                    winners,
                    #[cfg(test)]
                    verified_input
                )?
            );
            stage!(7, cluster.finish(&mut out, streams)?);
            return Ok(out);
        }

        stage!(7, {
            for (key, s) in streams.into_iter().chain(buckets) {
                let mut v = Vec::new();
                check_ties(key.len(), s.ids.len())?;
                write_u64(&mut v, s.high);
                if s.ids.is_empty() {
                    if let Some(cause) = s.cause {
                        v.push(u8::from(cause.is_some()));
                        if let Some(id) = cause {
                            write_u64(&mut v, id);
                        }
                    }
                }
                for off in s.ids {
                    write_u64(&mut v, off)
                }
                out.insert(mask(b'k', key.as_bytes()), v);
            }
        });
        let serial = self.serial.checked_add(1).ok_or_else(limit)?;
        #[cfg(test)]
        if wide::enabled() {
            stage!(8, wide::write(&mut out, wide_changes, serial, winners)?);
            return Ok(out);
        }
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        split4212(&mut sel, 0);
        #[cfg(all(feature = "experimental-v42", feature = "codec-probe"))]
        if partitioned {
            let begin = std::time::Instant::now();
            exact::reduce16(self, &mut out, serial, winners, retirements, lab16::width())?;
            split4212(&mut Some(begin), 3);
            return Ok(out);
        }
        if self.exact {
            stage!(
                8,
                exact::write(
                    self,
                    &mut out,
                    exact_changes,
                    serial,
                    winners,
                    #[cfg(test)]
                    verified_input
                )?
            );
            return Ok(out);
        }
        let mut dictionary = HashMap::new();
        // Limit transient dictionary probes while preserving the whole-window fold.
        for chunk in winners.chunks(2048) {
            let mut token_lists = Vec::with_capacity(chunk.len());
            stage!(8, {
                let mut probes = BTreeSet::new();
                for (r, _, hint) in chunk {
                    let mut terms = Vec::new();
                    if let Some(b) = hint {
                        let mut c = Cursor::new(b);
                        while !c.finished() {
                            let n = c.u8().ok_or_else(bad)? as usize;
                            terms.push(c.take(n).ok_or_else(bad)?.to_vec());
                        }
                    } else {
                        let (_, body) = stored_content(r.value.get().ok_or_else(bad)?).ok_or_else(bad)?;
                        tokenize_raw(body, |t| terms.push(t.to_ascii_lowercase()));
                    }
                    for t in &terms {
                        if !dictionary.contains_key(t) {
                            probes.insert(t.clone());
                        }
                    }
                    token_lists.push(terms);
                }
                #[cfg(test)]
                let start = Instant::now();
                let mut existing = self.resolve(probes.iter().map(|term| mask(b't', term)))?;
                #[cfg(test)]
                pipeline::add(0, start.elapsed().as_nanos() as u64);
                for term in probes {
                    let key = mask(b't', &term);
                    let id = if let Some(v) = existing.remove(&key) {
                        let found = u32::from_le_bytes(v.as_slice().try_into().map_err(|_| bad())?);
                        found
                    } else {
                        self.last_id = self.last_id.checked_add(1).ok_or_else(limit)?;
                        out.insert(key, self.last_id.to_le_bytes().to_vec());

                        self.last_id
                    };
                    dictionary.insert(term, id);
                }
            });
            for ((r, state, _), tokens) in chunk.iter().zip(token_lists) {
                let off = r.offset as u64;
                let (path, _) = stored_content(r.value.get().ok_or_else(bad)?).ok_or_else(bad)?;
                let mut terms = Vec::new();
                stage!(8, {
                    terms.extend(tokens.iter().map(|t| dictionary[t]));
                    terms.sort_unstable();
                    terms.dedup();
                });
                stage!(6, {
                    #[cfg(test)]
                    PROBES.with(|p| p.borrow_mut()[2] += terms.len());
                    for &id in &terms {
                        let change = counts.entry(id).or_default();
                        let key = postings::block(id, serial, change.1 / postings::PER_BLOCK);
                        post(&mut out, key, off);
                        change.1 += 1;
                    }
                });
                stage!(7, {
                    let row = DocRow {
                        producer: r.id.clone(),
                        path: path.into(),
                        state: state.clone(),
                        terms,
                    };
                    out.insert(doc_key(off), row.encode());
                });
            }
        }
        stage!(
            9,
            self.settle(start_id, counts, |k, v| {
                out.insert(k, v);
                Ok(())
            })?
        );
        #[cfg(test)]
        if std::env::var_os("DELTA_WAVE_KEYS").is_some() {
            eprintln!("dictionary_counter_postings={:?}", PROBES.with(|p| *p.borrow()));
        }
        Ok(out)
    }
}
#[cfg(test)]
thread_local! {static PROBES:std::cell::RefCell<[usize;3]>=const{std::cell::RefCell::new([0;3])};}
impl SegmentWriter {
    /// Explicit, experimental catch-up. Publication never advances past the writer's selected cut.
    pub fn delta_snapshot(&self, ctx: &Context) -> Result<Arc<LiveCut>> {
        ctx.err()?;
        let mut slot = self.delta.lock().unwrap();
        let (end, chain) = {
            let v = self.view.read().unwrap();
            (v.head.count, v.head.chain)
        };
        if slot.is_none() {
            *slot = Some(Arc::new(LiveCut::load(&self.root)?))
        }
        self.service_delta(&mut slot, false)?;
        let old = slot.as_ref().ok_or_else(bad)?;
        if old.head.count == end && old.head.chain == chain {
            return Ok(old.clone());
        }
        let mut next = old.fork();
        #[cfg(test)]
        next.memory(self, "entry", None);
        let pending = end.checked_sub(next.head.count).ok_or_else(bad)?;
        let shape = self.shape.lock().unwrap().take(next.head.count, end);
        let large = pending > 65536 && shape.is_some_and(|s| s.prefer_replay());
        #[cfg(test)]
        let large = large || ((65537..=262144).contains(&pending) && std::env::var_os("DELTA_FORCE_REPLAY").is_some());
        #[cfg(test)]
        if pending > 65536 {
            eprintln!("pending={pending} two_pass={large}");
        }

        if large && !next.exact {
            if let Some(h) = self.hints.lock().unwrap().as_mut() {
                h.discard_before(end);
            }
            #[cfg(test)]
            let timer = Instant::now();
            while end - next.head.count > 262144 {
                let stop = next.head.count + 196608;
                next.backlog_part(self, ctx, stop, None)?;
            }
            next.backlog(self, ctx, end, chain)?;
            #[cfg(test)]
            if std::env::var_os("DELTA_WAVE_KEYS").is_some() {
                eprintln!(
                    "two_pass_including_write={:?} small_window_timers_unused",
                    timer.elapsed()
                )
            }
        }
        // A wider window reduces overlap. Large backlogs need room for fences,
        // compaction scratch and allocator retention across consecutive runs.
        let window = 16384;
        #[cfg(test)]
        let mut times = [std::time::Duration::ZERO; 3];
        while next.head.count < end {
            #[cfg(test)]
            let t = Instant::now();
            ctx.err()?;
            let page = self.node.read_batch(
                ctx,
                &Partition::new(TOPIC, 0),
                next.head.count as i64,
                Limits {
                    records: (end - next.head.count).min(window) as i64,
                    bytes: 16 << 20,
                },
                false,
            )?;
            if page.records.is_empty() {
                return Err(bad());
            }
            #[cfg(test)]
            let t = {
                times[0] += t.elapsed();
                Instant::now()
            };
            let cached = self
                .hints
                .lock()
                .unwrap()
                .as_mut()
                .map(|h| h.take(next.head.count, next.head.count + page.records.len() as u64))
                .unwrap_or_default();
            let rows = next.apply_rows(&page.records, &cached)?;
            #[cfg(test)]
            next.memory(self, "fold", Some(&rows));
            drop(cached);
            drop(page);
            #[cfg(test)]
            let t = {
                times[1] += t.elapsed();
                Instant::now()
            };
            next.append_run(&self.root, rows)?;
            #[cfg(test)]
            next.memory(self, "written", None);
            #[cfg(test)]
            {
                times[2] += t.elapsed();
            }
        }
        if next.head.count != end || next.head.chain != chain {
            return Err(bad());
        }
        #[cfg(test)]
        let t = Instant::now();
        if let Err(e) = next.save(&self.root, old) {
            // A directory sync error can follow a successful root rename.
            // Re-read the root before allocating another run number.
            *slot = None;
            return Err(e);
        }
        #[cfg(test)]
        if std::env::var_os("DELTA_WAVE_KEYS").is_some() {
            eprintln!(
                "journal={:?} fold_and_resolve={:?} write_and_merge={:?} manifest={:?}",
                times[0],
                times[1],
                times[2],
                t.elapsed()
            );
        }
        let cut = Arc::new(next);
        *slot = Some(cut);
        self.service_delta(&mut slot, false)?;
        Ok(slot.as_ref().ok_or_else(bad)?.clone())
    }
}
#[cfg(test)]
mod tests;

#[cfg(all(feature = "bundle", any(target_os = "linux", target_os = "macos")))]
pub(super) type InspectionKey = (u64, Vec<u64>, Option<Option<u64>>);
#[cfg(all(feature = "bundle", any(target_os = "linux", target_os = "macos")))]
impl LiveCut {
    pub(super) fn winner_producer(&self, i: u64) -> Result<String> {
        let row = self.get(&doc_key(i))?.ok_or_else(bad)?;
        Ok(exact::decode(&row)?.0.producer)
    }
    pub(super) fn inspect_owner(&self, state: &str) -> Result<Option<u64>> {
        self.get(&mask(b's', state.as_bytes()))?.map(|v| number(&v)).transpose()
    }
    pub(super) fn inspect_key(&self, key: &str) -> Result<InspectionKey> {
        let stream = self.stream(key)?;
        Ok((stream.high, stream.ids.into_iter().collect(), stream.cause))
    }
    pub(super) fn next_order(&self, key: &str) -> Result<u64> {
        self.stream(key)?
            .high
            .checked_add(1)
            .filter(|v| *v <= crate::MAX_ORDER)
            .ok_or_else(limit)
    }
    pub(super) fn bundle_head(&self) -> &Snapshot {
        &self.head
    }
}

#[cfg(all(feature = "bundle", any(target_os = "linux", target_os = "macos")))]
impl LiveCut {
    pub(super) fn verify_packed(&self) -> Result<()> {
        for t in &self.runs {
            let mut scan = t.scan(&[]);
            while scan.read()?.is_some() {}
        }
        if let Some(levels) = &self.levels {
            levels.verify_tables()?
        }
        if let Some(f) = &self.forward {
            let mut frame = forward::Frame::default();
            for i in 0..self.head.count {
                if let Some(row) = f.read(i, &mut frame)? {
                    exact::decode(&row)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(all(feature = "bundle", any(target_os = "linux", target_os = "macos")))]
impl BufferedLive {
    pub(super) fn cut_for_bundle(&self) -> Result<Snapshot> {
        if self.failed {
            return Err(bad());
        }
        let head = &self.buffer.view.head;
        Ok(Snapshot {
            count: head.count,
            chain: head.chain,
        })
    }
}

#[cfg(all(feature = "bundle", any(target_os = "linux", target_os = "macos")))]
impl LiveCut {
    pub(super) fn overlay(&mut self, records: &[Record], goal: &Snapshot) -> Result<()> {
        self.operands = true;
        let rows = self.fold_records(
            records,
            |_| None,
            false,
            #[cfg(test)]
            None,
        )?;
        if self.head.token() != goal.token() {
            return Err(bad());
        }
        #[cfg(feature = "live-arena")]
        let batch = packed::Batch::append(None, rows, 16 << 20)?;
        #[cfg(all(not(feature = "live-arena"), feature = "live-flat"))]
        let batch = packed::Batch::pack_flat(rows, 16 << 20)?;
        #[cfg(all(not(feature = "live-arena"), not(feature = "live-flat")))]
        let batch = packed::Batch::pack(rows, 16 << 20)?;
        self.mem.push(Arc::new(batch));
        self.serial = self.serial.checked_add(1).ok_or_else(limit)?;
        Ok(())
    }
}
#[cfg(all(feature = "bundle", any(target_os = "linux", target_os = "macos")))]
impl BufferedLive {
    pub(super) fn export_paths(&self, root: &Path) -> Result<Vec<PathBuf>> {
        let v = &self.buffer.view;
        let hist = self.writer.view.read().unwrap();
        if hist.head.token() != v.head.token() || !v.mem.is_empty() {
            return Err(bad());
        }
        let mut out = Vec::new();
        out.extend(hist.runs.iter().map(|r| disk::path(root, r.start, r.end, r.level)));
        out.extend(v.runs.iter().map(|r| r.path.clone()));
        v.levels.as_ref().ok_or_else(bad)?.export_paths(&mut out);
        v.semantic
            .as_ref()
            .ok_or_else(bad)?
            .lock()
            .map_err(|_| bad())?
            .export_paths(root, &mut out);
        v.forward.as_ref().ok_or_else(bad)?.export_paths(root, &mut out)?;
        Ok(out)
    }
}
