//! Opt-in exact index for bounded entity sets with many revisions.
//! Only the journal is authoritative. Catch-up removes obsolete postings eagerly.
use super::*;
#[cfg(all(feature = "native-live", not(feature = "disk-live")))]
use disk::merge::native::Native;
#[cfg(feature = "disk-live")]
mod live;

struct Entry {
    hit: SearchHit,
    state: Option<String>,
    terms: Vec<Vec<u8>>,
}
#[derive(Default)]
struct Stream {
    order: u64,
    offsets: BTreeSet<i64>,
}
const LIVE_LIMIT: usize = 24_576;
/// Small projections are checkpointed on flush. With disk-live, large sets use a separate SQLite
/// projection. Otherwise the immutable runs and published suffix answer large-set searches.
pub struct CurrentIndex<'a> {
    writer: &'a SegmentWriter,
}
#[derive(Default)]
pub(super) struct Projection {
    pub(super) disk: bool,
    #[cfg(feature = "disk-live")]
    live: Option<live::Live>,
    #[cfg(all(feature = "native-live", not(feature = "disk-live")))]
    pub(super) native: Option<Native>,
    term_bytes: usize,
    pub(super) head: Snapshot,
    streams: HashMap<String, Stream>,
    state: HashMap<String, i64>,
    docs: HashMap<i64, Entry>,
    postings: HashMap<Vec<u8>, BTreeSet<i64>>,
}
impl SegmentWriter {
    /// Enable checkpointing for this bounded working set on the next flush.
    pub fn current_index(&self) -> CurrentIndex<'_> {
        self.current.lock().unwrap().get_or_insert_with(Projection::default);
        CurrentIndex { writer: self }
    }
}
impl CurrentIndex<'_> {
    pub fn refresh(&mut self, ctx: &Context) -> Result<usize> {
        let mut current = self.writer.current.lock().unwrap();
        let p = current.as_mut().unwrap();
        let n = p.refresh(self.writer, ctx)?;
        #[cfg(not(feature = "disk-live"))]
        if p.disk {
            let view = self.writer.view.read().unwrap();
            #[cfg(all(feature = "native-live", not(feature = "disk-live")))]
            if let Some(index) = Native::ensure(&mut p.native, &self.writer.root, &view, ctx)? {
                return Ok(index.count);
            }

            return view.live_count(ctx);
        }
        Ok(n)
    }
    pub fn search(&mut self, ctx: &Context, raw: &[&str], prefix: &str, k: usize) -> Result<LivePage> {
        let mut current = self.writer.current.lock().unwrap();
        let p = current.as_mut().unwrap();
        p.refresh(self.writer, ctx)?;
        if p.disk {
            #[cfg(feature = "disk-live")]
            return p.live.as_ref().ok_or_else(bad)?.search(ctx, raw, prefix, k);
            #[cfg(not(feature = "disk-live"))]
            {
                let view = self.writer.view.read().unwrap();
                #[cfg(all(feature = "native-live", not(feature = "disk-live")))]
                if let Some(index) = Native::ensure(&mut p.native, &self.writer.root, &view, ctx)? {
                    return index.search(&view, ctx, raw, prefix, k);
                }
                drop(current);
                return view.search(ctx, raw, prefix, k);
            }
        }
        p.search(ctx, raw, prefix, k)
    }
}
impl Projection {
    pub(super) fn on_disk() -> Self {
        Self {
            disk: true,
            ..Self::default()
        }
    }
    fn remove(&mut self, id: i64) {
        let Some(doc) = self.docs.remove(&id) else { return };
        self.streams.get_mut(&doc.hit.key).unwrap().offsets.remove(&id);
        if let Some(state) = doc.state {
            self.state.remove(&state);
        }
        for term in doc.terms {
            self.term_bytes -= 128 + 2 * term.len();
            let list = self.postings.get_mut(&term).unwrap();
            list.remove(&id);
            if list.is_empty() {
                self.postings.remove(&term);
            }
        }
    }
    pub(super) fn apply(&mut self, r: &Record) -> Result<()> {
        if self.disk {
            return Ok(());
        }
        if self.docs.len().max(self.streams.len()).max(self.state.len()) >= LIVE_LIMIT {
            *self = Self {
                disk: true,
                ..Self::default()
            };
            return Ok(());
        }
        let (revision, key, hash, order) = producer_parts(&r.id).ok_or_else(|| corrupt(r))?;
        if r.offset != self.head.count as i64 || r.key != key {
            return Err(corrupt(r));
        }
        let (path, body) = checked_content(r, hash)?;
        let meta = extract_meta(body);
        // A stale assertion can still retract a different stream's state.
        // All fallible checks precede mutation, so interrupted replay can resume.
        if let Some(old) = meta.supersedes_offset.filter(|&x| x < self.head.count) {
            self.remove(old as i64)
        }
        if let Some(old) = meta.state_key.as_ref().and_then(|k| self.state.get(k)).copied() {
            self.remove(old)
        }
        self.head.apply(self.head.count, key, &r.id, r.value.get().unwrap());
        let stream = self.streams.entry(key.to_owned()).or_default();
        if stream.order > order {
            return Ok(());
        }
        if stream.order < order {
            stream.order = order;
            for old in std::mem::take(&mut stream.offsets) {
                self.remove(old)
            }
        }
        self.streams.get_mut(key).unwrap().offsets.insert(r.offset);
        if let Some(k) = &meta.state_key {
            self.state.insert(k.clone(), r.offset);
        }
        let mut terms = Vec::new();
        tokenize_raw(body, |t| {
            if self.term_bytes > 24 << 20 {
                return;
            }
            let term = t.to_ascii_lowercase();
            if self.postings.entry(term.clone()).or_default().insert(r.offset) {
                self.term_bytes += 128 + 2 * term.len();
                terms.push(term)
            }
        });
        if self.term_bytes > 24 << 20 {
            *self = Self::on_disk();
            return Ok(());
        }
        self.docs.insert(
            r.offset,
            Entry {
                hit: SearchHit {
                    offset: r.offset,
                    key: key.into(),
                    revision_id: revision.into(),
                    order,
                    path: path.into(),
                    sha256: hash.into(),
                    score: None,
                },
                state: meta.state_key,
                terms,
            },
        );
        Ok(())
    }
    #[cfg(feature = "disk-live")]
    fn disk_refresh(&mut self, w: &SegmentWriter, ctx: &Context, end: u64, chain: [u8; 32]) -> Result<usize> {
        if self.live.is_none() {
            self.live = Some(live::Live::open(&w.root)?)
        }
        self.live.as_mut().ok_or_else(bad)?.sync(w, ctx, end, chain)
    }
    #[cfg(not(feature = "disk-live"))]
    fn disk_refresh(&mut self, _: &SegmentWriter, _: &Context, _: u64, _: [u8; 32]) -> Result<usize> {
        Ok(0)
    }
    /// Catch up to one published writer cut and return the number of live records.
    pub(super) fn refresh(&mut self, writer: &SegmentWriter, ctx: &Context) -> Result<usize> {
        ctx.err()?;
        let (end, chain) = {
            let v = writer.view.read().unwrap();
            (v.head.count, v.head.chain)
        };
        if self.disk {
            return self.disk_refresh(writer, ctx, end, chain);
        }
        if self.head.count == 0 && end >= LIVE_LIMIT as u64 && !writer.view.read().unwrap().masked() {
            self.disk = true;
            return self.disk_refresh(writer, ctx, end, chain);
        }
        while self.head.count < end {
            let page = writer.node.read_batch(
                ctx,
                &Partition::new(TOPIC, 0),
                self.head.count as i64,
                Limits {
                    records: (end - self.head.count).min(512) as i64,
                    bytes: 2 << 20,
                },
                false,
            )?;
            if page.records.is_empty() {
                return Err(invalid("missing current index suffix"));
            }
            for r in page.records {
                if self.head.count == end {
                    break;
                }
                self.apply(&r)?;
                if self.disk {
                    return self.disk_refresh(writer, ctx, end, chain);
                }
            }
        }
        if self.head.chain != chain {
            return Err(invalid("current index cut differs from writer"));
        }
        Ok(self.docs.len())
    }
    /// Exact AND search after incremental refresh. Reads never scan dead postings.
    pub fn search(&mut self, ctx: &Context, raw: &[&str], prefix: &str, k: usize) -> Result<LivePage> {
        let terms = parse_ascii_query_terms(raw)?;
        if terms.len() > 64 {
            return Err(limit());
        }

        let mut lists: Vec<_> = terms.iter().filter_map(|t| self.postings.get(t.as_bytes())).collect();
        let mut top = BTreeMap::new();
        if k > 0 && !lists.is_empty() && lists.len() == terms.len() {
            lists.sort_unstable_by_key(|l| l.len());
            for id in lists[0] {
                ctx.err()?;
                if !lists[1..].iter().all(|l| l.contains(id)) {
                    continue;
                }
                let h = &self.docs[id].hit;
                if matches_prefix(&h.key, prefix) {
                    top.insert((&h.key, &h.revision_id), h);
                    if top.len() > k {
                        top.pop_last();
                    }
                }
            }
        }
        Ok(LivePage {
            indexed_count: self.head.count,
            snapshot: self.head.token(),
            results: top.into_values().cloned().collect(),
        })
    }
}

// Save only live postings and per-stream high water orders. Removing the
// last live document must not allow a lower-order retry to reappear.
const CAP: usize = 64 << 20;
fn bad() -> Error {
    invalid("invalid current checkpoint")
}
impl Projection {
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let mut b = b"DMLIVE01".to_vec();
        write_u64(&mut b, self.head.count);
        b.extend(self.head.chain);
        write_u64(&mut b, self.streams.len() as u64);
        for (key, s) in &self.streams {
            write_str(&mut b, key);
            write_u64(&mut b, s.order);
            if b.len() > CAP {
                return Err(limit());
            }
        }
        for (&id, e) in &self.docs {
            write_i64(&mut b, id);
            write_str(&mut b, &format!("{}/{}", e.hit.revision_id, e.hit.order));
            write_str(&mut b, &e.hit.path);
            b.push(e.state.is_some() as u8);
            if let Some(k) = &e.state {
                write_str(&mut b, k)
            }
            write_u32(&mut b, e.terms.len() as u32);
            for t in &e.terms {
                write_u32(&mut b, t.len() as u32);
                b.extend(t)
            }
            if b.len() > CAP {
                return Err(limit());
            }
        }
        Ok(b)
    }
    pub(super) fn load(path: &Path, count: u64, crc: u32) -> Result<Self> {
        let mut file = PageFile::open(path).map_err(from_io)?;
        let size = logical(&file).map_err(from_io)?;
        if size > CAP as u64 {
            return Err(bad());
        }
        if size > 6 << 20 {
            // Verify a legacy checkpoint without expanding its term or key maps.
            let mut buf = [0; 65536];
            let mut sum = 0;
            loop {
                let n = file.read(&mut buf).map_err(from_io)?;
                if n == 0 {
                    break;
                }
                sum = dostoevsky_format::crc32c::update(sum, &buf[..n]);
            }
            if sum != crc {
                return Err(bad());
            }
            return Ok(Self {
                disk: true,
                ..Self::default()
            });
        }
        let mut b = vec![];
        file.take((CAP + 1) as u64).read_to_end(&mut b).map_err(from_io)?;
        if b.len() > CAP || dostoevsky_format::crc32c::checksum(&b) != crc {
            return Err(bad());
        }
        let mut c = Cursor::new(&b);
        if c.take(8) != Some(b"DMLIVE01") || c.u64() != Some(count) {
            return Err(bad());
        }
        let mut p = Self::default();
        p.head.count = count;
        p.head.chain.copy_from_slice(c.take(32).ok_or_else(bad)?);
        let streams = c.u64().ok_or_else(bad)?;
        if streams >= LIVE_LIMIT as u64 {
            return Ok(Self {
                disk: true,
                ..Self::default()
            });
        }
        for _ in 0..streams {
            let key = c.str().ok_or_else(bad)?;
            let order = c.u64().ok_or_else(bad)?;
            if p.streams
                .insert(
                    key,
                    Stream {
                        order,
                        offsets: Default::default(),
                    },
                )
                .is_some()
            {
                return Err(bad());
            }
        }
        while c.pos < b.len() {
            if p.docs.len() >= LIVE_LIMIT {
                return Ok(Self {
                    disk: true,
                    ..Self::default()
                });
            }
            let offset = c.i64().ok_or_else(bad)?;
            if offset < 0 || offset as u64 >= count || p.docs.contains_key(&offset) {
                return Err(bad());
            }
            let producer = c.str().ok_or_else(bad)?;
            let (revision, key, hash, order) = producer_parts(&producer).ok_or_else(bad)?;
            let stream = p.streams.get_mut(key).ok_or_else(bad)?;
            if stream.order != order {
                return Err(bad());
            }
            stream.offsets.insert(offset);
            let path = c.str().ok_or_else(bad)?;
            let state = match c.u8() {
                Some(0) => None,
                Some(1) => {
                    let s = c.str().ok_or_else(bad)?;
                    if p.state.insert(s.clone(), offset).is_some() {
                        return Err(bad());
                    }
                    Some(s)
                }
                _ => return Err(bad()),
            };
            let mut terms = vec![];
            for _ in 0..c.u32().ok_or_else(bad)? {
                let len = c.u32().ok_or_else(bad)? as usize;
                let t = c.take(len).ok_or_else(bad)?.to_vec();
                p.term_bytes += 128 + 2 * t.len();
                if p.term_bytes > 24 << 20 {
                    return Ok(Self::on_disk());
                }
                p.postings.entry(t.clone()).or_default().insert(offset);
                terms.push(t)
            }
            p.docs.insert(
                offset,
                Entry {
                    hit: SearchHit {
                        offset,
                        key: key.into(),
                        revision_id: revision.into(),
                        order,
                        path,
                        sha256: hash.into(),
                        score: None,
                    },
                    state,
                    terms,
                },
            );
        }
        Ok(p)
    }
}
