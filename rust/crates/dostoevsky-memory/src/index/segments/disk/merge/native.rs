//! Optional full-bottom merge of a sealed snapshot. Share immutable
//! catalogues with history, but retain only visible postings in this file.
use super::*;
use std::{cmp::Reverse, collections::BinaryHeap};
const MAGIC_LIVE: &[u8] = b"DMLIVE01";
const BLOCK: usize = 8192;
const MAX_DIR: usize = 32 << 20;
use super::spill::Table;
// Offset invalidations are independent of the order or liveness of the
// invalidating record. Compile them before considering stream winners.
fn offsets(root: &Path, v: &View, ctx: &Context) -> Result<Table> {
    let mut dead = Table::new(root, "live-off.tmp", v.cut().div_ceil(32) as usize)?;
    for r in v.runs.iter().filter(|r| r.has_masks) {
        let mut s = Source::new(r, 0)?;
        while !s.key.is_empty() {
            ctx.err()?;
            if s.key.starts_with(&[0, 3]) {
                let id = u64::from_le_bytes(s.key[2..].try_into().map_err(|_| bad())?);
                if id >= v.cut() {
                    return Err(bad());
                }
                dead.set(id as usize)?;
            }
            s.data.pos += s.size;
            s.next()?;
        }
    }
    Ok(dead)
}
struct Leaf<'a> {
    r: &'a Run,
    pos: u32,
    end: u32,
}
type Head = (String, usize, u64, u64, bool);
impl Leaf<'_> {
    fn next(&mut self, v: &View, i: usize, heap: &mut BinaryHeap<Reverse<Head>>) -> Result<()> {
        if self.pos == self.end {
            return Ok(());
        }
        let raw = self.r.entry(self.r.buckets + 1 + self.pos as usize)?;
        let mut c = Cursor::new(&raw);
        let off = number(&mut c)?;
        if !(self.r.start..self.r.end).contains(&off) {
            return Err(bad());
        }
        let stem = string(&mut c)?;
        let (key, _) = stem.rsplit_once('/').ok_or_else(bad)?;
        c.take(32).ok_or_else(bad)?;
        let order = number(&mut c)?;
        let len = number(&mut c)? as usize;
        c.take(len).ok_or_else(bad)?;
        let obsolete = match c.u8() {
            Some(0) => false,
            Some(1) => v.newer(&mask(2, c.str().ok_or_else(bad)?.as_bytes()), off + 1)?,
            _ => return Err(bad()),
        };
        if c.pos != raw.len() {
            return Err(bad());
        }
        heap.push(Reverse((key.to_owned(), i, order, off, obsolete)));
        self.pos += 1;
        Ok(())
    }
}
// Equal orders coexist. A dead high-order assertion still fences older
// orders. Compare lexical keys across every sorted leaf, including L0.
fn visible_ids(root: &Path, v: &View, ctx: &Context) -> Result<Table> {
    let mut dead = offsets(root, v, ctx)?;
    let mut keep = Table::new(root, "live-id.tmp", v.cut().div_ceil(32) as usize)?;
    let mut leaves = vec![];
    let mut heap = BinaryHeap::new();
    for r in &v.runs {
        let mut pos = 0;
        for &(end, _) in &r.groups {
            let mut leaf = Leaf { r, pos, end };
            leaf.next(v, leaves.len(), &mut heap)?;
            leaves.push(leaf);
            pos = end;
        }
    }
    // A key can have arbitrarily many equal-order assertions. Record its
    // per-leaf span instead of buffering every winner. Revisit a span only
    // for keys with multiple rows in the same leaf.
    let mut spans = Vec::new();
    while let Some(Reverse((key, i, order, off, obsolete))) = heap.pop() {
        ctx.err()?;
        let mut best = order;
        let mut head = Some((i, order, off, obsolete));
        while let Some((idx, ord, offset, stale)) = head.take() {
            let leaf = &mut leaves[idx];
            let start = leaf.pos - 1;
            best = best.max(ord);
            let mut end = leaf.pos;
            leaf.next(v, idx, &mut heap)?;
            while heap.peek().is_some_and(|Reverse((k, j, ..))| *k == key && *j == idx) {
                let Reverse((_, _, o, _, _)) = heap.pop().unwrap();
                best = best.max(o);
                end = leaf.pos;
                leaf.next(v, idx, &mut heap)?;
            }

            spans.push((idx, start, end, ord, offset, stale));
            if heap.peek().is_some_and(|Reverse((k, ..))| *k == key) {
                let Reverse((_, j, o, f, x)) = heap.pop().unwrap();
                head = Some((j, o, f, x));
            }
        }
        for (idx, start, end, ord, offset, stale) in spans.drain(..) {
            let r = leaves[idx].r;
            for id in start..end {
                let (o, f, x) = if id == start {
                    (ord, offset, stale)
                } else {
                    let (h, state) = r.doc(id)?;
                    let stale = if let Some(k) = state {
                        v.newer(&mask(2, k.as_bytes()), h.offset as u64 + 1)?
                    } else {
                        false
                    };
                    (h.order, h.offset as u64, stale)
                };
                if o == best && !x && !dead.has(f as usize)? {
                    keep.set(r.start as usize + id as usize)?
                }
            }
        }
    }
    Ok(keep)
}
pub(in crate::index::segments) struct Native {
    shards: Vec<Shard>,
    cut: u64,
    sources: Vec<std::sync::Weak<Run>>,
    pub(in crate::index::segments) count: usize,
}
struct Shard {
    signature: [u8; 32],
    file: PageFile,
    dir: Vec<(u32, u64)>,
    end: u64,

    pub(in crate::index::segments) count: usize,
}
struct Writer {
    file: BufWriter<PageFile>,
    block: Vec<u8>,
    dir: Vec<u8>,
    pos: u64,
}
impl Writer {
    fn flush(&mut self, hash: u32) -> Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        if self.dir.len() + 64 > MAX_DIR {
            return Err(limit());
        }
        write_u32(&mut self.dir, hash);
        write_u64(&mut self.dir, self.pos);
        finish(&mut self.block);
        self.file.write_all(&self.block).map_err(from_io)?;
        self.pos += self.block.len() as u64;
        self.block.clear();
        Ok(())
    }
    fn add(&mut self, s: &mut Source, keep: &mut Table, buf: &mut Vec<u8>) -> Result<()> {
        if s.key[0] == 0 {
            s.data.pos += s.size;
            return s.next();
        }
        buf.resize(s.size, 0);
        s.data.read(buf)?;
        let mut c = Cursor::new(buf);
        let mut id = 0u64;
        let mut inline = false;
        while c.pos < buf.len() {
            let first = c.pos == 0;
            let mut delta = number(&mut c)?;
            if first && s.data.r.wide {
                inline = delta & 1 != 0;
                delta >>= 1;
            }
            if inline {
                let n = number(&mut c)? as usize;
                c.take(n).ok_or_else(bad)?;
                for _ in 0..4 {
                    number(&mut c)?;
                }
            }
            id = id.checked_add(delta).ok_or_else(bad)?;
            if id >= s.data.r.end - s.data.r.start {
                return Err(bad());
            }
            let global = s.data.r.start + id;
            if keep.has(global as usize)? {
                var(&mut self.block, s.key.len() as u64);
                self.block.extend(&s.key);
                var(&mut self.block, global);
                if self.block.len() >= BLOCK {
                    self.flush(s.hash)?
                }
            }
        }
        s.next()
    }
}
fn build(path: &Path, r: &Run, ctx: &Context, sig: &[u8; 32], keep: &mut Table, count: u64) -> Result<()> {
    let tmp = path.with_extension("building");
    let mut w = Writer {
        file: BufWriter::with_capacity(128 << 10, staged(&tmp, path).map_err(from_io)?),
        block: vec![],
        dir: vec![],
        pos: 0,
    };
    if count != 0 {
        let mut s = Source::new(r, 0)?;
        let mut buf = vec![];
        while !s.key.is_empty() {
            ctx.err()?;
            w.add(&mut s, keep, &mut buf)?;
        }
    }
    w.flush(u32::MAX)?;
    w.dir.extend(sig);
    write_u64(&mut w.dir, count);
    let n = w.dir.len() as u64;
    write_u64(&mut w.dir, n);
    w.dir.extend(MAGIC_LIVE);
    finish(&mut w.dir);
    w.file.write_all(&w.dir).map_err(from_io)?;
    w.file.flush().map_err(from_io)?;
    w.file.get_ref().sync_all().map_err(from_io)?;
    fs::rename(tmp, path).map_err(from_io)?;
    File::open(path.parent().ok_or_else(bad)?)
        .and_then(|f| f.sync_all())
        .map_err(from_io)
}
impl Shard {
    fn open(path: &Path, sig: [u8; 32], cut: u64) -> Result<Option<Self>> {
        if !path.try_exists().map_err(from_io)? {
            return Ok(None);
        }
        let file = PageFile::open(path).map_err(from_io)?;
        let len = logical(&file).map_err(from_io)?;
        let mut b = [0; 8];
        file.read_exact_at(&mut b, len.checked_sub(20).ok_or_else(bad)?)
            .map_err(from_io)?;
        let n = u64::from_le_bytes(b);
        if !(40..=MAX_DIR as u64).contains(&n) || !(n - 40).is_multiple_of(12) {
            return Err(bad());
        }
        let end = len.checked_sub(n + 20).ok_or_else(bad)?;
        let mut bytes = vec![0; n as usize + 20];
        file.read_exact_at(&mut bytes, end).map_err(from_io)?;
        let mut c = Cursor::new(check(&bytes)?);
        let mut dir = vec![];
        while c.pos < n as usize - 40 {
            let hash = c.u32().ok_or_else(bad)?;
            let pos = c.u64().ok_or_else(bad)?;
            if pos >= end || dir.last().map_or(pos != 0, |&(h, p)| hash < h || pos <= p) {
                return Err(bad());
            }
            dir.push((hash, pos));
        }
        let signature: [u8; 32] = c.take(32).ok_or_else(bad)?.try_into().map_err(|_| bad())?;
        let count = c.u64().ok_or_else(bad)?;
        if c.u64() != Some(n) || c.take(8) != Some(MAGIC_LIVE) {
            return Err(bad());
        }
        if signature != sig {
            return Ok(None);
        }
        if count > cut {
            return Err(bad());
        }
        Ok(Some(Self {
            file,
            dir,
            end,
            signature,

            count: count as usize,
        }))
    }
    fn visit(&self, ctx: &Context, term: &[u8], mut emit: impl FnMut(u64) -> Result<()>) -> Result<()> {
        let hash = checksum(term);
        let start = self.dir.partition_point(|&(h, _)| h < hash);
        for i in start..self.dir.len() {
            ctx.err()?;
            let (max, pos) = self.dir[i];
            let stop = self.dir.get(i + 1).map_or(self.end, |x| x.1);
            let mut b = vec![0; (stop - pos) as usize];
            self.file.read_exact_at(&mut b, pos).map_err(from_io)?;
            let data = check(&b)?;
            let mut c = Cursor::new(data);
            while c.pos < data.len() {
                let len = number(&mut c)? as usize;
                let key = c.take(len).ok_or_else(bad)?;
                let id = number(&mut c)?;
                if key == term {
                    emit(id)?
                }
            }
            if max > hash {
                break;
            }
        }
        Ok(())
    }
}
// Incremental invalidation is conservative. A run may be shared only if
// it is the same immutable input and no later event could hide one of its
// rows. Offset, state and order masks have different routing rules.
fn contains_key(r: &Run, key: &[u8]) -> Result<bool> {
    if r.groups.len() != 1 {
        return Ok(true);
    }
    let (mut lo, mut hi) = (0, (r.end - r.start) as u32);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        match r.doc(mid)?.0.key.as_bytes().cmp(key) {
            std::cmp::Ordering::Equal => return Ok(true),
            std::cmp::Ordering::Less => lo = mid + 1,
            _ => hi = mid,
        }
    }
    Ok(false)
}
impl Native {
    fn reuse(&self, v: &View, ctx: &Context) -> Result<Option<Vec<Option<[u8; 32]>>>> {
        if v.cut() < self.cut || v.cut() - self.cut > 8192 {
            return Ok(None);
        }
        let mut reuse: Vec<_> = v
            .runs
            .iter()
            .map(|r| {
                self.sources
                    .iter()
                    .position(|a| std::ptr::eq(a.as_ptr(), Arc::as_ptr(r)))
                    .map(|i| self.shards[i].signature)
            })
            .collect();
        for incoming in v.runs.iter().filter(|r| r.end > self.cut && r.has_masks) {
            if incoming.end - incoming.start > 8192 {
                return Ok(None);
            }
            let mut s = Source::new(incoming, 0)?;
            while !s.key.is_empty() {
                ctx.err()?;
                if let [0, kind, key @ ..] = s.key.as_slice() {
                    for (slot, r) in reuse.iter_mut().zip(&v.runs) {
                        if slot.is_none() {
                            continue;
                        }
                        let affected = match *kind {
                            1 => contains_key(r, key)?,
                            2 => r.has_masks && r.value(&s.key[1..])? > 0,
                            3 => (r.start..r.end).contains(&u64::from_le_bytes(key.try_into().map_err(|_| bad())?)),
                            _ => return Err(bad()),
                        };
                        if affected {
                            *slot = None;
                        }
                    }
                }
                s.data.pos += s.size;
                s.next()?;
            }
        }
        let work: u64 = reuse
            .iter()
            .zip(&v.runs)
            .filter(|(sig, _)| sig.is_none())
            .map(|(_, r)| r.end - r.start)
            .sum();
        Ok((work <= 16384).then_some(reuse))
    }

    pub(in crate::index::segments) fn ensure<'a>(
        slot: &'a mut Option<Self>,
        root: &Path,
        v: &View,
        ctx: &Context,
    ) -> Result<Option<&'a Self>> {
        if v.cut() != v.head.count || !v.masked() || !v.runs.iter().all(|r| r.packed) {
            return Ok(None);
        }
        if slot.as_ref().is_some_and(|x| {
            x.sources.len() == v.runs.len()
                && x.sources
                    .iter()
                    .zip(&v.runs)
                    .all(|(a, b)| std::ptr::eq(a.as_ptr(), Arc::as_ptr(b)))
        }) {
            return Ok(slot.as_ref());
        }
        let mut bytes = vec![];
        for r in &v.runs {
            bytes.extend(&r.footer);
        }
        let sig = sha256::digest(&bytes);
        let path = root.join("native-current.v2");
        let mut shards = Vec::new();
        // Only a matching input layout can skip the visibility pass.
        let file_for = |r: &Run| root.join(format!("current-{:016x}.live", r.start));
        let mut valid = false;
        if path.try_exists().map_err(from_io)? {
            if fs::metadata(&path).map_err(from_io)?.len() > MAX_MANIFEST {
                return Err(bad());
            }
            let manifest = pages::read_disk(&path).map_err(from_io)?;
            let m = check(&manifest)?;
            if m.starts_with(&sig) && m.len() == 32 * (1 + v.runs.len()) {
                for (r, sha) in v.runs.iter().zip(m[32..].chunks_exact(32)) {
                    if let Some(shard) = Shard::open(&file_for(r), sha.try_into().unwrap(), r.end - r.start)? {
                        shards.push(shard)
                    } else {
                        break;
                    }
                }
                valid = shards.len() == v.runs.len();
            }
        }
        if !valid {
            shards.clear();
            let mut reuse = match slot.as_ref() {
                Some(old) => old.reuse(v, ctx)?,
                None => None,
            };
            if let Some(list) = &reuse {
                for (r, sha) in v.runs.iter().zip(list) {
                    if sha.is_some() && !file_for(r).try_exists().map_err(from_io)? {
                        reuse = None;
                        break;
                    }
                }
            }
            #[cfg(feature = "codec-probe")]
            let started = Instant::now();
            let mut keep = if reuse.is_some() {
                Table::new(root, "live-id.tmp", v.cut().div_ceil(32) as usize)?
            } else {
                visible_ids(root, v, ctx)?
            };
            #[cfg(feature = "codec-probe")]
            let sweep = started.elapsed();
            #[cfg(feature = "codec-probe")]
            let mut rebuilt = 0usize;
            let mut manifest = sig.to_vec();
            let mut paths = BTreeSet::new();
            for (idx, r) in v.runs.iter().enumerate() {
                ctx.err()?;
                if let Some(list) = &reuse {
                    let file = file_for(r);
                    if let Some(sha) = list[idx] {
                        if let Some(old) = Shard::open(&file, sha, r.end - r.start)? {
                            paths.insert(file);
                            manifest.extend(sha);
                            shards.push(old);
                            continue;
                        }
                    }
                    for id in r.start..r.end {
                        ctx.err()?;
                        let (h, state) = r.doc((id - r.start) as u32)?;
                        if v.visible(&h, state.as_deref())? {
                            keep.set(id as usize)?
                        }
                    }
                }
                let mut hash = sha256::Hasher::new();
                hash.write(&r.footer);
                let mut count = 0u64;
                for id in r.start..r.end {
                    if keep.has(id as usize)? {
                        hash.write(&id.to_le_bytes());
                        count += 1
                    }
                }
                let sha = hash.sum();
                manifest.extend(sha);
                let file = file_for(r);
                let shard = if let Some(old) = Shard::open(&file, sha, r.end - r.start)? {
                    old
                } else {
                    #[cfg(feature = "codec-probe")]
                    {
                        rebuilt += 1;
                    }
                    build(&file, r, ctx, &sha, &mut keep, count)?;
                    Shard::open(&file, sha, r.end - r.start)?.ok_or_else(bad)?
                };
                paths.insert(file);
                shards.push(shard);
            }
            #[cfg(feature = "codec-probe")]
            if std::env::var_os("LIVE_TRACE").is_some() {
                eprintln!(
                    "maintenance cut={} incremental={} sweep_us={} build_us={} shards={} rebuilt={}",
                    v.cut(),
                    reuse.is_some(),
                    sweep.as_micros(),
                    started.elapsed().as_micros(),
                    v.runs.len(),
                    rebuilt
                );
            }
            finish(&mut manifest);
            publish(root, &path, |w| w.write_all(&manifest))?;
            for entry in dostoevsky_core::goos::read_dir(root).map_err(|e| from_io(std::io::Error::from(e)))? {
                let file = root.join(&entry.name);
                if file
                    .file_name()
                    .and_then(|s| s.to_str())
                    .and_then(|s| s.strip_prefix("current-"))
                    .and_then(|s| s.strip_suffix(".live"))
                    .is_some_and(|s| s.len() == 16 && s.bytes().all(|c| c.is_ascii_hexdigit()))
                    && !paths.contains(&file)
                {
                    fs::remove_file(file).map_err(from_io)?;
                }
            }
        }
        let count = shards.iter().map(|x| x.count).sum();
        *slot = Some(Self {
            shards,
            count,
            cut: v.cut(),
            sources: v.runs.iter().map(Arc::downgrade).collect(),
        });
        Ok(slot.as_ref())
    }
    fn visit(&self, ctx: &Context, term: &[u8], mut emit: impl FnMut(u64) -> Result<()>) -> Result<()> {
        for shard in &self.shards {
            shard.visit(ctx, term, &mut emit)?
        }
        Ok(())
    }
    pub(in crate::index::segments) fn search(
        &self,
        v: &View,
        ctx: &Context,
        raw: &[&str],
        prefix: &str,
        k: usize,
    ) -> Result<LivePage> {
        let terms = parse_ascii_query_terms(raw)?;
        if terms.len() > 64 {
            return Err(limit());
        }
        let mut top = BTreeMap::new();
        if k > 0 && !terms.is_empty() {
            let mut allowed: Option<BTreeSet<u64>> = None;
            for t in &terms[1..] {
                let mut set = BTreeSet::new();
                self.visit(ctx, t.as_bytes(), |id| {
                    if allowed.as_ref().is_none_or(|a| a.contains(&id)) {
                        set.insert(id);
                    }
                    Ok(())
                })?;
                allowed = Some(set);
            }
            self.visit(ctx, terms[0].as_bytes(), |id| {
                if allowed.as_ref().is_some_and(|a| !a.contains(&id)) {
                    return Ok(());
                }
                let r = v.runs.get(v.runs.partition_point(|r| r.end <= id)).ok_or_else(bad)?;
                let hit = r
                    .doc(u32::try_from(id.checked_sub(r.start).ok_or_else(bad)?).map_err(|_| bad())?)?
                    .0;
                if matches_prefix(&hit.key, prefix) {
                    top.insert((hit.key.clone(), hit.revision_id.clone()), hit);
                    if top.len() > k {
                        top.pop_last();
                    }
                }
                Ok(())
            })?;
        }
        Ok(LivePage {
            indexed_count: v.cut(),
            snapshot: v.head.token(),
            results: top.into_values().collect(),
        })
    }
}
