use super::*;
use dostoevsky_core::segmented_node::{range_bytes, SEGMENT_MARKER};
use dostoevsky_format::frame3::*;
const RANGE: &str = "journal/segments/RANGE";
const MARK: &str = "journal/journal.v1";
const INDEX: &str = "journal/positions.bin";
const STRIDE: u64 = 64;
pub(super) fn log(i: u64) -> String {
    format!("journal/segments/seg-{i:016x}.log")
}
fn last(b: &[u8]) -> Result<u64> {
    require(b.len() == 20)?;
    let n = num(&b[8..16]);
    require(n > 0 && n <= 65536 && b == range_bytes(1, n))?;
    Ok(n)
}
pub(super) fn next<'a>(f: &mut impl Read, left: &mut u64, buf: &'a mut Vec<u8>) -> Result<(u8, &'a [u8])> {
    buf.resize(FRAME3_HEADER, 0);
    f.read_exact(buf).map_err(from_io)?;
    let n = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
    require(n <= FRAME3_MAX)?;
    buf.resize(n + FRAME3_HEADER, 0);
    *left = left.checked_sub(buf.len() as u64).ok_or_else(bad)?;
    f.read_exact(&mut buf[FRAME3_HEADER..]).map_err(from_io)?;
    let (t, v, _) = read_frame3(buf).map_err(|_| bad())?;
    Ok((t, v))
}
pub(super) fn check<'a>(v: &'a [u8], i: u64) -> Result<(Record3<'a>, &'a str, &'a str)> {
    let r = parse_record3(v).map_err(|_| bad())?;
    let id = std::str::from_utf8(r.id).map_err(|_| bad())?;
    let (_, k, hash, _) = producer_parts(id).ok_or_else(bad)?;
    let (_, body) = stored_content(r.value).ok_or_else(bad)?;
    require(r.partition == 0 && r.offset == i && k.as_bytes() == r.key && sha256::hex(&sha256::digest(body)) == hash)?;
    Ok((r, k, id))
}
fn scan(
    n: u64,
    mut open: impl FnMut(u64) -> Result<Input>,
    head: &Snapshot,
    mut anchor: impl FnMut(u64, u64, &[u8; 32]) -> Result<()>,
) -> Result<()> {
    let mut b = vec![];
    let mut h = Snapshot::default();
    for i in 1..=n {
        let src = open(i)?;
        let size = src.byte_len().map_err(from_io)?;
        let mut f = BufReader::with_capacity(65536, src.cursor(0).map_err(from_io)?);
        let mut header = [0; 16];
        f.read_exact(&mut header).map_err(from_io)?;
        require(&header == b"DOST0003\x03\0\0\0\x21\x10\x4e\xfe")?;
        let mut left = size - 16;
        let mut topic = false;
        let mut first = true;
        while left > 0 {
            let at = size - left;
            let (t, v) = next(&mut f, &mut left, &mut b)?;
            if first {
                require(t == 3 && v.len() == 28 && num(&v[..8]) == i)?;
                first = false;
            }
            match t {
                F3_RECORD => {
                    require(topic && h.count < head.count)?;
                    let (r, k, id) = check(v, h.count)?;
                    if h.count % STRIDE == 0 {
                        anchor(i, at, &h.chain)?
                    }
                    h.apply(h.count, k, id, r.value);
                }
                F3_TOPIC_DEF => {
                    let d = parse_topic_def3(v).map_err(|_| bad())?;
                    require(!topic && d.partition == 0 && d.number == 0 && d.topic == TOPIC.as_bytes())?;
                    topic = true;
                }
                3 => require(at == 16)?,
                6 => require(v == br#"{"Node":"local","Nodes":["local"],"Topics":{"memory":1}}"#)?,
                7 => require(v.len() == 20 && num(&v[12..]) == h.count)?,
                9 => require(v.len() == 20)?,
                _ => return Err(bad()),
            }
        }
        require(topic || (head.count == 0 && n == 1 && !first))?;
    }
    require(h.token() == head.token())
}
pub(super) fn collect(root: &Path, h: &Snapshot, p: &mut BTreeMap<String, Part>) -> Result<()> {
    let path = |s: &str| root.join(&s[8..]);
    require(fs::read(path(MARK)).map_err(from_io)? == SEGMENT_MARKER.as_bytes())?;
    let n = last(&fs::read(path(RANGE)).map_err(from_io)?)?;
    let mut idx = vec![];
    scan(
        n,
        |i| Ok(Input::Native(file(&path(&log(i)))?)),
        h,
        |i, at, chain| {
            idx.extend(i.to_le_bytes());
            idx.extend(at.to_le_bytes());
            idx.extend(chain);
            Ok(())
        },
    )?;
    for s in (1..=n).map(log).chain([MARK.to_owned(), RANGE.to_owned()]) {
        p.insert(s.clone(), Part::Disk(path(&s)));
    }
    p.insert(INDEX.into(), Part::Bytes(idx));
    Ok(())
}
pub(super) fn width(a: &Arc<Archive>) -> Result<u64> {
    let bytes = a.input(INDEX)?.byte_len().map_err(from_io)?;
    [48, 16]
        .into_iter()
        .find(|w| a.head.count.div_ceil(STRIDE).checked_mul(*w) == Some(bytes))
        .ok_or_else(bad)
}
pub(super) fn roots(a: &Arc<Archive>) -> Result<u64> {
    let mut b = [0; 20];
    let r = a.input(RANGE)?;
    require(r.byte_len().map_err(from_io)? == 20)?;
    r.read_exact_at(&mut b, 0).map_err(from_io)?;
    let n = last(&b)?;
    let mut m = [0; 24];
    let marker = a.input(MARK)?;
    require(marker.byte_len().map_err(from_io)? == 24)?;
    marker.read_exact_at(&mut m, 0).map_err(from_io)?;
    require(m == SEGMENT_MARKER.as_bytes() && width(a).is_ok())?;
    Ok(n)
}
pub(super) fn names(n: u64) -> impl Iterator<Item = String> {
    (1..=n).map(log).chain([MARK.into(), RANGE.into(), INDEX.into()])
}
pub(super) fn verify(a: &Arc<Archive>) -> Result<()> {
    let idx = a.input(INDEX)?;
    let width = width(a)?;
    let mut pos = 0;
    scan(
        roots(a)?,
        |i| a.input(&log(i)),
        &a.head,
        |i, at, chain| {
            let mut b = [0; 48];
            idx.read_exact_at(&mut b[..width as usize], pos).map_err(from_io)?;
            pos += width;
            require(width == 16 || &b[16..] == chain)?;
            require(i == num(&b[..8]) && at == num(&b[8..16]))
        },
    )
}
pub(super) fn read(a: &Arc<Archive>, offset: u64, id: &str) -> Result<Vec<u8>> {
    read_matching(a, offset, |actual| actual == id)
}
pub(super) fn read_hash(a: &Arc<Archive>, offset: u64, hash: &str) -> Result<Vec<u8>> {
    read_matching(a, offset, |actual| {
        producer_parts(actual).is_some_and(|(_, _, h, _)| h == hash)
    })
}
pub(super) fn read_matching(a: &Arc<Archive>, offset: u64, mut accept: impl FnMut(&str) -> bool) -> Result<Vec<u8>> {
    require(offset < a.head.count)?;
    let mut b = [0; 16];
    a.input(INDEX)?
        .read_exact_at(&mut b, offset / STRIDE * width(a)?)
        .map_err(from_io)?;
    let mut seg = num(&b[..8]);
    let mut pos = num(&b[8..]);
    let mut at = offset / STRIDE * STRIDE;
    let mut buf = vec![];
    loop {
        let src = a.input(&log(seg))?;
        let mut left = src.byte_len().map_err(from_io)?.checked_sub(pos).ok_or_else(bad)?;
        let mut f = src.cursor(pos).map_err(from_io)?;
        while left > 0 {
            let (t, v) = next(&mut f, &mut left, &mut buf)?;
            if t == F3_RECORD {
                let r = parse_record3(v).map_err(|_| bad())?;
                require(r.offset == at && r.partition == 0)?;
                if at == offset {
                    let (r, _, actual) = check(v, at)?;
                    require(accept(actual))?;
                    return Ok(r.value.to_vec());
                }
                at += 1;
            }
        }
        seg = seg.checked_add(1).ok_or_else(bad)?;
        pos = 16;
    }
}

// Correctness path for cuts inside a consolidated run. Never apply final-cut
// masks to an earlier prefix. Bound candidate memory even for common terms.
fn prefix(a: &Arc<Archive>, cut: u64, visit: impl FnMut(u64, &str, &str, &[u8]) -> Result<()>) -> Result<Snapshot> {
    replay(roots(a)?, |seg| a.input(&log(seg)), cut, visit)
}
pub(super) fn copy_prefix(dir: &Path, head: &Snapshot, w: &mut LiveStore) -> Result<()> {
    if head.count == 0 {
        return Ok(());
    }
    let ctx = Context::background();
    let mut batch = vec![];
    let mut bytes = 0;
    let h = replay(
        65536,
        |seg| file(&dir.join(&log(seg)[8..])).map(Input::Native),
        head.count,
        |_, _, id, value| {
            let (revision, _, hash, order) = producer_parts(id).ok_or_else(bad)?;
            let (path, body) = stored_content(value).ok_or_else(bad)?;
            batch.push(PreparedPut::from_bytes(revision, hash, body, order, path)?);
            bytes += value.len();
            if batch.len() >= 512 || bytes >= 1 << 20 {
                w.writer.publish_batch(&ctx, std::mem::take(&mut batch))?;
                bytes = 0;
            }
            Ok(())
        },
    )?;
    require(h.token() == head.token())?;
    if !batch.is_empty() {
        w.writer.publish_batch(&ctx, batch)?;
    }
    require(w.writer.cut_for_bundle()?.token() == head.token())
}
pub(super) fn replay(
    n: u64,
    open: impl Fn(u64) -> Result<Input>,
    cut: u64,
    mut visit: impl FnMut(u64, &str, &str, &[u8]) -> Result<()>,
) -> Result<Snapshot> {
    let mut h = Snapshot::default();
    let mut buf = Vec::new();
    for seg in 1..=n {
        let input = open(seg)?;
        let mut left = input.byte_len().map_err(from_io)?.checked_sub(16).ok_or_else(bad)?;
        let mut f = BufReader::with_capacity(65536, input.cursor(16).map_err(from_io)?);
        while left != 0 {
            let (kind, data) = next(&mut f, &mut left, &mut buf)?;
            if kind != F3_RECORD {
                continue;
            }
            let (r, key, id) = check(data, h.count)?;
            visit(h.count, key, id, r.value)?;
            h.apply(h.count, key, id, r.value);
            if h.count == cut {
                return Ok(h);
            }
        }
    }
    Err(bad())
}
pub(super) fn history_before(a: &Arc<Archive>, q: &[&str], k: usize, cut: u64) -> Result<LivePage> {
    let terms = parse_ascii_query_terms(q)?;
    if terms.len() > 64 {
        return Err(limit());
    }
    let all = u64::MAX >> (64 - terms.len());
    let mut after = None;
    let mut results = vec![];
    loop {
        let mut candidates = BTreeMap::new();
        let head = prefix(a, cut, |off, key, id, value| {
            let (rev, _, hash, order) = producer_parts(id).ok_or_else(bad)?;
            let (path, body) = stored_content(value).ok_or_else(bad)?;
            let mut seen = 0;
            tokenize_raw(body, |raw| {
                if seen != all {
                    for (i, t) in terms.iter().enumerate() {
                        if raw.eq_ignore_ascii_case(t.as_bytes()) {
                            seen |= 1u64 << i;
                        }
                    }
                }
            });
            if seen != all {
                return Ok(());
            }
            let rank = (key.to_string(), rev.to_string(), off);
            if after.as_ref().is_some_and(|last| &rank <= last) {
                return Ok(());
            }
            let meta = extract_meta(body);
            let hit = SearchHit {
                key: key.into(),
                revision_id: rev.into(),
                sha256: hash.into(),
                path: path.into(),
                order,
                offset: off as i64,
                score: None,
            };
            candidates.insert(rank, (hit, meta.state_key));
            if candidates.len() > 4096 {
                candidates.pop_last();
            }
            Ok(())
        })?;
        let more = candidates.len() == 4096;
        after = candidates.last_key_value().map(|(key, _)| key.clone());
        if !candidates.is_empty() {
            let mut m = Mem::default();
            for (hit, state) in candidates.values() {
                m.masks.insert(mask(1, hit.key.as_bytes()), 0);
                m.masks.insert(mask(3, &hit.offset.to_le_bytes()), 0);
                if let Some(s) = state {
                    m.masks.insert(mask(2, s.as_bytes()), 0);
                }
            }
            let mut mark = |key, v| {
                if let Some(n) = m.masks.get_mut(&key) {
                    *n = (*n).max(v)
                }
            };
            let checked = prefix(a, cut, |off, key, id, value| {
                let (_, _, _, order) = producer_parts(id).ok_or_else(bad)?;
                mark(mask(1, key.as_bytes()), order);
                let meta = extract_meta(stored_content(value).ok_or_else(bad)?.1);
                if let Some(s) = meta.state_key {
                    mark(mask(2, s.as_bytes()), off + 1);
                }
                if let Some(t) = meta.supersedes_offset.filter(|t| *t < off) {
                    mark(mask(3, &t.to_le_bytes()), 1);
                }
                Ok(())
            })?;
            require(head.chain == checked.chain)?;
            let view = View {
                active: vec![m],
                ..View::default()
            };
            for (hit, s) in candidates.into_values() {
                if results.len() == k {
                    break;
                }
                if view.visible(&hit, s.as_deref())? {
                    results.push(hit)
                }
            }
        }
        if !more || results.len() == k {
            return Ok(LivePage {
                indexed_count: cut,
                snapshot: head.token(),
                results,
            });
        }
    }
}

struct Capped(File, u64);
impl ExtentReader for Capped {
    fn byte_len(&self) -> io::Result<u64> {
        Ok(self.1)
    }
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        if offset > self.1 || buf.len() as u64 > self.1 - offset {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        FileExt::read_exact_at(&self.0, buf, offset)
    }
}
pub(super) struct Logs {
    root: PathBuf,
    range: Vec<u8>,
    caps: Vec<(u64, u64, u64)>,
}
impl Logs {
    pub(super) fn capture(root: &Path) -> Result<Self> {
        let range = fs::read(root.join(&RANGE[8..])).map_err(from_io)?;
        let n = last(&range)?;
        require(fs::read(root.join(&MARK[8..])).map_err(from_io)? == SEGMENT_MARKER.as_bytes())?;
        let mut caps = Vec::new();
        for i in 1..=n {
            let m = fs::symlink_metadata(root.join(&log(i)[8..])).map_err(from_io)?;
            require(m.is_file() && m.len() >= 16)?;
            caps.push((m.dev(), m.ino(), m.len()));
        }
        Ok(Self {
            root: root.into(),
            range,
            caps,
        })
    }
    pub(super) fn collect(self, h: &Snapshot, p: &mut BTreeMap<String, Part>) -> Result<()> {
        let mut idx = vec![];
        scan(
            self.caps.len() as u64,
            |i| {
                let path = self.root.join(&log(i)[8..]);
                let (dev, ino, len) = self.caps[i as usize - 1];
                let f = file(&path)?;
                let m = f.metadata().map_err(from_io)?;
                require((m.dev(), m.ino()) == (dev, ino) && m.len() >= len)?;
                p.insert(log(i), Part::Bounded(path, dev, ino, len));
                Ok(Input::Virtual(Arc::new(Capped(f, len))))
            },
            h,
            |i, at, chain| {
                idx.extend(i.to_le_bytes());
                idx.extend(at.to_le_bytes());
                idx.extend(chain);
                Ok(())
            },
        )?;
        p.insert(INDEX.into(), Part::Bytes(idx));
        p.insert(RANGE.into(), Part::Bytes(self.range));
        p.insert(MARK.into(), Part::Bytes(SEGMENT_MARKER.as_bytes().to_vec()));
        Ok(())
    }
}
