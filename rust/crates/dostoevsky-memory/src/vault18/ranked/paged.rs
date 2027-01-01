//! Prototype (P10 step 1), opt-in: the dictionary and postings of a saved view in sealed 16 KiB pages, read for
//! the terms a query asks for. The root, read whole, holds the document table and where each dictionary segment
//! starts. Dictionary and postings are one byte stream cut into pages; a range may span pages.
use super::saved::{string_out, take, text, word, CAP};
use super::*;
use std::cell::RefCell;

pub(super) const IPAGE: u64 = 16384;
const IPAY: usize = IPAGE as usize - 16;

fn aad(domain: &[u8], generation: u64, seq: u64, index: u64) -> Vec<u8> {
    let mut a = domain.to_vec();
    for x in [generation, seq, index] {
        a.extend(x.to_be_bytes());
    }
    a
}

struct Segment {
    first: String,
    off: u64,
    len: u64,
}

/// Lays out postings then dictionary segments. Returns the stream and appends the segment table to `root`.
pub(super) fn layout(post: &BTreeMap<String, List>, root: &mut Vec<u8>) -> R<Vec<u8>> {
    let mut stream = vec![];
    let mut entries = vec![];
    for (term, l) in post {
        entries.push((term, l.p.len() as u64, stream.len() as u64));
        for &(j, tf) in &l.p {
            stream.extend((((j as u64) << 32) | tf as u64).to_be_bytes());
        }
        require(stream.len() <= CAP, "rank cap")?;
    }
    let mut segments: Vec<Segment> = vec![];
    for (term, df, off) in entries {
        let size = (24 + term.len()) as u64;
        if segments.last().is_none_or(|s| s.len + size > IPAY as u64) {
            segments.push(Segment {
                first: term.clone(),
                off: stream.len() as u64,
                len: 0,
            });
        }
        string_out(&mut stream, term);
        word(&mut stream, df);
        word(&mut stream, off);
        segments.last_mut().ok_or_else(bad)?.len += size;
        require(stream.len() <= CAP, "rank cap")?;
    }
    word(root, stream.len() as u64);
    word(root, segments.len() as u64);
    for s in segments {
        string_out(root, &s.first);
        word(root, s.off);
        word(root, s.len);
    }
    Ok(stream)
}

/// Seals the stream into pages written from `at`. Returns how many.
pub(super) fn write(
    f: &File,
    at: u64,
    key: &LessSafeKey,
    domain: &[u8],
    generation: u64,
    seq: u64,
    stream: &[u8],
) -> R<u64> {
    let mut count = 0;
    for chunk in stream.chunks(IPAY) {
        let mut plain = chunk.to_vec();
        plain.resize(IPAY, 0);
        let page = seal(key, count, &aad(domain, generation, seq, count), plain)?;
        f.write_all_at(&page, at + count * IPAGE)?;
        count += 1;
    }
    Ok(count)
}

/// The segment table, refused unless it has the writer's shape: non-empty segments in term order, each starting
/// where the last ended, the last ending the stream. A gap would make a term that is there look absent.
fn table(b: &mut &[u8], len: u64) -> R<Vec<Segment>> {
    let n = usize::try_from(take(b)?).map_err(err)?;
    require(n <= b.len() / 24 && (n == 0) == (len == 0), "rank segments")?;
    let mut segments: Vec<Segment> = Vec::with_capacity(n);
    for _ in 0..n {
        let s = Segment {
            first: text(b)?,
            off: take(b)?,
            len: take(b)?,
        };
        // Postings come before the first segment, so only the later ones have a fixed start.
        require(
            s.len > 0
                && segments
                    .last()
                    .is_none_or(|p| p.first < s.first && p.off + p.len == s.off)
                && s.off.checked_add(s.len).is_some_and(|end| end <= len),
            "rank segment",
        )?;
        segments.push(s);
    }
    require(segments.last().is_none_or(|s| s.off + s.len == len), "rank segment")?;
    Ok(segments)
}

/// A page number and its decrypted bytes.
type Page = Option<(u64, Vec<u8>)>;

pub(super) struct Lazy {
    file: File,
    at: u64,
    pages: u64,
    key: LessSafeKey,
    domain: Vec<u8>,
    generation: u64,
    seq: u64,
    len: u64,
    segments: Vec<Segment>,
    /// The odd and the even page read last. A segment or a list often straddles two neighbouring pages.
    last: RefCell<[Page; 2]>,
}

impl Lazy {
    /// `b` is the part of the root that follows the document table.
    #[allow(clippy::too_many_arguments)] // the parts of one saved file's identity
    pub(super) fn parse(
        b: &mut &[u8],
        file: File,
        at: u64,
        pages: u64,
        key: LessSafeKey,
        domain: Vec<u8>,
        generation: u64,
        seq: u64,
    ) -> R<Self> {
        let len = take(b)?;
        require(len.div_ceil(IPAY as u64) == pages, "rank pages")?;
        let segments = table(b, len)?;
        require(b.is_empty(), "rank trailing")?;
        Ok(Self {
            file,
            at,
            pages,
            key,
            domain,
            generation,
            seq,
            len,
            segments,
            last: RefCell::new([None, None]),
        })
    }
    fn page(&self, i: u64) -> R<Vec<u8>> {
        require(i < self.pages, "rank page")?;
        let sealed = read(&self.file, self.at + i * IPAGE, IPAGE as usize)?;
        open(&self.key, i, &aad(&self.domain, self.generation, self.seq, i), sealed)
    }
    fn range(&self, mut pos: u64, len: u64) -> R<Vec<u8>> {
        require(pos.checked_add(len).is_some_and(|end| end <= self.len), "rank range")?;
        let mut out = Vec::with_capacity(len as usize);
        while (out.len() as u64) < len {
            let i = pos / IPAY as u64;
            let mut cached = self.last.borrow_mut();
            let last = &mut cached[(i % 2) as usize];
            if last.as_ref().map(|x| x.0) != Some(i) {
                *last = Some((i, self.page(i)?));
            }
            let start = (pos % IPAY as u64) as usize;
            let m = (len as usize - out.len()).min(IPAY - start);
            out.extend_from_slice(&last.as_ref().ok_or_else(bad)?.1[start..start + m]);
            pos += m as u64;
        }
        Ok(out)
    }
    /// The `(document, term frequency)` pairs of a term, or none when no document has it.
    pub(super) fn lookup(&self, term: &str, docs: usize) -> R<Option<Vec<u64>>> {
        let at = self.segments.partition_point(|s| s.first.as_str() <= term);
        let Some(s) = at.checked_sub(1).map(|i| &self.segments[i]) else {
            return Ok(None);
        };
        let data = self.range(s.off, s.len)?;
        let mut b = data.as_slice();
        while !b.is_empty() {
            // Compared in place: a segment holds hundreds of terms, in order.
            let size = usize::try_from(take(&mut b)?).map_err(err)?;
            let (found, rest) = b.split_at_checked(size).ok_or_else(bad)?;
            b = rest;
            let n = take(&mut b)?;
            let off = take(&mut b)?;
            if found > term.as_bytes() {
                break;
            }
            if found == term.as_bytes() {
                require(n > 0 && n <= docs as u64, "rank list")?;
                let raw = self.range(off, n * 8)?;
                return Ok(Some(raw.chunks_exact(8).map(u).collect()));
            }
        }
        Ok(None)
    }
    /// The first `limit` terms of the dictionary that start with `prefix`, in term order.
    pub(super) fn prefixed(&self, prefix: &str, limit: usize) -> R<Vec<String>> {
        let at = self.segments.partition_point(|s| s.first.as_str() <= prefix);
        let mut out = vec![];
        for s in &self.segments[at.saturating_sub(1)..] {
            if s.first.as_str() > prefix && !s.first.starts_with(prefix) {
                break;
            }
            let data = self.range(s.off, s.len)?;
            let mut b = data.as_slice();
            while !b.is_empty() && out.len() < limit {
                let found = text(&mut b)?;
                take(&mut b)?;
                take(&mut b)?;
                if found.starts_with(prefix) {
                    out.push(found);
                }
            }
            if out.len() == limit {
                break;
            }
        }
        Ok(out)
    }
    pub(super) fn scrub(&self) -> R<()> {
        (0..self.pages).try_for_each(|i| self.page(i).map(drop))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paged_segment_table_shape() {
        let parse = |len, segments: &[(&str, u64, u64)]| {
            let mut b = vec![];
            word(&mut b, segments.len() as u64);
            for &(first, off, n) in segments {
                string_out(&mut b, first);
                word(&mut b, off);
                word(&mut b, n);
            }
            table(&mut b.as_slice(), len).is_ok()
        };
        assert!(parse(0, &[]));
        assert!(parse(100, &[("a", 16, 40), ("b", 56, 44)]));
        assert!(!parse(100, &[]), "a stream with no segments");
        assert!(!parse(100, &[("a", 100, 0)]), "an empty segment");
        assert!(!parse(100, &[("a", 16, 40), ("b", 60, 40)]), "a gap");
        assert!(!parse(100, &[("a", 16, 40), ("b", 50, 50)]), "an overlap");
        assert!(!parse(100, &[("a", 16, 40)]), "a tail no segment covers");
        assert!(!parse(100, &[("b", 16, 40), ("a", 56, 44)]), "out of order");
        assert!(!parse(100, &[("a", u64::MAX, 2)]), "overflow");
    }
}
