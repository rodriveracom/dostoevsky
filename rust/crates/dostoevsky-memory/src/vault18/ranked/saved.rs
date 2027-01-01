//! A saved copy of the ranked view for one commit. Two independently replaceable files per analyzer: encrypted
//! body pages, a sealed directory and a fixed authenticated trailer. The WAL stays the only authority, and any
//! file that does not verify is rebuilt from it. Ported from the P07 lab package.
use super::paged::{self, IPAGE};
use super::*;
pub(super) const CAP: usize = 256 * 1024 * 1024;
const TRAILER: usize = 16 + 16 + 8 * 5 + 32 * 3;
struct Header {
    file: File,
    slot: u64,
    salt: Salt,
    generation: u64,
    seq: u64,
    end: u64,
    head: Key,
    pages: u64,
    /// Pages of dictionary and postings; only the paged format has any.
    index_pages: u64,
    bytes: usize,
    digest: Key,
}
impl Header {
    /// Where the sealed directory (in the paged format, the root) starts.
    fn directory(&self) -> u64 {
        self.pages * PAGE + self.index_pages * IPAGE
    }
}
fn path(c: &Compartment, analyzer: Analyzer, slot: u64) -> PathBuf {
    let kind = if c.rank_paged { "rankp" } else { "rank" };
    c.rank_path
        .with_extension(format!("{kind}.{}.{}", analyzer as u8, slot))
}
fn domain(paged: bool, analyzer: Analyzer, slot: u64) -> Vec<u8> {
    let mut v = if paged {
        b"d0.rank.v2".to_vec()
    } else {
        b"d0.rank.v1".to_vec()
    };
    v.extend([analyzer as u8, slot as u8]);
    v.extend(hash(STOP.as_bytes()));
    v.extend(hash(include_bytes!("../ranked.rs")));
    if analyzer == Analyzer::Unicode2 {
        v.extend(hash(include_bytes!("unicode2.rs")));
    }
    if paged {
        v.extend(hash(include_bytes!("paged.rs")));
    }
    v.extend(std::char::UNICODE_VERSION.0.to_be_bytes());
    v.extend([std::char::UNICODE_VERSION.1, std::char::UNICODE_VERSION.2]);
    v
}
fn header(c: &Compartment, analyzer: Analyzer, slot: u64) -> R<Header> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path(c, analyzer, slot))?;
    let trailer = if c.rank_paged { TRAILER + 8 } else { TRAILER };
    let at = file.metadata()?.len().checked_sub(trailer as u64).ok_or_else(bad)?;
    let tail = read(&file, at, trailer)?;
    let salt: Salt = tail[..16].try_into().map_err(err)?;
    let k = cipher(&c.key, &salt, b"d0.rank.header")?;
    let b = open(&k, 0, &domain(c.rank_paged, analyzer, slot), tail[16..].to_vec())?;
    let pages = u(&b[24..]);
    let bytes = u(&b[32..]);
    let index_pages = if c.rank_paged { u(&b[136..]) } else { 0 };
    let end = pages
        .checked_mul(PAGE)
        .zip(index_pages.checked_mul(IPAGE))
        .and_then(|(body, index)| body.checked_add(index))
        .and_then(|i| i.checked_add(bytes));
    require(end == Some(at) && bytes <= CAP as u64 + 16, "rank length")?;
    require(hash(&salt) == b[104..136], "salt")?;
    Ok(Header {
        file,
        slot,
        salt,
        generation: u(&b),
        seq: u(&b[8..]),
        end: u(&b[16..]),
        pages,
        index_pages,
        bytes: bytes as usize,
        head: b[40..72].try_into().map_err(err)?,
        digest: b[72..104].try_into().map_err(err)?,
    })
}
fn slots(c: &Compartment, analyzer: Analyzer) -> R<Vec<Header>> {
    let mut out = vec![];
    for slot in 0..2 {
        if let Ok(h) = header(c, analyzer, slot) {
            require(
                h.seq < c.state.seq || (h.seq == c.state.seq && h.head == c.state.head && h.end == c.state.end),
                "D0_DIVERGENT_CUT",
            )?;
            out.push(h);
        }
    }
    out.sort_by_key(|h| Reverse(h.generation));
    Ok(out)
}
pub(super) fn word(b: &mut Vec<u8>, v: u64) {
    b.extend(v.to_be_bytes())
}
pub(super) fn string_out(b: &mut Vec<u8>, s: &str) {
    word(b, s.len() as u64);
    b.extend(s.as_bytes())
}
pub(super) fn take(b: &mut &[u8]) -> R<u64> {
    require(b.len() >= 8, "rank short")?;
    let n = u(b);
    *b = &b[8..];
    Ok(n)
}
pub(super) fn text(b: &mut &[u8]) -> R<String> {
    let n = usize::try_from(take(b)?).map_err(err)?;
    let (t, rest) = b.split_at_checked(n).ok_or_else(bad)?;
    *b = rest;
    String::from_utf8(t.to_vec()).map_err(err)
}
fn binding(generation: u64, slot: u64, analyzer: Analyzer) -> Option<[u8; 10]> {
    let mut b = [0; 10];
    b[..8].copy_from_slice(&generation.to_be_bytes());
    b[8] = slot as u8;
    b[9] = analyzer as u8;
    Some(b)
}
#[allow(clippy::manual_is_multiple_of)] // keeps the crate building on older compilers
fn restore(c: &Compartment, analyzer: Analyzer, h: Header) -> R<View> {
    let off = h.directory();
    let data = read(&h.file, off, h.bytes)?;
    require(hash(&data) == h.digest, "rank digest")?;
    let data = open(
        &cipher(&c.key, &h.salt, b"d0.rank.index")?,
        0,
        &domain(c.rank_paged, analyzer, h.slot),
        data,
    )?;
    let mut b = data.as_slice();
    let nd = usize::try_from(take(&mut b)?).map_err(err)?;
    require(nd <= b.len() / 88, "rank doc count")?;
    let mut docs = Vec::with_capacity(nd);
    let mut sessions = BTreeMap::<String, Vec<usize>>::new();
    let mut by_version = BTreeMap::new();
    let mut total = 0u64;
    for _ in 0..nd {
        let r = Row {
            id: text(&mut b)?,
            source: text(&mut b)?,
            session: text(&mut b)?,
            date: text(&mut b)?,
            fact: take(&mut b)? != 0,
            order: take(&mut b)?,
            turn: take(&mut b)?,
            text: String::new(),
            retract: None,
        };
        let version = text(&mut b)?;
        let pos = take(&mut b)? as usize;
        let len = take(&mut b)? as usize;
        let dl = u32::try_from(take(&mut b)?).map_err(err)?;
        require(
            pos.checked_add(len).is_some_and(|p| p as u64 <= h.pages * PAY as u64),
            "rank position",
        )?;
        let i = docs.len();
        if !r.fact {
            sessions.entry(r.session.clone()).or_default().push(i)
        }
        by_version.insert(version.clone(), i);
        total += dl as u64;
        docs.push(Doc {
            r,
            version,
            pos,
            len,
            dl,
        });
    }
    for ids in sessions.values_mut() {
        ids.sort_by_key(|&i| (docs[i].r.turn, &docs[i].r.id, i))
    }
    // In term order, so that the map is built in one pass rather than one insert at a time.
    let mut post = Vec::<(String, List)>::new();
    let mut lazy = None;
    if c.rank_paged {
        lazy = Some(paged::Lazy::parse(
            &mut b,
            h.file.try_clone()?,
            h.pages * PAGE,
            h.index_pages,
            cipher(&c.key, &h.salt, b"d0.rank.page")?,
            domain(true, analyzer, h.slot),
            h.generation,
            h.seq,
        )?);
    } else {
        let nt = usize::try_from(take(&mut b)?).map_err(err)?;
        require(nt <= b.len() / 16, "rank terms")?;
        post.reserve_exact(nt);
        for _ in 0..nt {
            let term = text(&mut b)?;
            require(post.last().is_none_or(|p| p.0.as_str() < term.as_str()), "rank order")?;
            let n = usize::try_from(take(&mut b)?).map_err(err)?;
            require(n > 0 && n <= nd && n <= b.len() / 8, "rank list")?;
            let mut list = List {
                p: Vec::with_capacity(n),
                blocks: Vec::with_capacity(n.div_ceil(128)),
            };
            for _ in 0..n {
                let pair = take(&mut b)?;
                let j = (pair >> 32) as u32;
                let dl = docs.get(j as usize).ok_or_else(bad)?.dl;
                list.push(j, pair as u32, dl);
            }
            post.push((term, list));
        }
        require(b.is_empty(), "rank trailing")?;
    }
    let pages = Pages {
        binding: binding(h.generation, h.slot, analyzer),
        file: h.file,
        key: cipher(&c.key, &h.salt, b"d0.rank.body")?,
        next: h.pages,
        buf: vec![],
        damaged: Default::default(),
    };
    let avg = total as f64 / docs.len().max(1) as f64;
    let cursor = derive(&c.key, b"d01-cursor-salt!", b"d0.1/cursor")?;
    Ok(View {
        docs,
        post: post.into_iter().collect(),
        expanded: BTreeMap::new(),
        lazy,
        sessions,
        by_version,
        pages,
        analyzer,
        hidden: vec![],
        cut: h.seq,
        avg,
        cursor,
    })
}
pub(super) fn mount(c: &mut Compartment, analyzer: Analyzer, hidden: Vec<String>) -> R<View> {
    let mut status = "rebuilt";
    if hidden.is_empty() {
        for h in slots(c, analyzer)? {
            if h.seq == c.state.seq {
                if let Ok(view) = restore(c, analyzer, h) {
                    c.rank_status = "loaded";
                    return Ok(view);
                }
                status = "damaged";
            }
        }
    }
    c.rank_status = status;
    View::build(c, analyzer, hidden)
}
pub(super) fn save(c: &mut Compartment) -> R<()> {
    let Some(v) = c.ranked.as_ref() else { return Ok(()) };
    // A paged view holds only the terms it was asked for: it is never a source to save from.
    if v.lazy.is_some() {
        return Ok(());
    }
    if !v.hidden.is_empty() || !matches!(c.rank_status, "rebuilt" | "damaged") {
        return Ok(());
    }
    let analyzer = v.analyzer;
    let heads = slots(c, analyzer)?;
    let generation = heads
        .first()
        .map_or(0, |h| h.generation)
        .checked_add(1)
        .ok_or_else(bad)?;
    let mut slot = 0;
    for h in heads {
        let data = read(&h.file, h.directory(), h.bytes)?;
        if hash(&data) == h.digest {
            slot = 1 - h.slot;
            break;
        }
    }
    let target = path(c, analyzer, slot);
    let tmp = target.with_extension(format!("{}.tmp", slot));
    if let Err(e) = fs::remove_file(&tmp) {
        if e.kind() != io::ErrorKind::NotFound {
            return Err(e);
        }
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    let salt: Salt = random()?;
    let mut pages = Pages {
        binding: binding(generation, slot, analyzer),
        file,
        key: cipher(&c.key, &salt, b"d0.rank.body")?,
        next: 0,
        buf: vec![],
        damaged: Default::default(),
    };
    let mut b = vec![];
    let mut last = None;
    word(&mut b, v.docs.len() as u64);
    for d in &v.docs {
        let r = &d.r;
        let pos = pages.put(v.pages.cached(&mut last, d.pos, d.len)?.as_bytes())?;
        for s in [&r.id, &r.source, &r.session, &r.date] {
            string_out(&mut b, s)
        }
        for x in [r.fact as u64, r.order, r.turn] {
            word(&mut b, x)
        }
        string_out(&mut b, &d.version);
        for x in [pos as u64, d.len as u64, d.dl as u64] {
            word(&mut b, x)
        }
        require(b.len() <= CAP, "rank cap")?;
    }
    pages.flush()?;
    let mut index_pages = 0;
    let body = pages.next * PAGE;
    if c.rank_paged {
        let stream = paged::layout(&v.post, &mut b)?;
        require(b.len() + stream.len() <= CAP, "rank cap")?;
        let key = cipher(&c.key, &salt, b"d0.rank.page")?;
        let d = domain(true, analyzer, slot);
        index_pages = paged::write(&pages.file, body, &key, &d, generation, c.state.seq, &stream)?;
    } else {
        word(&mut b, v.post.len() as u64);
        for (term, l) in &v.post {
            string_out(&mut b, term);
            word(&mut b, l.p.len() as u64);
            require(b.len() + 8 * l.p.len() <= CAP, "rank cap")?;
            for &(j, tf) in &l.p {
                word(&mut b, ((j as u64) << 32) | tf as u64)
            }
        }
    }
    let data = seal(
        &cipher(&c.key, &salt, b"d0.rank.index")?,
        0,
        &domain(c.rank_paged, analyzer, slot),
        b,
    )?;
    let off = body + index_pages * IPAGE;
    let f = &pages.file;
    f.write_all_at(&data, off)?;
    durable30::hook("rank_before_data_sync")?;
    f.sync_all()?;
    let dir = File::open(target.parent().ok_or_else(bad)?)?;
    dir.sync_all()?;
    durable30::hook("rank_data_synced")?;
    let mut header = vec![];
    for x in [generation, c.state.seq, c.state.end, pages.next, data.len() as u64] {
        word(&mut header, x)
    }
    header.extend(c.state.head);
    header.extend(hash(&data));
    header.extend(hash(&salt));
    if c.rank_paged {
        word(&mut header, index_pages);
    }
    let mut tail = salt.to_vec();
    tail.extend(seal(
        &cipher(&c.key, &salt, b"d0.rank.header")?,
        0,
        &domain(c.rank_paged, analyzer, slot),
        header,
    )?);
    durable30::hook("rank_before_header")?;
    f.write_all_at(&tail, off + data.len() as u64)?;
    f.sync_all()?;
    durable30::hook("rank_after_header")?;
    fs::rename(&tmp, &target)?;
    dir.sync_all()?;
    durable30::hook("rank_published")?;
    c.rank_status = "saved";
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    const Q: &str = r#"{"op":"rank","query":"ginger"}"#;
    const PUT: &str = r#"{"op":"put","rows":[{"id":"lab/doc/k","text":"ginger tea"}]}"#;
    fn fixture() -> R<(Temp, Vault)> {
        let p = std::env::temp_dir().join(format!("saved-{}", u(&random::<8>()?)));
        let v = Vault::open(&p)?;
        Ok((Temp(p), v))
    }
    fn open_a(v: &Vault) -> R<Compartment> {
        v.compartment_with_persistence("a", &[1; 32], Some(false))
    }
    fn open_paged(v: &Vault) -> R<Compartment> {
        let mut c = open_a(v)?;
        c.experimental_paged_ranked(true);
        Ok(c)
    }
    /// Enough documents and distinct terms that postings lists and the dictionary each span several index pages,
    /// with one term longer than a page.
    fn many_terms(c: &mut Compartment) -> R<String> {
        let long = "z".repeat(20_000);
        for batch in 0..3 {
            let rows: Vec<String> = (0..900)
                .map(|i| {
                    let n = batch * 900 + i;
                    let (session, day, extra) = (n % 7, 1 + n % 28, "tea ".repeat(n % 5));
                    format!(
                        r#"{{"id":"lab/doc/k{n}","text":"ginger {extra}n{n} only{n}x{session}","session":"s{session}","turn":{n},"date":"2026-01-{day:02}"}}"#
                    )
                })
                .collect();
            c.d0(&format!(r#"{{"op":"put","rows":[{}]}}"#, rows.join(",")))?;
        }
        c.d0(&format!(
            r#"{{"op":"put","rows":[{{"id":"lab/doc/long","text":"ginger {long}"}}]}}"#
        ))?;
        Ok(long)
    }
    fn paged_queries(long: &str) -> Vec<String> {
        let mut q: Vec<String> = [
            Q,
            r#"{"op":"rank","query":"tea n7 only2699x4","limit":50}"#,
            r#"{"op":"rank","query":"ginger tea","mode":"and","limit":20}"#,
            r#"{"op":"rank","query":"ginger tea","exhaustive":true}"#,
            r#"{"op":"rank","query":"ginger","date_from":"2026-01-10","date_to":"2026-01-12"}"#,
            r#"{"op":"many","queries":["ginger","n1500 tea","nothing"],"limit":10}"#,
            r#"{"op":"rank","query":"aaaa zzzz absent0"}"#,
        ]
        .map(str::to_owned)
        .to_vec();
        q.push(format!(r#"{{"op":"rank","query":"{long}"}}"#));
        q
    }
    /// The paged view answers exactly as a rebuilt one, holding only the terms it was asked for; a handle that
    /// does not opt in neither writes nor reads the paged files.
    #[test]
    fn paged_parity() -> R<()> {
        let (t, v) = fixture()?;
        let mut c = open_a(&v)?;
        let long = many_terms(&mut c)?;
        let queries = paged_queries(&long);
        let mut rebuilt = vec![];
        for q in &queries {
            rebuilt.push(c.d0(q)?);
        }
        let next = parse(rebuilt[0].as_bytes())?;
        let next = get(&next, "next_cursor", "")?;
        assert!(!next.is_empty());
        let second = format!(r#"{{"op":"rank","query":"ginger","cursor":"{next}"}}"#);
        let page2 = c.d0(&second)?;
        c.flush_ranked("unicode1")?;
        let v1 = fs::read(path(&c, Analyzer::Unicode1, 0))?;
        assert!(fs::read_dir(&t.0)?.all(|e| !e.unwrap().file_name().to_string_lossy().contains("rankp")));
        c.experimental_paged_ranked(true);
        assert_eq!(c.d0(Q)?, rebuilt[0]);
        assert_eq!(c.rank_status(), "rebuilt", "nothing paged saved yet");
        c.flush_ranked("unicode1")?;
        assert_eq!(c.rank_status(), "saved");
        let h = header(&c, Analyzer::Unicode1, 0)?;
        assert!(h.index_pages > 3, "{}", h.index_pages);
        drop(c);
        let mut c = open_paged(&v)?;
        assert_eq!(c.d0(Q)?, rebuilt[0]);
        assert_eq!(c.rank_status(), "loaded");
        let view = c.ranked.as_ref().unwrap();
        assert!(view.lazy.is_some());
        assert_eq!(view.post.keys().collect::<Vec<_>>(), ["ginger"]);
        for (q, want) in queries.iter().zip(&rebuilt) {
            assert_eq!(&c.d0(q)?, want, "{}", &q[..q.len().min(80)]);
        }
        assert_eq!(c.d0(&second)?, page2);
        assert_eq!(c.rank_status(), "loaded");
        c.scrub_ranked()?;
        // Saving from a paged view would drop the terms it never read.
        c.flush_ranked("unicode1")?;
        assert_eq!(c.rank_status(), "loaded");
        drop(c);
        let mut c = open_a(&v)?;
        assert_eq!(c.d0(Q)?, rebuilt[0]);
        assert_eq!(c.rank_status(), "loaded");
        assert!(c.ranked.as_ref().unwrap().lazy.is_none());
        assert_eq!(
            fs::read(path(&c, Analyzer::Unicode1, 0))?,
            v1,
            "the default file is untouched"
        );
        Ok(())
    }
    /// A damaged, swapped, truncated or stale paged file never changes an answer.
    #[test]
    fn paged_damage_and_staleness() -> R<()> {
        let (_t, v) = fixture()?;
        let mut c = open_paged(&v)?;
        let long = many_terms(&mut c)?;
        let queries = paged_queries(&long);
        let mut want = vec![];
        for q in &queries {
            want.push(c.d0(q)?);
        }
        c.d0(Q)?;
        c.flush_ranked("unicode1")?;
        let p = path(&c, Analyzer::Unicode1, 0);
        let h = header(&c, Analyzer::Unicode1, 0)?;
        let (start, count) = ((h.pages * PAGE) as usize, h.index_pages as usize);
        let (ipage, root) = (IPAGE as usize, h.directory() as usize);
        drop(c);
        let good = fs::read(&p)?;
        let mut cases = vec![];
        for i in 0..count {
            let mut x = good.clone();
            x[start + i * ipage + 100] ^= 1;
            cases.push((format!("flip {i}"), x));
        }
        let mut x = good.clone();
        for i in 0..ipage {
            x.swap(start + i, start + ipage + i);
        }
        cases.push(("swap".into(), x));
        let mut seen_damaged = 0;
        for (name, data) in &cases {
            fs::write(&p, data)?;
            let mut c = open_paged(&v)?;
            for (q, want) in queries.iter().zip(&want) {
                assert_eq!(&c.d0(q)?, want, "{name}");
            }
            match c.rank_status() {
                "damaged" => seen_damaged += 1,
                "loaded" => assert!(c.scrub_ranked().is_err(), "{name}: the scrub reads every page"),
                other => panic!("{name}: {other}"),
            }
        }
        assert!(seen_damaged > 0);
        // A damaged root, a shorter file and a damaged trailer are caught before any answer.
        let mut bad_root = good.clone();
        bad_root[root + 5] ^= 1;
        let cut = good[ipage..].to_vec();
        let mut bad_tail = good.clone();
        *bad_tail.last_mut().unwrap() ^= 1;
        for (data, status) in [(bad_root, "damaged"), (cut, "rebuilt"), (bad_tail, "rebuilt")] {
            fs::write(&p, data)?;
            let mut c = open_paged(&v)?;
            assert_eq!(c.d0(Q)?, want[0]);
            assert_eq!(c.rank_status(), status);
        }
        // The other slot's name does not make the file readable, and an older commit is not served.
        fs::write(&p, &good)?;
        let c = open_paged(&v)?;
        let other = path(&c, Analyzer::Unicode1, 1);
        drop(c);
        fs::rename(&p, &other)?;
        let mut c = open_paged(&v)?;
        assert_eq!(c.d0(Q)?, want[0]);
        assert_eq!(c.rank_status(), "rebuilt");
        fs::rename(&other, &p)?;
        c.d0(r#"{"op":"put","rows":[{"id":"lab/doc/new","text":"ginger nutmeg"}]}"#)?;
        drop(c);
        let mut c = open_paged(&v)?;
        assert!(c.d0(r#"{"op":"rank","query":"nutmeg"}"#)?.contains("lab/doc/new"));
        assert_eq!(c.rank_status(), "rebuilt");
        Ok(())
    }
    /// An unfinished word finds the same terms whether the view holds the whole dictionary or reads its pages.
    #[test]
    fn prefix_paged_parity() -> R<()> {
        let (_t, v) = fixture()?;
        let mut c = open_paged(&v)?;
        many_terms(&mut c)?;
        let q = |word: &str| format!(r#"{{"op":"rank","query":"{word}","analyzer":"unicode2","limit":50}}"#);
        let words = ["only2", "only2699x", "n15", "ging", "zz", "absent"];
        let mut rebuilt = vec![];
        for word in words {
            rebuilt.push(c.d0(&q(word))?);
        }
        c.flush_ranked("unicode2")?;
        drop(c);
        let mut c = open_paged(&v)?;
        for (word, want) in words.iter().zip(rebuilt) {
            assert_eq!(c.d0(&q(word))?, want, "{word}");
        }
        assert_eq!(c.rank_status(), "loaded");
        Ok(())
    }
    /// A loaded view answers every query exactly as a rebuilt one, page cursors included.
    #[test]
    fn saved_parity() -> R<()> {
        let (_t, v) = fixture()?;
        let mut c = open_a(&v)?;
        for i in 0..300 {
            let (session, day, extra) = (i % 7, 1 + i % 28, "tea ".repeat(i % 40));
            c.d0(&format!(
                r#"{{"op":"put","rows":[{{"id":"lab/doc/k{i}","text":"ginger {extra}n{i}","session":"s{session}","turn":{i},"date":"2026-01-{day:02}"}}]}}"#
            ))?;
        }
        let queries = [
            Q,
            r#"{"op":"rank","query":"tea n7","limit":50}"#,
            r#"{"op":"rank","query":"ginger","analyzer":"ascii1"}"#,
            r#"{"op":"rank","query":"ginger","analyzer":"unicode2"}"#,
            r#"{"op":"rank","query":"tea n1","analyzer":"unicode2"}"#,
        ];
        for q in queries {
            let analyzer = ["ascii1", "unicode2"]
                .into_iter()
                .find(|a| q.contains(a))
                .unwrap_or("unicode1");
            let rebuilt = c.d0(q)?;
            c.flush_ranked(analyzer)?;
            drop(c);
            c = open_a(&v)?;
            assert_eq!(c.d0(q)?, rebuilt);
            assert_eq!(c.rank_status(), "loaded", "{q}");
            c.scrub_ranked()?;
        }
        // Hidden sources are never served from a saved view.
        c.d0(r#"{"op":"rank","query":"ginger","hide_sources":["x"]}"#)?;
        assert_eq!(c.rank_status(), "rebuilt");
        Ok(())
    }
    #[test]
    fn saved_damage_and_staleness() -> R<()> {
        let (_t, v) = fixture()?;
        let mut c = open_a(&v)?;
        c.d0(PUT)?;
        let first = c.d0(Q)?;
        c.flush_ranked("unicode1")?;
        assert_eq!(c.rank_status(), "saved");
        let p = path(&c, Analyzer::Unicode1, 0);
        drop(c);
        let mut data = fs::read(&p)?;
        // A damaged trailer is not recognised as a saved view at all, so only the first reports damage.
        for (i, status) in [(PAGE as usize, "damaged"), (data.len() - 1, "rebuilt")] {
            data[i] ^= 1;
            fs::write(&p, &data)?;
            let mut c = open_a(&v)?;
            assert_eq!(c.d0(Q)?, first);
            assert_eq!(c.rank_status(), status);
            data[i] ^= 1;
        }
        fs::write(&p, &data)?;
        let mut c = open_a(&v)?;
        c.d0(PUT)?;
        c.d0(Q)?;
        assert_eq!(c.rank_status(), "rebuilt");
        c.flush_ranked("unicode1")?;
        assert!(path(&c, Analyzer::Unicode1, 1).exists());
        Ok(())
    }
    /// Body pages are checked as they are read: damaged or swapped ones are never served, the query is answered
    /// from the WAL, and a scrub reports them.
    #[test]
    fn saved_lazy_integrity() -> R<()> {
        let (_t, v) = fixture()?;
        let mut c = open_a(&v)?;
        let long = "tea ".repeat(2400);
        c.d0(&format!(
            r#"{{"op":"put","rows":[{{"id":"lab/doc/k","text":"ginger {long}"}}]}}"#
        ))?;
        let whole = c.d0(Q)?;
        let bare = r#"{"op":"rank","query":"ginger","max_total_snippet_bytes":0}"#;
        c.flush_ranked("unicode1")?;
        let p = path(&c, Analyzer::Unicode1, 0);
        drop(c);
        let good = fs::read(&p)?;
        let mut flipped = good.clone();
        flipped[PAGE as usize + 8] ^= 1;
        let mut swapped = good.clone();
        for i in 0..PAGE as usize {
            swapped.swap(i, i + PAGE as usize);
        }
        for damaged in [&flipped, &swapped] {
            fs::write(&p, damaged)?;
            let mut c = open_a(&v)?;
            assert_eq!(c.d0(Q)?, whole);
            assert_eq!(c.rank_status(), "damaged");
        }
        // A query that reads no damaged page is served from the file; the scrub finds the damage, and the view
        // it leaves can be saved.
        fs::write(&p, &flipped)?;
        let mut c = open_a(&v)?;
        c.d0(bare)?;
        assert_eq!(c.rank_status(), "loaded");
        assert!(c.scrub_ranked().is_err());
        assert_eq!(c.rank_status(), "damaged");
        assert_eq!(c.d0(Q)?, whole);
        c.flush_ranked("unicode1")?;
        drop(c);
        let mut c = open_a(&v)?;
        assert_eq!(c.d0(Q)?, whole);
        assert_eq!(c.rank_status(), "loaded");
        c.scrub_ranked()?;
        Ok(())
    }
    /// A ranked-only handle and a full one see each other's writes and give the same ranked answers.
    #[test]
    fn ranked_only_shares_the_wal() -> R<()> {
        for persistent in [false, true] {
            let (_t, v) = fixture()?;
            let full = || v.compartment_with_persistence("a", &[1; 32], Some(persistent));
            assert!(v.ranked_only("a", &[1; 32], false).is_err());
            let mut c = v.ranked_only("a", &[1; 32], true)?;
            c.d0(PUT)?;
            for (q, limit) in [("ginger", 1), ("", 1), ("ginger", 0)] {
                assert_eq!(
                    c.search(q, limit).unwrap_err().kind(),
                    io::ErrorKind::Unsupported,
                    "{q:?} {limit}"
                );
            }
            let answer = c.d0(Q)?;
            c.flush_ranked("unicode1")?;
            c.flush()?;
            drop(c);
            let mut c = full()?;
            assert_eq!(c.search("ginger", 1)?, ["lab/doc/k"]);
            assert_eq!(c.d0(Q)?, answer);
            assert_eq!(c.rank_status(), "loaded");
            c.put_many(b"lab/doc/n\t1\tnutmeg\n")?;
            c.flush()?;
            drop(c);
            let mut c = v.ranked_only("a", &[1; 32], false)?;
            assert!(c.d0(r#"{"op":"rank","query":"nutmeg"}"#)?.contains("lab/doc/n"));
            assert_eq!(c.rank_status(), "rebuilt");
            c.put_many(b"lab/doc/m\t1\tmace\n")?;
            drop(c);
            assert_eq!(full()?.search("mace", 1)?, ["lab/doc/m"]);
        }
        Ok(())
    }
    #[test]
    fn saved_sigkill() -> R<()> {
        use std::os::unix::process::ExitStatusExt;
        if let Some(d) = std::env::var_os("DOST30_CHILD") {
            let v = Vault::open(Path::new(&d))?;
            let mut c = if std::env::var_os("PAGED30").is_some() {
                open_paged(&v)?
            } else {
                open_a(&v)?
            };
            durable30::INJECT.set(Box::leak(std::env::var("AT30").unwrap().into_boxed_str()));
            c.d0(PUT)?;
            c.flush_ranked("unicode1")?;
            panic!("missed kill")
        }
        for (paged, at) in [false, true].into_iter().flat_map(|p| {
            [
                "rank_before_data_sync",
                "rank_data_synced",
                "rank_before_header",
                "rank_after_header",
                "rank_published",
            ]
            .map(|at| (p, at))
        }) {
            let open = if paged { open_paged } else { open_a };
            let (t, v) = fixture()?;
            let mut c = open(&v)?;
            c.flush_ranked("unicode1")?;
            drop(c);
            let mut child = std::process::Command::new(std::env::current_exe()?);
            child
                .args(["--exact", std::thread::current().name().unwrap()])
                .env("DOST30_CHILD", &t.0)
                .env("AT30", at);
            if paged {
                child.env("PAGED30", "1");
            }
            let s = child.status()?;
            assert_eq!(s.signal(), Some(9), "{at}");
            let mut c = open(&v)?;
            assert!(c.d0(Q)?.contains("ginger"));
            assert_eq!(c.state.seq, 1);
            assert_eq!(
                c.rank_status(),
                if at == "rank_published" { "loaded" } else { "rebuilt" }
            );
        }
        Ok(())
    }
}
