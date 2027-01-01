//! D0 lab. One mutable owner pins the cut for the duration of each request.
//! The authenticated WAL remains the only recovery source for this disposable view.
use super::*;
use dostoevsky_format::gojson::{self, Value as J};
use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap};
pub(super) const MAGIC: &[u8] = b"\nD029\n";
fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}
fn require(ok: bool, msg: &'static str) -> R<()> {
    if ok {
        Ok(())
    } else {
        Err(invalid(msg))
    }
}
fn field<'a>(v: &'a J, k: &str) -> Option<&'a J> {
    if let J::Object(a) = v {
        a.iter().find(|(s, _)| s == k).map(|x| &x.1)
    } else {
        None
    }
}
fn string(x: &J) -> R<&str> {
    if let J::String(s) = x {
        Ok(s)
    } else {
        Err(invalid("D0_STRING"))
    }
}
/// An option under its name or its camelCase name, where a null is an absent one.
fn option<'a>(v: &'a J, name: &str, camel: &str) -> Option<&'a J> {
    field(v, name)
        .or_else(|| field(v, camel))
        .filter(|x| !matches!(x, J::Null))
}
/// Whether the text is a day of the Gregorian calendar written YYYY-MM-DD.
fn is_day(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    if !b
        .iter()
        .enumerate()
        .all(|(i, c)| i == 4 || i == 7 || c.is_ascii_digit())
    {
        return false;
    }
    let number = |a: usize, z: usize| b[a..z].iter().fold(0u32, |n, c| n * 10 + u32::from(c - b'0'));
    let (y, m, d) = (number(0, 4), number(5, 7), number(8, 10));
    let leap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    let days = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => 0,
    };
    d >= 1 && d <= days
}
fn day<'a>(v: &'a J, name: &str, camel: &str) -> R<Option<&'a str>> {
    let Some(x) = option(v, name, camel) else {
        return Ok(None);
    };
    let s = string(x)?;
    require(is_day(s), "D0_DATE")?;
    Ok(Some(s))
}
fn get<'a>(v: &'a J, k: &str, def: &'a str) -> R<&'a str> {
    field(v, k).map(string).unwrap_or(Ok(def))
}
fn num(v: &J, k: &str, d: u64) -> R<u64> {
    match field(v, k) {
        None => Ok(d),
        Some(J::Number(s)) => s.parse().map_err(|_| bad()),
        _ => Err(invalid("D0_INTEGER")),
    }
}
fn list<'a>(v: &'a J, k: &str) -> R<Vec<&'a str>> {
    match field(v, k) {
        None => Ok(vec![]),
        Some(J::Array(a)) => a.iter().map(string).collect(),
        _ => Err(invalid("D0_LIST")),
    }
}
fn obj<const N: usize>(a: [(&str, J); N]) -> J {
    J::Object(a.into_iter().map(|(k, v)| (k.into(), v)).collect())
}
fn n(x: usize) -> J {
    J::Number(x.to_string())
}
fn parse(bytes: &[u8]) -> R<J> {
    require(bytes.len() <= MAX, "D0_BYTES")?;
    // No arbitrary nested JSON in the public API.
    let (mut quoted, mut esc, mut depth) = (false, false, 0i32);
    for &c in bytes {
        if esc {
            esc = false;
            continue;
        }
        if quoted && c == 92 {
            esc = true;
            continue;
        }
        if c == 34 {
            quoted = !quoted
        } else if !quoted {
            match c {
                b'[' | b'{' => depth += 1,
                b']' | b'}' => depth -= 1,
                _ => {}
            }
            require((0..=6).contains(&depth), "D0_DEPTH")?
        }
    }
    let v = gojson::parse(bytes).map_err(|_| bad())?;
    fn check(v: &J) -> R<()> {
        match v {
            J::Object(o) => {
                let mut keys = BTreeSet::new();
                for (k, v) in o {
                    require(keys.insert(k), "D0_DUPLICATE")?;
                    check(v)?
                }
            }
            J::Array(a) => {
                for v in a {
                    check(v)?
                }
            }
            _ => {}
        }
        Ok(())
    }
    check(&v)?;
    Ok(v)
}
struct Row {
    id: String,
    order: u64,
    source: String,
    session: String,
    turn: u64,
    date: String,
    text: String,
    fact: bool,
    retract: Option<String>,
}
fn rows(b: &[u8]) -> R<Vec<Row>> {
    if let Some(raw) = b.strip_prefix(MAGIC) {
        let J::Array(ref a) = parse(raw)? else {
            return Err(bad());
        };
        require((1..=1024).contains(&a.len()), "D0_BATCH")?;
        return a
            .iter()
            .map(|v| {
                require(
                    field(v, "scope").is_none() && field(v, "compartment").is_none(),
                    "D0_SCOPE",
                )?;
                let id = get(v, "id", "")?;
                let order = num(v, "order", 1)?;
                let text = get(v, "text", "")?;
                let fact = match field(v, "fact") {
                    None | Some(J::Bool(false)) => false,
                    Some(J::Bool(true)) => true,
                    _ => return Err(bad()),
                };
                let retract = field(v, "retract").map(string).transpose()?.map(str::to_owned);
                let source = get(v, "source", "user")?;
                let session = get(v, "session", id)?;
                let date = get(v, "date", "")?;
                let turn = num(v, "turn", 0)?;
                require(
                    [id, source, session]
                        .iter()
                        .all(|s| !s.is_empty() && s.len() <= 1024 && !s.contains(char::is_control))
                        && date.len() <= 128
                        && order > 0
                        && order <= 9007199254740991
                        && turn <= 9007199254740991,
                    "D0_METADATA",
                )?;
                require(
                    if let Some(s) = &retract {
                        fact && !s.is_empty() && text.is_empty()
                    } else {
                        !text.is_empty()
                    },
                    "D0_BODY",
                )?;
                Ok(Row {
                    id: id.into(),
                    order,
                    source: source.into(),
                    session: session.into(),
                    turn,
                    date: date.into(),
                    text: text.into(),
                    fact,
                    retract,
                })
            })
            .collect();
    }
    std::str::from_utf8(b)
        .map_err(err)?
        .split_terminator('\n')
        .map(|line| {
            let mut f = line.splitn(3, '\t');
            let id = f.next().ok_or_else(bad)?;
            Ok(Row {
                id: id.into(),
                order: f.next().ok_or_else(bad)?.parse().map_err(err)?,
                source: "user".into(),
                session: id.into(),
                turn: 0,
                date: String::new(),
                text: f.next().ok_or_else(bad)?.into(),
                fact: false,
                retract: None,
            })
        })
        .collect()
}
pub(super) fn legacy(b: &[u8]) -> R<Vec<PreparedPut>> {
    rows(b)?
        .into_iter()
        .filter(|r| !r.fact)
        .map(|r| PreparedPut::from_content(&r.id, r.text.as_bytes(), r.order, "doc").map_err(err))
        .collect()
}
const PAY: usize = 4080;
struct Pages {
    /// The saved file these pages belong to. None for the private scratch copy.
    binding: Option<[u8; 10]>,
    file: File,
    key: LessSafeKey,
    next: u64,
    buf: Vec<u8>,
    /// Set when a page could not be read or did not authenticate.
    damaged: std::cell::Cell<bool>,
}
impl Pages {
    /// A saved page is sealed to its generation, analyzer, slot and place.
    fn aad(&self, index: u64) -> Vec<u8> {
        match self.binding {
            None => b"D029".to_vec(),
            Some(id) => [b"D007".as_slice(), &id, &index.to_be_bytes()].concat(),
        }
    }
    fn load(&self, i: u64) -> R<Vec<u8>> {
        require(i < self.next, "D0_PAGE")?;
        let page = read(&self.file, i * PAGE, PAGE as usize).and_then(|b| open(&self.key, i, &self.aad(i), b));
        if page.is_err() {
            self.damaged.set(true);
        }
        page
    }
    fn new(c: &Compartment) -> R<Self> {
        let p = c.scratch()?.join("d0-private");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&p)?;
        fs::remove_file(p)?;
        Ok(Self {
            binding: None,
            file,
            key: cipher(&c.key, &random()?, b"d0/29/body")?,
            next: 0,
            buf: vec![],
            damaged: Default::default(),
        })
    }
    fn flush(&mut self) -> R<()> {
        if !self.buf.is_empty() {
            self.buf.resize(PAY, 0);
            let aad = self.aad(self.next);
            let block = seal(&self.key, self.next, &aad, std::mem::take(&mut self.buf))?;
            self.file.write_all_at(&block, self.next * PAGE)?;
            self.next += 1;
        }
        Ok(())
    }
    fn put(&mut self, mut bytes: &[u8]) -> R<usize> {
        let pos = self.next as usize * PAY + self.buf.len();
        while !bytes.is_empty() {
            let m = bytes.len().min(PAY - self.buf.len());
            self.buf.extend(&bytes[..m]);
            bytes = &bytes[m..];
            if self.buf.len() == PAY {
                self.flush()?
            }
        }
        Ok(pos)
    }
    /// `range` for a pass in position order over flushed pages: the last page stays decrypted.
    fn cached(&self, last: &mut Option<(u64, Vec<u8>)>, mut pos: usize, len: usize) -> R<String> {
        let mut b = Vec::with_capacity(len);
        while b.len() < len {
            let i = (pos / PAY) as u64;
            if last.as_ref().map(|x| x.0) != Some(i) {
                *last = Some((i, self.load(i)?));
            }
            let start = pos % PAY;
            let m = (len - b.len()).min(PAY - start);
            b.extend_from_slice(&last.as_ref().ok_or_else(bad)?.1[start..start + m]);
            pos += m;
        }
        String::from_utf8(b).map_err(err)
    }
    fn range(&self, pos: usize, len: usize) -> R<String> {
        String::from_utf8(self.raw(pos, len)?).map_err(err)
    }
    fn raw(&self, mut pos: usize, len: usize) -> R<Vec<u8>> {
        let mut b = Vec::with_capacity(len);
        while b.len() < len {
            let i = (pos / PAY) as u64;
            let start = pos % PAY;
            let plain = self.load(i)?;
            let m = (len - b.len()).min(PAY - start);
            b.extend(&plain[start..start + m]);
            pos += m
        }
        Ok(b)
    }
}
struct Doc {
    r: Row,
    version: String,
    pos: usize,
    len: usize,
    dl: u32,
}
struct Block {
    first: u32,
    last: u32,
    tf: u32,
    min: u32,
}
#[derive(Default)]
struct List {
    p: Vec<(u32, u32)>,
    blocks: Vec<Block>,
}
pub(super) struct View {
    docs: Vec<Doc>,
    /// Every term, or in a paged view the terms queries have asked for so far.
    post: BTreeMap<String, List>,
    /// For the length of one request, the dictionary terms each `word*` stands for.
    expanded: BTreeMap<String, Vec<String>>,
    lazy: Option<paged::Lazy>,
    sessions: BTreeMap<String, Vec<usize>>,
    by_version: BTreeMap<String, usize>,
    pages: Pages,
    analyzer: Analyzer,
    hidden: Vec<String>,
    cut: u64,
    avg: f64,
    /// Seals page cursors. Derived from the compartment's key, so another compartment refuses them.
    cursor: Key,
}
const STOP:&str=" a an and are as at be been before being but by can could did do does doing for from had has have having he her here hers herself him himself his how i if in into is it its itself just like make me more most my myself need no nor not now of off on once only or other our ours ourselves out over own please same she should so some such than that the their theirs them themselves then there these they this those through to too under until up very want was we were what when where which while who whom why will with would you your yours yourself yourselves about after again also because ";
/// How text becomes terms. The number is part of a saved view's name and seal.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Analyzer {
    Ascii1 = 0,
    Unicode1 = 1,
    Unicode2 = 2,
}
impl Analyzer {
    fn named(name: &str) -> R<Self> {
        match name {
            "ascii1" => Ok(Self::Ascii1),
            "unicode1" => Ok(Self::Unicode1),
            "unicode2" => Ok(Self::Unicode2),
            _ => Err(invalid("D0_ANALYZER")),
        }
    }
    fn name(self) -> &'static str {
        match self {
            Self::Ascii1 => "ascii1",
            Self::Unicode1 => "unicode1",
            Self::Unicode2 => "unicode2",
        }
    }
}
fn tokens(text: &str, analyzer: Analyzer, mut f: impl FnMut(String, usize, usize)) {
    borrowed(text, analyzer, |t, l, r| f(t.to_owned(), l, r))
}
fn borrowed(text: &str, analyzer: Analyzer, mut f: impl FnMut(&str, usize, usize)) {
    if analyzer == Analyzer::Unicode2 {
        return unicode2::terms(text, f);
    }
    let unicode = analyzer == Analyzer::Unicode1;
    let mut scratch = String::new();
    let mut a = None;
    for (i, c) in text.char_indices().chain(std::iter::once((text.len(), ' '))) {
        if if unicode {
            c.is_alphanumeric() || c == '_'
        } else {
            c.is_ascii_alphanumeric()
        } {
            a.get_or_insert(i);
        } else if let Some(start) = a.take() {
            let raw = &text[start..i];
            if raw.is_ascii() {
                scratch.clear();
                scratch.push_str(raw);
                scratch.make_ascii_lowercase();
            } else {
                scratch = raw.to_lowercase();
            }
            let s = scratch.as_str();
            if unicode || s.len() >= 2 && !STOP.contains(&format!(" {s} ")) {
                f(s, start, i)
            }
        }
    }
}
/// The most dictionary terms an unfinished word stands for. A term never holds `*`, so `word*` names their union.
const EXPAND: usize = 64;
/// The first bytes every ranked hit is assured, and the most a hit below the third may take.
const FLOOR: usize = 240;
const TAIL: usize = 640;
/// Splits a ranked reply's snippet budget. Every hit first gets up to `FLOOR` bytes, or an equal part of a budget
/// too small for that; the rest goes in rank order, up to `each` for the first three and `TAIL` for the others.
fn shares(lengths: &[usize], each: usize, total: usize) -> Vec<usize> {
    let floor = FLOOR.min(total / lengths.len().max(1));
    let want: Vec<usize> = lengths
        .iter()
        .enumerate()
        .map(|(rank, &n)| n.min(each).min(if rank < 3 { each } else { TAIL }))
        .collect();
    let mut got: Vec<usize> = want.iter().map(|&w| w.min(floor)).collect();
    let mut spare = total - got.iter().sum::<usize>();
    for (g, w) in got.iter_mut().zip(want) {
        let more = spare.min(w - *g);
        *g += more;
        spare -= more;
    }
    got
}
impl View {
    #[allow(clippy::manual_is_multiple_of, clippy::unnecessary_sort_by)] // v42.30 code, kept as delivered
    fn build(c: &Compartment, analyzer: Analyzer, hidden: Vec<String>) -> R<Self> {
        let mut pages = Pages::new(c)?;
        let mut state = BTreeMap::<(bool, String), (u64, Vec<Doc>)>::new();
        let mut seq = 0;
        let version_key = aws_lc_rs::hmac::Key::new(
            aws_lc_rs::hmac::HMAC_SHA256,
            &derive(&c.key, b"dost-v42.29-rows", b"version")?,
        );
        let check = replay_scan(
            false,
            |scope, b| {
                if scope != 0 {
                    return Err(bad());
                }
                seq += 1;
                let tag = aws_lc_rs::hmac::sign(&version_key, b);
                let batch_id = u(tag.as_ref());
                for (i, mut r) in rows(b)?.into_iter().enumerate() {
                    let (h, group) = state.entry((r.fact, r.id.clone())).or_default();
                    if let Some(t) = r.retract {
                        group.retain(|d| d.version != t);
                        continue;
                    }
                    if r.order < *h {
                        continue;
                    }
                    if r.order > *h {
                        group.clear();
                        *h = r.order
                    }
                    let len = r.text.len();
                    let pos = pages.put(r.text.as_bytes())?;
                    r.text = String::new();
                    group.push(Doc {
                        r,
                        version: format!("{seq:016x}-{i:04x}-{batch_id:016x}"),
                        pos,
                        len,
                        dl: 0,
                    });
                }
                Ok(())
            },
            &c.file,
            &c.key,
            State::empty(),
            false,
        )?;
        if check.incomplete != 0 || check.state != c.state {
            return Err(bad());
        }
        pages.flush()?;
        let mut docs: Vec<_> = state
            .into_values()
            .flat_map(|(_, ds)| ds)
            .filter(|d| !hidden.contains(&d.r.source))
            .collect();
        docs.sort_by(|a, b| a.pos.cmp(&b.pos));
        let mut post = std::collections::HashMap::<String, List>::with_capacity(docs.len().min(65536));
        let mut sessions = BTreeMap::<String, Vec<usize>>::new();
        let mut by_version = BTreeMap::new();
        let mut total = 0usize;
        for (i, d) in docs.iter_mut().enumerate() {
            require(i < u32::MAX as usize, "D0_DOC_LIMIT")?;
            by_version.insert(d.version.clone(), i);
            if !d.r.fact {
                sessions.entry(d.r.session.clone()).or_default().push(i)
            }
            let mut counts = std::collections::HashMap::<String, u32>::with_capacity((d.len / 10).min(1024));
            borrowed(&pages.range(d.pos, d.len)?, analyzer, |t, _, _| {
                if let Some(n) = counts.get_mut(t) {
                    *n += 1;
                } else {
                    counts.insert(t.to_owned(), 1);
                }
                d.dl += 1
            });
            total += d.dl as usize;
            for (t, tf) in counts {
                post.entry(t).or_default().push(i as u32, tf, d.dl)
            }
        }
        for ids in sessions.values_mut() {
            ids.sort_by_key(|&i| (docs[i].r.turn, &docs[i].r.id, i))
        }
        let avg = total as f64 / docs.len().max(1) as f64;
        Ok(Self {
            docs,
            sessions,
            by_version,
            post: post.into_iter().collect(),
            expanded: BTreeMap::new(),
            lazy: None,
            pages,
            analyzer,
            hidden,
            cut: seq,
            avg,
            cursor: derive(&c.key, b"d01-cursor-salt!", b"d0.1/cursor")?,
        })
    }
}

impl List {
    fn push(&mut self, j: u32, tf: u32, dl: u32) {
        if self.p.len().is_multiple_of(128) {
            self.blocks.push(Block {
                first: j,
                last: j,
                tf,
                min: dl,
            })
        }
        let b = self.blocks.last_mut().expect("a block was just made");
        b.last = j;
        b.tf = b.tf.max(tf);
        b.min = b.min.min(dl);
        self.p.push((j, tf))
    }
}

type Weights = BTreeMap<String, f64>;
#[derive(Debug, Default)]
struct Work {
    visited: usize,
    skipped: usize,
    limit: usize,
}
fn score(w: f64, tf: u32, dl: u32, avg: f64) -> f64 {
    let f = tf as f64;
    w * (f * 2.2) / (f + 1.2 * (0.25 + 0.75 * dl as f64 / avg))
}
struct Cursor<'a> {
    list: &'a List,
    w: f64,
    i: usize,
    head: u32,
}
impl Cursor<'_> {
    fn doc(&self) -> u32 {
        self.head
    }
    fn at(&mut self, i: usize) {
        self.i = i;
        self.head = self.list.p.get(i).map_or(u32::MAX, |p| p.0);
    }
    fn jump(&mut self, target: u32) {
        // The target is usually near: double the step until it is passed, then search that last stretch.
        let rest = &self.list.p[self.i..];
        let mut end = 1;
        while end < rest.len() && rest[end - 1].0 < target {
            end *= 2;
        }
        let start = end / 2;
        self.at(self.i + start + rest[start..end.min(rest.len())].partition_point(|x| x.0 < target))
    }
}
impl View {
    fn ranking(
        &self,
        weights: &Weights,
        k: usize,
        demote: &[&str],
        exhaustive: bool,
        allow: Option<&[bool]>,
        work: &mut Work,
    ) -> R<Vec<(usize, f64)>> {
        let allowed = |i: usize| allow.is_none_or(|a| a[i]);
        if exhaustive {
            let mut scores = vec![0.; self.docs.len()];
            for (t, &w) in weights {
                for &(id, tf) in &self.post[t].p {
                    work.visited += 1;
                    require(work.visited <= work.limit, "D0_WORK")?;
                    let i = id as usize;
                    if allowed(i) {
                        scores[i] += score(w, tf, self.docs[i].dl, self.avg);
                    }
                }
            }
            let mut all: Vec<_> = scores.into_iter().enumerate().filter(|(_, s)| *s > 0.).collect();
            for (i, s) in &mut all {
                if demote.contains(&self.docs[*i].r.source.as_str()) {
                    *s *= 0.25
                }
            }
            all.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            all.truncate(k);
            return Ok(all);
        }
        let mut cursors = weights
            .iter()
            .filter_map(|(t, &w)| {
                self.post.get(t).map(|list| Cursor {
                    list,
                    w,
                    i: 0,
                    head: list.p.first().map_or(u32::MAX, |p| p.0),
                })
            })
            .collect::<Vec<_>>();
        let mut heap = BinaryHeap::<Reverse<(u64, Reverse<usize>)>>::new();
        let mut heads = Vec::with_capacity(cursors.len());
        // Fixed term order keeps sums identical. Up to the earliest block end,
        // the sum of all overlapping block maxima bounds every document score.
        loop {
            let doc = cursors.iter().map(Cursor::doc).min().unwrap_or(u32::MAX);
            if doc == u32::MAX {
                break;
            }
            if heap.len() == k {
                let threshold = f64::from_bits(heap.peek().unwrap().0 .0);
                let end = cursors
                    .iter()
                    .filter(|c| c.doc() != u32::MAX)
                    .map(|c| c.list.blocks[c.i / 128].last)
                    .min()
                    .unwrap();
                // Within [doc,end], a list cannot contribute before its head.
                // Find the first pivot at which the prefix of block bounds can
                // meet the threshold. Keep scoring in the oracle's term order.
                let mut bound = 0.;
                heads.clear();
                for c in &cursors {
                    let h = c.doc();
                    if h <= end {
                        let b = &c.list.blocks[c.i / 128];
                        debug_assert!(b.first <= h);
                        let ub = score(c.w, b.tf, b.min, self.avg);
                        if h == doc {
                            bound += ub;
                            if bound * (1. + 1e-10) >= threshold {
                                break;
                            }
                        } else {
                            heads.push((h, ub));
                        }
                    }
                }
                if bound * (1. + 1e-10) < threshold {
                    heads.sort_unstable_by_key(|x| x.0);
                    let mut pivot = end + 1;
                    for &(h, ub) in &heads {
                        bound += ub;
                        if bound * (1. + 1e-10) >= threshold {
                            pivot = h;
                            break;
                        }
                    }
                    for c in &mut cursors {
                        if c.doc() < pivot {
                            c.jump(pivot)
                        }
                    }
                    work.skipped += 1;
                    continue;
                }
            }
            let i = doc as usize;
            let d = &self.docs[i];
            let mut sum = 0.;
            for c in &mut cursors {
                if c.doc() == doc {
                    sum += score(c.w, c.list.p[c.i].1, d.dl, self.avg);
                    c.at(c.i + 1);
                    work.visited += 1;
                    if work.visited > work.limit {
                        return Err(invalid("D0_WORK"));
                    }
                }
            }
            if !allowed(i) {
                continue;
            }
            if demote.contains(&d.r.source.as_str()) {
                sum *= 0.25
            }
            let key = Reverse((sum.to_bits(), Reverse(i)));
            if heap.len() < k {
                heap.push(key)
            } else if key < *heap.peek().unwrap() {
                heap.pop();
                heap.push(key)
            }
        }
        Ok(heap
            .into_sorted_vec()
            .into_iter()
            .map(|Reverse((s, Reverse(i)))| (i, f64::from_bits(s)))
            .collect())
    }
    fn hydrate(&self, i: usize, start: Option<usize>, limit: usize, w: &Weights, score: f64) -> R<J> {
        let d = &self.docs[i];
        let mut a = start.unwrap_or(0);
        require(a <= d.len, "D0_OFFSET")?;
        let mut text = String::new();
        if start.is_some() {
            // Bound hydration to the requested pages. A valid UTF-8 suffix
            // can only be cut at its first or last code point.
            let size = limit.min(d.len - a);
            let bytes = self.pages.raw(d.pos + a, size.max(1).min(d.len - a))?;
            require(bytes.first().is_none_or(|v| v & 0xc0 != 0x80), "D0_UTF8")?;
            let end = std::str::from_utf8(&bytes[..size]).map_or_else(|e| e.valid_up_to(), str::len);
            require(size == 0 || end > 0, "D0_UTF8_BUDGET")?;
            text = std::str::from_utf8(&bytes[..end]).map_err(err)?.into();
        } else if limit > 0 {
            let body = self.pages.range(d.pos, d.len)?;
            require(body.is_char_boundary(a), "D0_UTF8")?;
            if start.is_none() && d.len > limit {
                let mut hits = vec![];
                // Most words of a body are no query term: ask the map only about a word that shares its first
                // byte and its length with one.
                let mut shapes = [0u64; 256];
                // An unfinished word stands only for the terms that were ranked, not for every word it starts.
                let open: Vec<(&Vec<String>, &String, &f64)> = w
                    .iter()
                    .filter_map(|(term, weight)| self.expanded.get(term).map(|found| (found, term, weight)))
                    .collect();
                for term in w.keys().filter(|term| !term.ends_with('*')) {
                    shapes[term.as_bytes()[0] as usize] |= 1 << term.len().min(63);
                }
                borrowed(&body, self.analyzer, |t, l, r| {
                    let exact = (shapes[t.as_bytes()[0] as usize] & (1 << t.len().min(63)) != 0)
                        .then(|| w.get_key_value(t))
                        .flatten();
                    let started = || {
                        let found = open
                            .iter()
                            .find(|x| x.0.binary_search_by(|term| term.as_str().cmp(t)).is_ok());
                        found.map(|x| (x.1, x.2))
                    };
                    if let Some((term, &weight)) = exact.or_else(started) {
                        if r - l <= limit {
                            hits.push((l, r, term, weight))
                        }
                    }
                });
                let (mut left, mut sum, mut best) = (0, 0., 0.);
                let mut freq = BTreeMap::new();
                for &(_l, r, ref t, value) in &hits {
                    let count = freq.entry(t).or_insert(0usize);
                    if *count == 0 {
                        sum += value
                    }
                    *count += 1;
                    while r - hits[left].0 > limit {
                        let x = &hits[left];
                        let count = freq.get_mut(&x.2).unwrap();
                        *count -= 1;
                        if *count == 0 {
                            sum -= x.3
                        }
                        left += 1
                    }
                    if sum > best {
                        best = sum;
                        let lo = hits[left].0;
                        a = lo.saturating_sub((limit - (r - lo)) / 2).min(d.len - limit);
                        while !body.is_char_boundary(a) {
                            a += 1
                        }
                    }
                }
            }
            let mut end = (a + limit).min(d.len);
            while !body.is_char_boundary(end) {
                end -= 1
            }

            text = body[a..end].into();
        }
        let e = a + text.len();
        Ok(obj([
            ("id", J::text(&d.r.id)),
            ("version", J::text(&d.version)),
            ("source", J::text(&d.r.source)),
            ("session", J::text(&d.r.session)),
            ("turn", J::Number(d.r.turn.to_string())),
            ("order", J::Number(d.r.order.to_string())),
            ("date", J::text(&d.r.date)),
            ("score", J::Number(score.to_string())),
            ("byte_start", n(a)),
            ("byte_end", n(e)),
            ("total_byte_len", n(d.len)),
            ("has_more", J::Bool(a > 0 || e < d.len)),
            ("text", J::text(text)),
        ]))
    }
    /// The cursor of the page that starts after `at` hits of the call described by `bound`.
    /// The part of a cursor that names its compartment, so that another compartment's cursor is told apart.
    fn scope(&self) -> R<String> {
        let tag = derive(&self.cursor, b"d01-cursor-scope", b"scope")?;
        Ok(tag[..8].iter().map(|b| format!("{b:02x}")).collect())
    }
    fn token(&self, bound: &[u8], at: usize) -> R<String> {
        let tag = derive(
            &self.cursor,
            b"d01-cursor-token",
            &[bound, &(at as u64).to_be_bytes()].concat(),
        )?;
        let hex: String = tag[..16].iter().map(|b| format!("{b:02x}")).collect();
        Ok(format!("{at}.{}.{}.{hex}", self.cut, self.scope()?))
    }
    /// In a paged view, reads the postings of these terms that are not held yet.
    fn need<'a>(&mut self, terms: impl Iterator<Item = &'a String>) -> R<()> {
        let Some(lazy) = self.lazy.as_ref() else {
            return Ok(());
        };
        for t in terms {
            if self.post.contains_key(t) {
                continue;
            }
            let found = lazy.lookup(t, self.docs.len()).and_then(|pairs| {
                let Some(pairs) = pairs else { return Ok(None) };
                let mut list = List::default();
                for pair in pairs {
                    let j = (pair >> 32) as u32;
                    let dl = self.docs.get(j as usize).ok_or_else(bad)?.dl;
                    list.push(j, pair as u32, dl);
                }
                Ok(Some(list))
            });
            match found {
                Ok(Some(list)) => {
                    self.post.insert(t.clone(), list);
                }
                Ok(None) => {}
                Err(e) => {
                    self.pages.damaged.set(true);
                    return Err(e);
                }
            }
        }
        Ok(())
    }
    fn query(&mut self, q: &J, op: &str) -> R<J> {
        let out = self.answer(q, op);
        // The union made for an unfinished word belongs to this request, and must never reach a saved view.
        // Only what this request added is removed: the dictionary is not walked.
        for union in std::mem::take(&mut self.expanded).into_keys() {
            self.post.remove(&union);
        }
        out
    }
    /// Puts under `word*` the union of the postings of the terms starting with `word`. Returns whether there
    /// were more than `EXPAND` of them.
    fn expand(&mut self, word: &str) -> R<bool> {
        let mut found: Vec<String> = match &self.lazy {
            Some(lazy) => lazy
                .prefixed(word, EXPAND + 1)
                .inspect_err(|_| self.pages.damaged.set(true))?,
            None => self
                .post
                .range(word.to_owned()..)
                .map(|(term, _)| term)
                .take_while(|term| term.starts_with(word))
                .filter(|term| !term.ends_with('*'))
                .take(EXPAND + 1)
                .cloned()
                .collect(),
        };
        let more = found.len() > EXPAND;
        found.truncate(EXPAND);
        self.need(found.iter())?;
        let mut union = BTreeMap::<u32, u32>::new();
        for term in &found {
            for &(id, tf) in self.post.get(term).iter().flat_map(|l| &l.p) {
                let sum = union.entry(id).or_default();
                *sum = sum.saturating_add(tf);
            }
        }
        if !union.is_empty() {
            let mut list = List::default();
            for (id, tf) in union {
                list.push(id, tf, self.docs[id as usize].dl);
            }
            self.post.insert(format!("{word}*"), list);
        }
        self.expanded.insert(format!("{word}*"), found);
        Ok(more)
    }
    fn answer(&mut self, q: &J, op: &str) -> R<J> {
        let k = num(q, "limit", 10)?;
        let ranked = matches!(op, "rank" | "many");
        let bytes = |name: &str, camel: &str, default: u64| match option(q, name, camel) {
            None => Ok(default),
            Some(J::Number(s)) => s.parse().map_err(|_| bad()),
            _ => Err(invalid("D0_INTEGER")),
        };
        let each = bytes("max_snippet_bytes", "maxSnippetBytes", if ranked { 1600 } else { 384 })?;
        let total = bytes(
            "max_total_snippet_bytes",
            "maxTotalSnippetBytes",
            if ranked { 6400 } else { 2048 },
        )?;
        let mode = match option(q, "mode", "mode") {
            None => "bm25_or",
            Some(x) => string(x)?,
        };
        require(matches!(mode, "bm25_or" | "and"), "D0_MODE")?;
        let from = day(q, "date_from", "dateFrom")?;
        let to = day(q, "date_to", "dateTo")?;
        // Page state of a ranked call: the hits before this page, and what a cursor is bound to.
        let mut skip = 0usize;
        let mut more = false;
        let mut bound = Vec::new();
        let mut terms = BTreeSet::<String>::new();
        let mut best = BTreeMap::<usize, usize>::new();
        let budget = num(q, "max_work", 2_000_000)?;
        require(
            (1..=100).contains(&k) && each <= MAX as u64 && total <= MAX as u64 && budget <= 10_000_000,
            "D0_LIMIT",
        )?;
        let mut work = Work {
            limit: budget as usize,
            ..Default::default()
        };
        let mut remaining = total as usize;
        let mut combined = Weights::new();
        let mut results = vec![];
        let mut variants = 0;
        let mut truncated = false;
        match op {
            "range" => {
                let id = get(q, "id", "")?;
                let v = get(q, "version", "")?;
                let i = *self
                    .by_version
                    .get(v)
                    .filter(|&&i| self.docs[i].r.id == id)
                    .ok_or_else(|| invalid("D0_STALE"))?;
                let a = num(q, "start", 0)?;
                let size = num(q, "max_bytes", 4096)?;
                require(a <= MAX as u64 && size <= MAX as u64, "D0_RANGE")?;
                return self.hydrate(i, Some(a as usize), size as usize, &combined, 0.);
            }
            "scroll" => {
                let s = get(q, "session", "")?;
                let turn = num(q, "anchor_turn", u64::MAX)?;
                let before = num(q, "before", 1)?;
                let after = num(q, "after", 1)?;
                let size = num(q, "max_bytes", 4096)?;
                require(before <= 50 && after <= 50 && size <= MAX as u64, "D0_RANGE")?;
                remaining = size as usize;
                let ids = self.sessions.get(s).ok_or_else(|| invalid("D0_STALE"))?;
                let lo = ids.partition_point(|&i| self.docs[i].r.turn < turn);
                let hi = ids.partition_point(|&i| self.docs[i].r.turn <= turn);
                let anchor = get(q, "version", "")?;
                require(hi > lo, "D0_STALE")?;
                let pos = if anchor.is_empty() {
                    require(hi - lo == 1, "D0_AMBIGUOUS")?;
                    lo
                } else {
                    lo + ids[lo..hi]
                        .iter()
                        .position(|&i| self.docs[i].version == anchor)
                        .ok_or_else(|| invalid("D0_STALE"))?
                };
                results.extend(
                    ids[pos.saturating_sub(before as usize)..ids.len().min(pos + 1 + after as usize)]
                        .iter()
                        .map(|&i| (i, 0.)),
                );
            }
            "facts" => {
                let id = get(q, "id", "")?;
                results.extend(
                    self.docs
                        .iter()
                        .enumerate()
                        .filter(|(_, d)| d.r.fact && d.r.id == id)
                        .map(|(i, _)| (i, 0.)),
                );
                require(results.len() <= k as usize, "D0_TIES_LIMIT")?
            }
            "rank" | "many" => {
                let queries = if op == "rank" {
                    vec![get(q, "query", "")?]
                } else {
                    list(q, "queries")?
                };
                let asked = num(q, "depth", 50)?;
                let demote = list(q, "demote_sources")?;
                require(demote.len() <= 64, "D0_SOURCES")?;
                let text = |x: &str| J::text(x);
                bound = gojson::encode_line(&obj([
                    ("op", text(op)),
                    ("generation", J::Number(self.cut.to_string())),
                    (
                        "analyzer",
                        match self.analyzer {
                            Analyzer::Unicode2 => text("unicode2"),
                            older => J::Bool(older == Analyzer::Unicode1),
                        },
                    ),
                    ("mode", text(mode)),
                    ("from", text(from.unwrap_or(""))),
                    ("to", text(to.unwrap_or(""))),
                    ("hidden", J::Array(self.hidden.iter().map(|x| text(x)).collect())),
                    ("demote", J::Array(demote.iter().map(|x| text(x)).collect())),
                    ("queries", J::Array(queries.iter().map(|x| text(x)).collect())),
                    (
                        "depth",
                        J::Number(if op == "many" { asked.to_string() } else { "0".into() }),
                    ),
                ]));
                if let Some(x) = option(q, "cursor", "cursor") {
                    let token = string(x)?;
                    let mut parts = token.split('.');
                    let (Some(at), Some(generation), Some(scope)) = (parts.next(), parts.next(), parts.next()) else {
                        return Err(invalid("D0_CURSOR"));
                    };
                    skip = at.parse().map_err(|_| invalid("D0_CURSOR"))?;
                    require(scope == self.scope()?, "D0_SCOPE")?;
                    require(generation == self.cut.to_string(), "D0_CURSOR_STALE")?;
                    require(skip < 256 && self.token(&bound, skip)? == token, "D0_CURSOR")?;
                }
                // A single query is ranked as deep as the page reaches.
                let depth = if op == "many" {
                    asked
                } else {
                    (skip as u64 + k).min(256)
                };
                let dated: Option<Vec<bool>> = (from.is_some() || to.is_some()).then(|| {
                    self.docs
                        .iter()
                        .map(|d| {
                            d.r.date
                                .get(..10)
                                .is_some_and(|x| is_day(x) && from.is_none_or(|f| x >= f) && to.is_none_or(|t| x < t))
                        })
                        .collect()
                });
                require(
                    depth >= k
                        && depth <= 256
                        && (1..=8).contains(&queries.len())
                        && queries.iter().map(|s| s.len()).sum::<usize>() <= 32768,
                    "D0_QUERY_BUDGET",
                )?;
                let exhaustive = matches!(field(q, "exhaustive"), Some(J::Bool(true)));
                let mut seen = BTreeSet::new();
                let mut fused = BTreeMap::<usize, f64>::new();
                let mut reserved = vec![];
                for raw in queries {
                    let mut freq = BTreeMap::new();
                    tokens(raw, self.analyzer, |t, _, _| *freq.entry(t).or_insert(0u32) += 1);
                    let unfinished = match self.analyzer {
                        Analyzer::Unicode2 => unicode2::prefix(raw),
                        _ => None,
                    };
                    if let Some(word) = &unfinished {
                        if let Some(n) = freq.get_mut(word) {
                            *n -= 1;
                            if *n == 0 {
                                freq.remove(word);
                            }
                        }
                        *freq.entry(format!("{word}*")).or_insert(0) += 1;
                    }
                    require(freq.len() <= 512, "D0_TERMS")?;
                    let phrases = match self.analyzer {
                        Analyzer::Unicode2 => unicode2::phrases(raw),
                        _ => vec![],
                    };
                    if freq.is_empty() || !seen.insert((freq.clone(), phrases.clone())) {
                        continue;
                    }
                    variants += 1;
                    terms.extend(freq.keys().cloned());
                    // Every later use of postings is for one of these terms.
                    self.need(freq.keys())?;
                    if let Some(word) = &unfinished {
                        truncated |= self.expand(word)?;
                    }
                    // Dates and a strict mode narrow the candidates before any of them is scored.
                    let mut allow = dated.clone();
                    if mode == "and" {
                        let mut held = vec![0usize; self.docs.len()];
                        for t in freq.keys() {
                            for &(id, _) in self.post.get(t).iter().flat_map(|l| &l.p) {
                                held[id as usize] += 1;
                            }
                        }
                        let all = allow.get_or_insert_with(|| vec![true; self.docs.len()]);
                        for (i, x) in all.iter_mut().enumerate() {
                            *x &= held[i] == freq.len();
                        }
                    }
                    // A long Han or kana run must stand unbroken: its pairs alone can all occur apart.
                    if !phrases.is_empty() {
                        let all = allow.get_or_insert_with(|| vec![true; self.docs.len()]);
                        for phrase in &phrases {
                            self.keep_phrase(phrase, all)?;
                        }
                    }
                    let mut weights = Weights::new();
                    for (t, c) in freq {
                        if let Some(l) = self.post.get(&t) {
                            let df = l.p.len() as f64;
                            let idf = (1. + (self.docs.len() as f64 - df + 0.5) / (df + 0.5)).ln();
                            combined.insert(t.clone(), idf);
                            weights.insert(
                                t,
                                if self.analyzer != Analyzer::Ascii1 {
                                    idf * (1. + (c as f64).ln())
                                } else {
                                    idf
                                },
                            );
                        }
                    }
                    let hits = self.ranking(
                        &weights,
                        depth as usize + 1,
                        &demote,
                        exhaustive,
                        allow.as_deref(),
                        &mut work,
                    )?;
                    truncated |= hits.len() > depth as usize;
                    let top = &hits[..hits.len().min(depth as usize)];
                    for (j, &(i, _)) in top.iter().enumerate() {
                        let at = best.entry(i).or_insert(j + 1);
                        *at = (*at).min(j + 1);
                    }
                    if op == "rank" {
                        more = hits.len() > depth as usize && depth < 256;
                        results.extend(top.iter().skip(skip).copied());
                        break;
                    }
                    if let Some(&(i, _)) = top.iter().find(|(i, _)| !reserved.contains(i)) {
                        reserved.push(i)
                    }
                    for (j, &(i, _)) in top.iter().enumerate() {
                        *fused.entry(i).or_default() += 1. / (61 + j) as f64
                    }
                }
                if op == "many" {
                    require(reserved.len() <= k as usize, "D0_QUOTA")?;
                    for i in reserved {
                        results.push((i, fused.remove(&i).unwrap()))
                    }
                    let mut rest: Vec<_> = fused.into_iter().collect();
                    rest.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                    results.extend(rest);
                    // A ranked call reaches 256 results at most, so a fused list ends there too.
                    truncated |= results.len() > 256;
                    results.truncate(256);
                    more = results.len() > skip + k as usize;
                    results = results.into_iter().skip(skip).take(k as usize).collect();
                }
            }
            _ => return Err(invalid("D0_OP")),
        }
        let shares = ranked.then(|| {
            let lengths: Vec<usize> = results.iter().map(|&(i, _)| self.docs[i].len).collect();
            shares(&lengths, each as usize, total as usize)
        });
        let mut hits = vec![];
        for (position, (i, s)) in results.into_iter().enumerate() {
            let size = match &shares {
                Some(a) => a[position],
                None if op == "scroll" => remaining,
                None => remaining.min(each as usize),
            };
            let mut h = self.hydrate(i, None, size, &combined, s)?;
            remaining -= get(&h, "text", "")?.len();
            if let (true, J::Object(fields)) = (ranked, &mut h) {
                let (matched, missing): (Vec<&String>, Vec<&String>) = terms.iter().partition(|t| {
                    self.post
                        .get(*t)
                        .is_some_and(|l| l.p.binary_search_by_key(&(i as u32), |x| x.0).is_ok())
                });
                let coverage = matched.len() as f64 / terms.len().max(1) as f64;
                let names = |a: Vec<&String>| J::Array(a.into_iter().map(J::text).collect());
                let span = J::Array(
                    ["byte_start", "byte_end"]
                        .iter()
                        .filter_map(|k| fields.iter().find(|(n, _)| n == k).map(|x| x.1.clone()))
                        .collect(),
                );
                for (name, value) in [
                    ("matched_terms", names(matched)),
                    ("missing_terms", names(missing)),
                    ("coverage_ratio", J::Number(coverage.to_string())),
                    ("match_mode", J::text(mode)),
                    ("variant_rank", n(best.get(&i).copied().unwrap_or(0))),
                    ("fused_position", n(skip + position + 1)),
                    ("snippet_span", span),
                ] {
                    fields.push((name.into(), value));
                }
            }
            hits.push(h)
        }
        // `has_more` is true exactly when there is a cursor to ask with.
        more &= skip + hits.len() < 256 && !hits.is_empty();
        let next = if more {
            J::text(&self.token(&bound, skip + hits.len())?)
        } else {
            J::Null
        };
        Ok(obj([
            ("has_more", J::Bool(more)),
            ("next_cursor", next),
            ("generation", J::Number(self.cut.to_string())),
            ("analyzer", J::text(self.analyzer.name())),
            ("hits", J::Array(hits)),
            ("variants", n(variants)),
            (
                "empty_analysis",
                J::Bool(variants == 0 && matches!(op, "rank" | "many")),
            ),
            ("depth_truncated", J::Bool(truncated)),
            ("postings_scored", n(work.visited)),
            ("intervals_skipped", n(work.skipped)),
        ]))
    }
}
impl View {
    /// Clears from `allow` each note that does not hold `phrase` as written. Only a note indexed under every pair
    /// of the phrase has its body read.
    fn keep_phrase(&self, phrase: &str, allow: &mut [bool]) -> R<()> {
        let mut pairs = BTreeSet::new();
        unicode2::terms(phrase, |t, _, _| {
            pairs.insert(t.to_owned());
        });
        let mut held = vec![0usize; self.docs.len()];
        for t in &pairs {
            for &(id, _) in self.post.get(t).iter().flat_map(|l| &l.p) {
                held[id as usize] += 1;
            }
        }
        for (i, keep) in allow.iter_mut().enumerate() {
            if *keep {
                let d = &self.docs[i];
                *keep = held[i] == pairs.len() && self.pages.range(d.pos, d.len)?.contains(phrase);
            }
        }
        Ok(())
    }
}
impl Compartment {
    /// Builds the unfiltered ranked view for `analyzer` ("unicode1", "unicode2" or "ascii1") if needed and saves it beside
    /// the WAL, so that a later open at the same commit loads it instead of rebuilding.
    pub fn flush_ranked(&mut self, analyzer: &str) -> R<()> {
        if self.failed {
            return Err(WalFault::WriterFenced.error());
        }
        let analyzer = Analyzer::named(analyzer)?;
        if !self
            .ranked
            .as_ref()
            .is_some_and(|v| v.cut == self.state.seq && v.analyzer == analyzer && v.hidden.is_empty())
        {
            self.ranked = None;
            self.ranked = Some(saved::mount(self, analyzer, vec![])?);
        }
        saved::save(self)
    }
    /// Prototype, off by default: saves and loads this handle's ranked view in the paged format (separate
    /// `.d0.rankp.*` files). Handles that do not ask never read or write them.
    pub fn experimental_paged_ranked(&mut self, on: bool) {
        self.rank_paged = on;
        self.ranked = None;
        self.rank_status = "cold";
    }
    /// How the last ranked view was obtained: "cold", "rebuilt", "loaded", "saved", or "damaged" when it was
    /// rebuilt because a saved view of this commit did not verify. A file whose trailer is damaged is not
    /// recognised as a view, and reports "rebuilt".
    pub fn rank_status(&self) -> &'static str {
        self.rank_status
    }
    /// Reads and authenticates every page of a loaded view. Loading checks only the pages a query touches.
    /// On a damaged page it returns the error and replaces the view with one rebuilt from the WAL, which
    /// `flush_ranked` can then save.
    pub fn scrub_ranked(&mut self) -> R<()> {
        require(self.rank_status == "loaded", "D0_NOT_LOADED")?;
        let v = self.ranked.as_ref().ok_or_else(bad)?;
        let checked = (0..v.pages.next)
            .try_for_each(|i| v.pages.load(i).map(drop))
            .and_then(|()| v.lazy.as_ref().map_or(Ok(()), paged::Lazy::scrub));
        if checked.is_err() {
            self.rebuild_ranked()?;
        }
        checked
    }
    /// Replaces a saved view found damaged with one built from the WAL.
    fn rebuild_ranked(&mut self) -> R<()> {
        let v = self.ranked.take().ok_or_else(bad)?;
        self.rank_status = "damaged";
        self.ranked = Some(View::build(self, v.analyzer, v.hidden)?);
        Ok(())
    }
    /// JSON object contract shared by both language bindings. The caller owns this handle exclusively.
    pub fn d0(&mut self, request: &str) -> R<String> {
        if self.failed {
            return Err(WalFault::WriterFenced.error());
        }
        let q = parse(request.as_bytes())?;
        let op = get(&q, "op", "")?;
        require(
            field(&q, "scope").is_none() && field(&q, "compartment").is_none(),
            "D0_SCOPE",
        )?;
        let out = if op == "put" {
            let mut data = MAGIC.to_vec();
            data.extend(gojson::encode_line(field(&q, "rows").ok_or_else(bad)?));
            let seq = self.commit_rows(&data)?;
            J::Number(seq.to_string())
        } else {
            let analyzer = Analyzer::named(get(&q, "analyzer", "unicode1")?)?;
            let hidden: Vec<_> = list(&q, "hide_sources")?.into_iter().map(str::to_owned).collect();
            require(hidden.len() <= 64, "D0_SOURCES")?;
            if !self
                .ranked
                .as_ref()
                .is_some_and(|v| v.cut == self.state.seq && v.hidden == hidden && v.analyzer == analyzer)
            {
                self.ranked = None;
                self.ranked = Some(saved::mount(self, analyzer, hidden)?);
            }
            let view = self.ranked.as_mut().ok_or_else(bad)?;
            match view.query(&q, op) {
                // A body page is checked only when read: a damaged saved one is answered from the WAL.
                Err(_) if view.pages.damaged.get() && self.rank_status == "loaded" => {
                    self.rebuild_ranked()?;
                    self.ranked.as_mut().ok_or_else(bad)?.query(&q, op)?
                }
                out => out?,
            }
        };
        String::from_utf8(gojson::encode_line(&out)).map_err(err)
    }
}

mod paged;
mod saved;
mod unicode2;

#[cfg(test)]
mod tests {
    use super::*;
    /// `unicode2` through the request interface: case folding, words inside a Han or kana run, a long run only
    /// where it stands unbroken, and `unicode1` still the default.
    #[test]
    fn unicode2_search() -> R<()> {
        let (_t, v) = fixture()?;
        let mut c = v.compartment_with_persistence("a", &[1; 32], Some(false))?;
        c.d0(r#"{"op":"put","rows":[{"id":"lab/doc/city","text":"東京都の予算"},{"id":"lab/doc/apart","text":"東京と京都"},{"id":"lab/doc/road","text":"Straße budget"}]}"#)?;
        let found = |c: &mut Compartment, q: &str| -> R<Vec<bool>> {
            let out = c.d0(q)?;
            Ok(["city", "apart", "road"]
                .iter()
                .map(|id| out.contains(&format!("lab/doc/{id}")))
                .collect())
        };
        let q = |query: &str| format!(r#"{{"op":"rank","query":"{query}","analyzer":"unicode2"}}"#);
        assert_eq!(found(&mut c, &q("東京"))?, [true, true, false]);
        assert_eq!(found(&mut c, &q("東京都"))?, [true, false, false]);
        assert_eq!(found(&mut c, &q("STRASSE"))?, [false, false, true]);
        assert_eq!(found(&mut c, &q("東京都 budget"))?, [true, false, false]);
        assert_eq!(found(&mut c, r#"{"op":"rank","query":"東京"}"#)?, [false, false, false]);
        assert_eq!(found(&mut c, &q("budg"))?, [false, false, true]);
        assert_eq!(found(&mut c, &q("udget"))?, [false, false, false]);
        assert_eq!(found(&mut c, &q("budg "))?, [false, false, false]);
        let both = |query: &str| format!(r#"{{"op":"rank","query":"{query}","analyzer":"unicode2","mode":"and"}}"#);
        assert_eq!(found(&mut c, &both("strasse bud"))?, [false, false, true]);
        assert_eq!(found(&mut c, &both("bud strasse"))?, [false, false, false]);
        // More words start with `pre` than are ranked. The snippet shows one that was ranked.
        let many: Vec<String> = (0..EXPAND).map(|i| format!("pre{i:03}")).collect();
        let text = format!("prezzz {} {}", "filler ".repeat(100), many.join(" "));
        c.d0(&format!(
            r#"{{"op":"put","rows":[{{"id":"lab/doc/many","text":"{text}"}}]}}"#
        ))?;
        let out = c.d0(r#"{"op":"rank","query":"pre","analyzer":"unicode2","max_snippet_bytes":64}"#)?;
        assert!(out.contains("pre000") && !out.contains("prezzz"), "{out}");
        let view = c.ranked.as_ref().expect("a view was built");
        assert!(view.expanded.is_empty() && !view.post.keys().any(|term| term.ends_with('*')));
        Ok(())
    }
    fn fixture() -> R<(Temp, Vault)> {
        let path = std::env::temp_dir().join(format!("d029-{}", u(&random::<8>()?)));
        let v = Vault::open(&path)?;
        Ok((Temp(path), v))
    }
    #[test]
    fn cursor_jump_finds_the_first_posting_at_or_after_the_target() {
        for len in 0..40u32 {
            let mut list = List::default();
            for j in 0..len {
                list.push(j * 3 + 1, 1, 1);
            }
            for from in 0..=len as usize {
                for target in 0..len * 3 + 4 {
                    let mut c = Cursor {
                        list: &list,
                        w: 1.,
                        i: from,
                        head: 0,
                    };
                    c.jump(target);
                    let want = from + list.p[from..].iter().take_while(|x| x.0 < target).count();
                    assert_eq!(c.i, want, "len {len} from {from} target {target}");
                    let at = list.p.get(want).map_or(u32::MAX, |p| p.0);
                    assert_eq!(c.doc(), at, "len {len} from {from} target {target}");
                }
            }
        }
    }
    #[test]
    fn d0_bounds_and_corruption() -> R<()> {
        let (_dir, v) = fixture()?;
        let mut c = v.compartment("a", &[11; 32])?;
        c.put_many(b"lab/doc/a\t1\tpublic ginger tea\n")?;
        assert!(c.d0(r#"{"op":"rank","query":"tea","max_work":0}"#).is_err());
        let q = r#"{"op":"rank","query":"tea","max_total_snippet_bytes":0}"#;
        assert!(c.d0(q)?.contains(r#""text":"""#));
        let view = c.ranked.as_ref().unwrap();
        let f = &view.pages.file;
        assert_eq!(f.metadata()?.len(), PAGE);
        let byte = read(f, 10, 1)?[0];
        f.write_all_at(&[byte ^ 1], 10)?;
        assert!(c.d0(r#"{"op":"rank","query":"ginger"}"#).is_err());
        assert!(c.d0(r#"{"op":"rank","scope":"b","query":"tea"}"#).is_err());
        Ok(())
    }
    #[test]
    fn d0_parity_after_replacements() -> R<()> {
        let (_dir, v) = fixture()?;
        let mut c = v.compartment("test", &[9; 32])?;
        for g in 1..=4 {
            let mut s = String::new();
            for i in 0..800 {
                if g == 1 || i % g == 0 {
                    s.push_str(&format!(
                        "lab/doc/{i}\t{g}\talpha {} token{}\n",
                        "beta ".repeat((i * g) % 13),
                        i % 17
                    ));
                }
            }
            c.put_many(s.as_bytes())?;
            c.flush()?;
            drop(c);
            c = v.compartment("test", &[9; 32])?;
            for i in 0..17 {
                let mut a = vec![];
                for ex in [false, true] {
                    let q = format!(r#"{{"op":"rank","query":"beta token{i} alpha","exhaustive":{ex}}}"#);
                    let out = parse(c.d0(&q)?.as_bytes())?;
                    a.push(field(&out, "hits").unwrap().clone());
                }
                assert_eq!(a[0], a[1])
            }
        }
        Ok(())
    }
    #[test]
    fn d01_modes_dates_and_cursor() -> R<()> {
        let (_dir, v) = fixture()?;
        let mut c = v.compartment("f", &[5; 32])?;
        let rows: Vec<String> = (1..=6)
            .map(|i| {
                let extra = if i % 2 == 0 { "honey" } else { "lemon" };
                format!(r#"{{"id":"lab/doc/{i}","order":1,"text":"ginger {extra}","date":"2026-03-0{i}"}}"#)
            })
            .collect();
        c.d0(&format!(r#"{{"op":"put","rows":[{}]}}"#, rows.join(",")))?;
        let run = |c: &mut Compartment, request: &str| -> R<J> { parse(c.d0(request)?.as_bytes()) };
        let ids = |out: &J| -> Vec<String> {
            let Some(J::Array(hits)) = field(out, "hits") else {
                panic!("no hits")
            };
            hits.iter().map(|h| get(h, "id", "").unwrap().to_owned()).collect()
        };
        // Strict mode wants every term; an unknown one finds nothing and is never relaxed.
        let out = run(&mut c, r#"{"op":"rank","query":"ginger honey","mode":"and"}"#)?;
        assert_eq!(ids(&out), ["lab/doc/2", "lab/doc/4", "lab/doc/6"]);
        assert!(ids(&run(&mut c, r#"{"op":"rank","query":"ginger saffron","mode":"and"}"#)?).is_empty());
        assert_eq!(ids(&run(&mut c, r#"{"op":"rank","query":"ginger saffron"}"#)?).len(), 6);
        // The range holds its first day and not its last.
        let out = run(
            &mut c,
            r#"{"op":"rank","query":"ginger","date_from":"2026-03-02","dateTo":"2026-03-04","cursor":null}"#,
        )?;
        assert_eq!(ids(&out), ["lab/doc/2", "lab/doc/3"]);
        assert!(c
            .d0(r#"{"op":"rank","query":"ginger","date_from":"2026-02-29"}"#)
            .is_err());
        // Pages do not repeat, and a cursor answers only the call it came from.
        for op in [
            r#""op":"rank","query":"ginger""#,
            r#""op":"many","queries":["ginger","honey"]"#,
        ] {
            let mut seen = vec![];
            let mut cursor = String::from("null");
            let mut first = None;
            loop {
                let out = run(&mut c, &format!(r#"{{{op},"limit":4,"cursor":{cursor}}}"#))?;
                seen.extend(ids(&out));
                let Some(J::String(next)) = field(&out, "next_cursor") else {
                    break;
                };
                first.get_or_insert(next.clone());
                cursor = format!(r#""{next}""#);
            }
            let mut unique = seen.clone();
            unique.sort();
            unique.dedup();
            assert_eq!((seen.len(), unique.len()), (6, 6), "{op}");
            let first = first.unwrap();
            for other in [
                format!(r#"{{{op},"mode":"and","cursor":"{first}"}}"#),
                format!(r#"{{{op},"cursor":"5{first}"}}"#),
            ] {
                assert!(c.d0(&other).is_err(), "{other}");
            }
            c.d0(r#"{"op":"put","rows":[{"id":"lab/doc/9","order":1,"text":"tea","fact":true}]}"#)?;
            assert!(c.d0(&format!(r#"{{{op},"cursor":"{first}"}}"#)).is_err());
        }
        Ok(())
    }
    #[test]
    fn d01_pages_end_at_256() -> R<()> {
        let (_dir, v) = fixture()?;
        let mut c = v.compartment("f", &[5; 32])?;
        let rows: String = (0..270)
            .map(|i| format!("lab/doc/{i:03}\t1\t{}\n", if i % 2 == 0 { "ginger" } else { "lemon" }))
            .collect();
        c.put_many(rows.as_bytes())?;
        for op in [
            r#""op":"rank","query":"ginger lemon""#,
            r#""op":"many","queries":["ginger","lemon"],"depth":256"#,
        ] {
            let mut seen = BTreeSet::new();
            let mut cursor = String::from("null");
            loop {
                let out = parse(c.d0(&format!(r#"{{{op},"limit":10,"cursor":{cursor}}}"#))?.as_bytes())?;
                let Some(J::Array(hits)) = field(&out, "hits") else {
                    panic!("no hits")
                };
                for h in hits {
                    assert!(seen.insert(get(h, "id", "")?.to_owned()));
                }
                let next = field(&out, "next_cursor");
                let more = matches!(field(&out, "has_more"), Some(J::Bool(true)));
                assert_eq!(more, matches!(next, Some(J::String(_))), "{op} after {}", seen.len());
                let Some(J::String(next)) = next else { break };
                cursor = format!(r#""{next}""#);
            }
            assert_eq!(seen.len(), 256, "{op}");
        }
        Ok(())
    }
    #[test]
    fn d0_tied_fence() -> R<()> {
        let (_dir, v) = fixture()?;
        let mut c = v.compartment("f", &[5; 32])?;
        let q = r#"{"op":"facts","id":"k"}"#;
        c.d0(r#"{"op":"put","rows":[{"id":"k","fact":true,"order":3,"text":"yes"},{"id":"k","fact":true,"order":3,"text":"no"}]}"#)?;
        let result = parse(c.d0(q)?.as_bytes())?;
        let Some(J::Array(a)) = field(&result, "hits") else {
            panic!()
        };
        assert_eq!(a.len(), 2);
        for x in a {
            let version = get(x, "version", "")?;
            c.d0(&format!(
                r#"{{"op":"put","rows":[{{"id":"k","fact":true,"retract":"{version}"}}]}}"#
            ))?;
        }
        c.flush()?;
        drop(c);
        c = v.compartment("f", &[5; 32])?;
        c.d0(r#"{"op":"put","rows":[{"id":"k","fact":true,"order":2,"text":"stale"}]}"#)?;
        assert!(c.d0(q)?.contains(r#""hits":[]"#));
        Ok(())
    }
}
