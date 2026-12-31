//! An opt-in exact, live-only top-k page. Never refresh a whole index on this path.
mod blocks;
use super::*;
use dostoevsky_core::batch::Limits;
use std::os::unix::fs::FileExt;

/// Both cuts are exclusive. The authoritative tail covers [indexed_count, snapshot count).
/// This intentionally has no total: counting all hits would defeat early termination.
#[derive(Debug)]
pub struct LivePage {
    pub indexed_count: u64,
    pub snapshot: String,
    pub results: Vec<SearchHit>,
}

impl LivePage {
    /// Materialize this page against its original store.
    pub fn fetch_checked(&self, node: &Node, ctx: &Context) -> Result<Vec<Vec<u8>>> {
        fetch_hits(&self.snapshot, &self.results, node, ctx)
    }
}

/// Verified exact-search prefix bound to the supplied memory node. Open a new
/// reader after reindexing. A missing prefix or changed file set is an error.
pub struct LiveReader<'a> {
    node: &'a Node,
    reader: Option<blocks::Prefix>,
    segmented: Option<segments::View>,
}

const MAX_TAIL: i64 = 256;
const MAX_BYTES: i64 = 1024 * 1024;

impl<'a> LiveReader<'a> {
    /// Open a flushed segmented cut or a legacy prefix. Recover an unflushed
    /// segmented suffix with SegmentWriter::open before opening a detached reader.
    /// As with IndexReader, dir must be the supplied node's own store directory.
    pub fn open(node: &'a Node, dir: &Path) -> Result<Self> {
        let segmented = segments::open(node, dir)?;
        let reader = if let Some(v) = &segmented {
            v.check(node)?;
            None
        } else {
            Some(blocks::Prefix::open(node, dir)?)
        };
        Ok(Self {
            node,
            reader,
            segmented,
        })
    }

    /// Exact AND in catalog order. Legacy readers scan at most 256 records and 1 MiB of
    /// key, ID and value bytes. Refuse lag beyond either bound with Kind::Limit.
    pub fn search(&self, ctx: &Context, raw_terms: &[&str], key_prefix: &str, limit: usize) -> Result<LivePage> {
        ctx.err()?;
        if let Some(view) = &self.segmented {
            view.check(self.node)?;
            return view.search(ctx, raw_terms, key_prefix, limit);
        }
        // This branch reads the `mem search` index, so it splits and folds as that index does.
        let terms = parse_query_terms(raw_terms)?;
        if terms.len() > 64 {
            return Err(dostoevsky_core::node::limit());
        }
        let p = Partition::new(TOPIC, 0);
        let cache = self.reader.as_ref().unwrap();
        if !cache.current() {
            return Err(invalid("index changed, reopen live reader"));
        }

        let catalog = &cache.catalog;
        let first = i64::try_from(catalog.snapshot_count).map_err(|_| invalid("invalid cut"))?;
        let range = self.node.retained_range(&p)?;
        if range.start != 0 {
            return Err(dostoevsky_core::node::expired());
        }
        if first > range.end {
            return Err(invalid("index ahead of log"));
        }
        let count = range.end - first;
        if count > MAX_TAIL {
            return Err(dostoevsky_core::node::limit());
        }
        let mut snapshot = Snapshot {
            count: catalog.snapshot_count,
            chain: catalog.snapshot_chain,
        };
        let mut tail = Tail::default();
        if count > 0 {
            let page = self.node.read_batch(
                ctx,
                &p,
                first,
                Limits {
                    records: count,
                    bytes: MAX_BYTES,
                },
                false,
            )?;
            if page.next != range.end {
                return Err(dostoevsky_core::node::limit());
            }
            for r in page.records {
                ctx.err()?;
                let (id, key, hash, order) = producer_parts(&r.id).ok_or_else(|| corrupt(&r))?;
                if r.key != key {
                    return Err(corrupt(&r));
                }
                let (path, bytes) = checked_content(&r, hash)?;
                snapshot.apply(r.offset as u64, key, &r.id, r.value.get().ok_or_else(|| corrupt(&r))?);
                let meta = extract_meta(bytes);
                // Even a nonmatching document can remove a matching prefix or tail hit.
                if let Some(target) = meta.supersedes_offset.filter(|&off| off < r.offset as u64) {
                    tail.removed.insert(target as i64);
                }
                if let Some(sk) = meta.state_key.clone() {
                    tail.latest_state.insert(sk, r.offset);
                }
                let prior = cache.prior(key)?;
                let best = tail.order.entry(key.to_owned()).or_insert(prior);
                *best = (*best).max(order);
                if order < *best || !matches_prefix(key, key_prefix) {
                    continue;
                }
                let mut found = 0u64;
                tokenize(bytes, |token| {
                    for (i, t) in terms.iter().enumerate() {
                        if token == t.as_bytes() {
                            found |= 1u64 << i;
                        }
                    }
                });
                if found.count_ones() as usize == terms.len() {
                    tail.hits.push((
                        SearchHit {
                            offset: r.offset,
                            key: key.to_owned(),
                            revision_id: id.to_owned(),
                            order,
                            path: path.to_owned(),
                            sha256: hash.to_owned(),
                            score: None,
                        },
                        meta.state_key,
                    ));
                }
            }
        }
        tail.hits.sort_unstable_by(|a, b| order_key(&a.0).cmp(&order_key(&b.0)));
        let mut recent = tail
            .hits
            .iter()
            .filter(|(h, sk)| tail.visible(h.offset, &h.key, h.order, sk.as_deref()))
            .map(|(h, _)| h)
            .peekable();
        let mut lists = Vec::new();
        for t in &terms {
            let Some(entry) = cache.term(t)? else {
                lists.clear();
                break;
            };
            lists.push(PostingCursor::new(&cache.stamps.postings_file, &entry));
        }
        lists.sort_by_key(|c| c.left);
        let mut results = Vec::new();
        while results.len() < limit {
            ctx.err()?;
            let Some(id) = intersection(ctx, &mut lists)? else {
                break;
            };
            let e = cache.get(id)?;
            if !cache.live(e.offset)?
                || !matches_prefix(&e.key, key_prefix)
                || !tail.visible(e.offset, &e.key, e.order, e.state_key.as_deref())
            {
                continue;
            }
            while results.len() < limit
                && recent
                    .peek()
                    .is_some_and(|h| order_key(h) < (e.key.as_str(), e.revision_id.as_str()))
            {
                results.push(recent.next().unwrap().clone());
            }
            if results.len() < limit {
                results.push(e.to_hit(None));
            }
        }
        results.extend(recent.take(limit - results.len()).cloned());
        ctx.err()?;
        if let Some(view) = &self.segmented {
            view.check(self.node)?;
            return view.search(ctx, raw_terms, key_prefix, limit);
        }
        let cache = self.reader.as_ref().unwrap();
        if !cache.current() {
            return Err(invalid("index changed during query"));
        }
        Ok(LivePage {
            indexed_count: catalog.snapshot_count,
            snapshot: snapshot.token(),
            results,
        })
    }
}

fn order_key(h: &SearchHit) -> (&str, &str) {
    (&h.key, &h.revision_id)
}

#[derive(Default)]
struct Tail {
    removed: BTreeSet<i64>,
    latest_state: BTreeMap<String, i64>,
    order: BTreeMap<String, u64>,
    hits: Vec<(SearchHit, Option<String>)>,
}
impl Tail {
    fn visible(&self, off: i64, key: &str, order: u64, sk: Option<&str>) -> bool {
        !self.removed.contains(&off)
            && self.order.get(key).is_none_or(|&best| best == order)
            && sk
                .and_then(|s| self.latest_state.get(s))
                .is_none_or(|&latest| latest == off)
    }
}

// Each cursor visits a posting at most once and keeps at most 4 KiB buffered.
struct PostingCursor<'a> {
    file: &'a File,
    at: u64,
    left: u32,
    block: Vec<u8>,
    pos: usize,
    head: Option<u32>,
}
impl<'a> PostingCursor<'a> {
    fn new(file: &'a File, d: &DictEntry) -> Self {
        Self {
            file,
            at: d.postings_offset,
            left: d.doc_freq,
            block: Vec::new(),
            pos: 0,
            head: None,
        }
    }
    fn next(&mut self, ctx: &Context) -> Result<Option<u32>> {
        if self.pos == self.block.len() {
            if self.left == 0 {
                return Ok(None);
            }
            ctx.err()?;
            let n = self.left.min(512);
            self.block.resize(n as usize * 8, 0);
            self.file
                .read_exact_at(&mut self.block, self.at)
                .map_err(dostoevsky_core::node::from_io)?;
            self.at = self
                .at
                .checked_add(self.block.len() as u64)
                .ok_or_else(|| invalid("posting range overflow"))?;
            self.left -= n;
            self.pos = 0;
        }
        let doc = u32::from_le_bytes(self.block[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 8;
        Ok(Some(doc))
    }
}
fn intersection(ctx: &Context, lists: &mut [PostingCursor<'_>]) -> Result<Option<usize>> {
    let Some((first, rest)) = lists.split_first_mut() else {
        return Ok(None);
    };
    'candidate: while let Some(id) = first.next(ctx)? {
        for list in rest.iter_mut() {
            while list.head.is_none_or(|h| h < id) {
                list.head = list.next(ctx)?;
                if list.head.is_none() {
                    return Ok(None);
                }
            }
            if list.head != Some(id) {
                continue 'candidate;
            }
        }
        return Ok(Some(id as usize));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PreparedPut;
    use std::sync::Arc;
    fn put(n: &Arc<Node>, k: &str, v: &str, order: u64) {
        let hash = sha256::hex(&sha256::digest(v.as_bytes()));
        PreparedPut::from_bytes(&format!("p/s/{k}/r/{hash}"), &hash, v.as_bytes(), order, "doc")
            .unwrap()
            .publish(n)
            .unwrap();
    }

    #[test]
    fn live_page_refuses_foreign_store_and_modified_files() {
        let a = super::super::tests::temp_store_dir("live-a");
        let b = super::super::tests::temp_store_dir("live-b");
        let first = crate::open(&a).unwrap();
        let second = crate::open(&b).unwrap();
        for n in [&first, &second] {
            put(n, "a", "same", 1);
        }
        reindex(&first, &a).unwrap();
        assert!(LiveReader::open(&second, &a).is_err());
        let live = LiveReader::open(&first, &a).unwrap();
        std::fs::write(index_dir_path(&a).join(POSTINGS_FILE), b"changed").unwrap();
        assert!(live.search(&Context::background(), &["same"], "", 1).is_err());
        assert!(LiveReader::open(&first, &a).is_err());
        first.close().unwrap();
        second.close().unwrap();
        dostoevsky_core::goos::remove_all(&a).unwrap();
        dostoevsky_core::goos::remove_all(&b).unwrap();
    }
    #[test]
    fn live_page_matches_rebuild_after_prefix_and_tail_invalidation() {
        let dir = super::super::tests::temp_store_dir("overlay");
        let n = crate::open(&dir).unwrap();
        let ctx = Context::background();
        put(&n, "a", "---\nstate_key: status\n---\nkeep blue", 1);
        put(&n, "b", "keep blue", 1);
        put(&n, "c", "keep blue", 1);
        put(&n, "d", "keep blue", 1);
        put(&n, "f", "keep red", 1);
        reindex(&n, &dir).unwrap();
        let live = LiveReader::open(&n, &dir).unwrap();
        assert_eq!(
            live.search(&ctx, &["keep", "blue"], "", 1).unwrap().results[0].key,
            "p/s/a"
        );
        put(&n, "x", "---\nstate_key: status\n---\ngone", 1);
        put(&n, "y", "---\nsupersedes_offset: 1\n---\ngone", 1);
        put(&n, "c", "gone", 2);
        put(&n, "e", "keep blue", 1);
        put(&n, "g", "---\nstate_key: another\n---\nkeep blue", 1);
        put(&n, "h", "---\nstate_key: another\n---\ngone", 1);
        put(&n, "aa", "keep red", 1);
        put(&n, "d", "keep blue second", 1);
        let after = LiveReader::open(&n, &dir).unwrap();
        let page = live.search(&ctx, &["keep", "blue"], "", 1).unwrap();
        assert_eq!(page.results[0].key, "p/s/d");
        assert_eq!(page.indexed_count, 5);
        assert_eq!(page.snapshot, crate::snapshot(&n).unwrap());
        let mut cases = Vec::new();
        for terms in [vec!["keep", "blue"], vec!["keep"], vec!["gone"], vec!["missing"]] {
            for limit in [0, 1, 2, 10] {
                let got = after.search(&ctx, &terms, "", limit).unwrap();
                assert_eq!(got.results, live.search(&ctx, &terms, "", limit).unwrap().results);
                let _ = got.fetch_checked(&n, &ctx).unwrap();
                cases.push((terms.clone(), limit, got));
            }
        }
        reindex(&n, &dir).unwrap();
        assert!(live.search(&ctx, &["keep"], "", 1).is_err());
        let mut oracle = IndexReader::new(&dir);
        for (terms, limit, page) in cases {
            let rebuilt = oracle
                .search_with_options(
                    &n,
                    &terms,
                    None,
                    "",
                    limit,
                    SearchOptions {
                        rank: RankMode::Exact,
                        live_only: true,
                    },
                )
                .unwrap();
            assert_eq!(rebuilt.results, page.results);
            assert_eq!(rebuilt.snapshot, page.snapshot);
        }
        n.close().unwrap();
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
    #[test]
    fn live_page_refuses_overflow_and_crosses_posting_blocks() {
        let dir = super::super::tests::temp_store_dir("overlay-cap");
        let n = crate::open(&dir).unwrap();
        let ctx = Context::background();
        for i in 0..520 {
            put(&n, &format!("k{i:04}"), "keep blue", 1);
        }
        reindex(&n, &dir).unwrap();
        let live = LiveReader::open(&n, &dir).unwrap();
        assert_eq!(
            live.search(&ctx, &["keep", "blue"], "", 600).unwrap().results.len(),
            520
        );
        for i in 0..256 {
            put(&n, &format!("m{i:04}"), "keep green", 1);
        }
        assert_eq!(live.search(&ctx, &["green"], "", 300).unwrap().results.len(), 256);
        put(&n, "last", "keep", 1);
        assert!(live.search(&ctx, &["keep"], "", 1).unwrap_err().is(Kind::Limit));
        reindex(&n, &dir).unwrap();
        let live = LiveReader::open(&n, &dir).unwrap();
        for k in ["u", "v"] {
            put(&n, k, &"a".repeat(530000), 1);
        }
        assert!(live.search(&ctx, &["keep"], "", 1).unwrap_err().is(Kind::Limit));
        n.close().unwrap();
        dostoevsky_core::goos::remove_all(&dir).unwrap();
    }
}
