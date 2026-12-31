//! Rebuildable current projection. A transaction binds postings, invalidations,
//! order high-water marks and the exact journal prefix used to produce them.
use super::*;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
pub(super) struct Live {
    db: Connection,
    head: Snapshot,
    count: usize,
}
fn sql(e: rusqlite::Error) -> Error {
    Error::new(Kind::Invalid, format!("live index: {e}"))
}

impl Live {
    pub(super) fn open(root: &Path) -> Result<Self> {
        let db = Connection::open(root.join("current-v1.sqlite")).map_err(sql)?;
        db.execute_batch("PRAGMA cache_size=-12288;
          PRAGMA temp_store=FILE;
          PRAGMA mmap_size=0;
          PRAGMA journal_mode=WAL;
          PRAGMA synchronous=NORMAL;
          BEGIN;
          CREATE TABLE IF NOT EXISTS checkpoint(slot INTEGER PRIMARY KEY CHECK(slot=1),cut INTEGER,chain BLOB,n INTEGER);
          CREATE TABLE IF NOT EXISTS orders(k TEXT PRIMARY KEY,ord INTEGER NOT NULL) WITHOUT ROWID;
          CREATE TABLE IF NOT EXISTS docs(id INTEGER PRIMARY KEY,k TEXT,rev TEXT,ord INTEGER,path TEXT,state TEXT);
          CREATE INDEX IF NOT EXISTS keys ON docs(k);
          CREATE UNIQUE INDEX IF NOT EXISTS states ON docs(state) WHERE state IS NOT NULL;
          CREATE TABLE IF NOT EXISTS posting(term BLOB,id INTEGER,PRIMARY KEY(term,id)) WITHOUT ROWID;
          CREATE INDEX IF NOT EXISTS reverse ON posting(id);
          CREATE TRIGGER IF NOT EXISTS purge AFTER DELETE ON docs BEGIN DELETE FROM posting WHERE id=OLD.id; END;
          INSERT OR IGNORE INTO checkpoint VALUES(1,0,zeroblob(32),0);
          COMMIT;").map_err(sql)?;
        let (count, chain, n): (u64, Vec<u8>, usize) = db
            .query_row("SELECT cut,chain,n FROM checkpoint WHERE slot=1", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(sql)?;
        if n as u64 > count {
            return Err(bad());
        }
        Ok(Self {
            db,
            head: Snapshot {
                count,
                chain: chain.try_into().map_err(|_| bad())?,
            },
            count: n,
        })
    }
    pub(super) fn sync(&mut self, w: &SegmentWriter, ctx: &Context, end: u64, chain: [u8; 32]) -> Result<usize> {
        if end < self.head.count {
            return Err(bad());
        }
        let p = Partition::new(TOPIC, 0);
        while self.head.count < end {
            let mut cut = Snapshot {
                count: self.head.count,
                chain: self.head.chain,
            };
            let mut n = self.count;
            let stop = end.min(cut.count + 16384);
            let tx = self.db.transaction().map_err(sql)?;
            while cut.count < stop {
                ctx.err()?;
                let batch = w.node.read_batch(
                    ctx,
                    &p,
                    cut.count as i64,
                    Limits {
                        records: (stop - cut.count).min(2048) as i64,
                        bytes: 2 << 20,
                    },
                    false,
                )?;
                if batch.records.is_empty() {
                    return Err(bad());
                }
                for r in batch.records {
                    if r.offset as u64 != cut.count || cut.count >= stop {
                        return Err(bad());
                    }
                    apply(&tx, &r, &mut n)?;
                    cut.apply(cut.count, &r.key, &r.id, r.value.get().ok_or_else(bad)?);
                }
            }
            if cut.count == end && cut.chain != chain {
                return Err(bad());
            }
            tx.execute(
                "UPDATE checkpoint SET cut=?,chain=?,n=? WHERE slot=1",
                params![cut.count, &cut.chain[..], n],
            )
            .map_err(sql)?;
            tx.commit().map_err(sql)?;
            self.head = cut;
            self.count = n;
        }
        if self.head.chain != chain {
            return Err(bad());
        }
        Ok(self.count)
    }
    pub(super) fn search(&self, ctx: &Context, raw: &[&str], prefix: &str, k: usize) -> Result<LivePage> {
        let terms = parse_ascii_query_terms(raw)?;
        if terms.len() > 64 {
            return Err(limit());
        }
        let mut top = BTreeMap::new();
        if k > 0 && !terms.is_empty() {
            let mut q = String::from(
                "SELECT d.id,d.rev,d.ord,d.path FROM posting p CROSS JOIN docs d ON d.id=p.id WHERE p.term=?",
            );
            for _ in 1..terms.len() {
                q.push_str(" AND EXISTS(SELECT 1 FROM posting s WHERE s.term=? AND s.id=p.id)")
            }
            let mut stmt = self.db.prepare_cached(&q).map_err(sql)?;
            let mut rows = stmt
                .query(rusqlite::params_from_iter(terms.iter().map(|s| s.as_bytes())))
                .map_err(sql)?;
            while let Some(row) = rows.next().map_err(sql)? {
                ctx.err()?;
                let revision_id: String = row.get(1).map_err(sql)?;
                let (key, hash) = crate::parts(&revision_id).ok_or_else(bad)?;
                if !matches_prefix(key, prefix) {
                    continue;
                }
                let h = SearchHit {
                    offset: row.get(0).map_err(sql)?,
                    key: key.into(),
                    sha256: hash.into(),
                    revision_id,
                    order: row.get(2).map_err(sql)?,
                    path: row.get(3).map_err(sql)?,
                    score: None,
                };
                top.insert((h.key.clone(), h.revision_id.clone()), h);
                if top.len() > k {
                    top.pop_last();
                }
            }
        }
        Ok(LivePage {
            indexed_count: self.head.count,
            snapshot: self.head.token(),
            results: top.into_values().collect(),
        })
    }
}
fn apply(tx: &Transaction<'_>, r: &Record, n: &mut usize) -> Result<()> {
    let (rev, key, hash, ord) = producer_parts(&r.id).ok_or_else(|| corrupt(r))?;
    if key != r.key {
        return Err(corrupt(r));
    }
    let (path, body) = checked_content(r, hash)?;
    let meta = extract_meta(body);
    let delete = |q: &str, arg: &dyn rusqlite::ToSql, n: &mut usize| -> Result<()> {
        let removed = tx.prepare_cached(q).map_err(sql)?.execute([arg]).map_err(sql)?;
        *n = n.checked_sub(removed).ok_or_else(bad)?;
        Ok(())
    };
    if let Some(old) = meta.supersedes_offset.filter(|&x| x < r.offset as u64) {
        delete("DELETE FROM docs WHERE id=?", &old, n)?
    }
    if let Some(ref state) = meta.state_key {
        delete("DELETE FROM docs WHERE state=?", state, n)?
    }
    let prior: Option<u64> = tx
        .prepare_cached("SELECT ord FROM orders WHERE k=?")
        .map_err(sql)?
        .query_row([key], |r| r.get(0))
        .optional()
        .map_err(sql)?;
    if prior.is_some_and(|x| x > ord) {
        return Ok(());
    }
    if prior != Some(ord) {
        if prior.is_some() {
            delete("DELETE FROM docs WHERE k=?", &key, n)?
        }
        tx.prepare_cached("INSERT OR REPLACE INTO orders VALUES(?,?)")
            .map_err(sql)?
            .execute(params![key, ord])
            .map_err(sql)?;
    }
    tx.prepare_cached("INSERT INTO docs VALUES(?,?,?,?,?,?)")
        .map_err(sql)?
        .execute(params![r.offset, key, rev, ord, path, meta.state_key])
        .map_err(sql)?;
    let mut insert = tx
        .prepare_cached("INSERT OR IGNORE INTO posting VALUES(?,?)")
        .map_err(sql)?;
    let mut status = Ok(());
    tokenize_ascii(body, |term| {
        if status.is_ok() {
            status = insert.execute(params![term, r.offset]).map(|_| ()).map_err(sql)
        }
    });
    status?;
    *n += 1;
    Ok(())
}
