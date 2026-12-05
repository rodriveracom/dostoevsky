//! Mirrors `retention.go`.
//!
//! A segmented store's retention is the segment log's (`segmented_node`). A legacy journal is rewritten: the
//! manifest, each partition's floor and groups, and the records at and above the floor go into a new file beside
//! the journal, which is synced and renamed over it. The old file is then cut down to one fence frame, so that a
//! descriptor a 0.2.x process still holds on it reads a header that process rejects.

use crate::entry::{self, Entry, RetentionSeed};
use crate::errors::{Error, Kind, Result};
use crate::journal::join;
use crate::journal::{encode_frame, lock_exclusive, Location, FRAME_HEADER};
use crate::node::{
    closed, from_io, from_journal, invalid, not_owner, slice_of, Context, Inner, Node, Partition, Stream,
};
use crate::seam;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

/// Keeps a seed frame well under the largest frame (state is base64 in JSON). Go's `seedFrameBudget`.
const SEED_FRAME_BUDGET: usize = 2 << 20;

/// The test point before each durable step: `write` (each frame written to the new file), `sync`, `rename`,
/// `dirsync` and `truncate` (releasing the replaced file). Go's `retentionFault`.
fn fault(stage: &str) -> Result<()> {
    seam::at(&format!("retention.{stage}")).map_err(|e| Error::other(e.to_string()))
}

/// The file retention writes, beside the journal. Unless it is installed, dropping it removes it.
struct Replacement {
    file: Option<File>,
    path: PathBuf,
    end: i64,
}

impl Replacement {
    /// Go's `os.CreateTemp(dir, ".retention-*")`: a new file, for this user only, under a name nothing else has.
    fn create(dir: &Path) -> std::io::Result<Replacement> {
        let mut seed = [0u8; 8];
        for attempt in 0u64.. {
            // The name is never read back: the file is renamed over the journal or removed. Only its prefix
            // matters, which is Go's, so that a file left by a killed process is known for what it is.
            let clock = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos() as u64);
            seed.copy_from_slice(
                &(clock ^ (u64::from(std::process::id()) << 32))
                    .wrapping_add(attempt)
                    .to_le_bytes(),
            );
            let number = u32::from_le_bytes([seed[0], seed[1], seed[2], seed[3]])
                ^ u32::from_le_bytes([seed[4], seed[5], seed[6], seed[7]]);
            let path = join(dir, format!(".retention-{number}"));
            match OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
            {
                Ok(file) => {
                    return Ok(Replacement {
                        file: Some(file),
                        path,
                        end: 0,
                    })
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && attempt < 10_000 => continue,
                Err(e) => return Err(e),
            }
        }
        unreachable!("the loop returns")
    }

    /// Go's `appendFrame`.
    fn append(&mut self, e: &Entry) -> Result<Location> {
        let frame = encode_frame(e).map_err(from_journal)?;
        let at = Location {
            at: self.end + FRAME_HEADER as i64,
            size: (frame.len() - FRAME_HEADER) as i64,
        };
        fault("write")?;
        let file = self.file.as_ref().expect("the file is there until it is installed");
        file.write_all_at(&frame, self.end as u64).map_err(from_io)?;
        self.end += frame.len() as i64;
        Ok(at)
    }
}

impl Drop for Replacement {
    fn drop(&mut self) {
        if self.file.take().is_some() {
            let _ = crate::journal::remove(&self.path);
        }
    }
}

impl Node {
    /// Removes records before each supplied offset. All existing groups must have committed at or beyond that
    /// offset. IDs belonging to removed records expire. Readers below the new floor are told the offset expired.
    /// Go's `Retain`.
    pub fn retain(&self, ctx: &Context, floors: &BTreeMap<Partition, i64>) -> Result<()> {
        let mut n = self.write_lock();
        if n.closed {
            return Err(closed());
        }
        n.journal().check().map_err(from_journal)?;
        ctx.err()?;
        // Go visits the floors in the order of its map, which is no order; here it is that of the partitions.
        for (p, floor) in floors {
            if n.owner(p)? != n.cfg.node {
                return Err(not_owner());
            }
            let Some((base, next, lagging)) = n.retention_view(p) else {
                if *floor != 0 {
                    return Err(invalid());
                }
                continue;
            };
            if *floor < base || *floor > next {
                return Err(invalid());
            }
            if lagging.is_some_and(|slowest| slowest < *floor) {
                return Err(Error::new(
                    Kind::Conflict,
                    format!(
                        "partition {{{} {}}} has a lagging consumer: checkpoint or message ID conflict",
                        p.topic, p.number
                    ),
                ));
            }
        }
        if n.segments.is_some() {
            return n.with_log(|n, log| n.segment_retain(log, floors));
        }
        n.rewrite(ctx, floors)
    }
}

impl Inner {
    /// Writes the journal again without what is below the floors, and puts the new file in its place. The rest of
    /// Go's `Retain`.
    fn rewrite(&mut self, ctx: &Context, floors: &BTreeMap<Partition, i64>) -> Result<()> {
        let path = self.journal().path().to_path_buf();
        let dir = crate::journal::dir_of(&path);
        let mut new = Replacement::create(&dir).map_err(from_io)?;
        lock_exclusive(new.file.as_ref().expect("just created")).map_err(from_io)?;
        let manifest = Entry {
            config: Some(self.cfg.clone()),
            ..Default::default()
        };
        new.append(&manifest)?;
        let mut rebuilt: BTreeMap<Partition, Stream> = BTreeMap::new();
        for (p, s) in &self.streams {
            ctx.err()?;
            let floor = floors.get(p).copied().unwrap_or(s.base);
            if floor > 0 || !s.groups.is_empty() {
                // Each frame is limited in size, so many large group states are split over several seeds of the
                // same base; replay merges them.
                let seed = |groups: Vec<(String, entry::Position)>| Entry {
                    seed: Some(RetentionSeed {
                        topic: p.topic.clone(),
                        number: p.number,
                        base: floor,
                        groups: Some(groups),
                    }),
                    ..Default::default()
                };
                let (mut batch, mut size) = (Vec::new(), 0usize);
                for (g, pos) in &s.groups {
                    let cost = g.len() + pos.state.as_ref().map_or(0, Vec::len) * 4 / 3 + 64;
                    if size > 0 && size + cost > SEED_FRAME_BUDGET {
                        new.append(&seed(std::mem::take(&mut batch)))?;
                        size = 0;
                    }
                    batch.push((
                        g.clone(),
                        entry::Position {
                            next: pos.next,
                            state: slice_of(pos.state.clone()),
                        },
                    ));
                    size += cost;
                }
                new.append(&seed(batch))?;
            }
            let mut updated = Stream::rebuilt(floor, s.groups.clone());
            for i in floor - s.base..s.count() {
                ctx.err()?;
                let entry = self.journal().read(s.location(i)).map_err(from_journal)?;
                let at = new.append(&entry)?;
                let Some(r) = &entry.record else {
                    return Err(Error::other("the journal entry at a record's location is not a record"));
                };
                updated.add_record_fields(&r.id, r.offset, at);
            }
            rebuilt.insert(p.clone(), updated);
        }
        fault("sync")?;
        crate::sync::sync_file(new.file.as_ref().expect("not installed yet"), &new.path).map_err(from_io)?;
        ctx.err()?;
        fault("rename")?;
        std::fs::rename(&new.path, &path).map_err(|e| from_io(crate::errors::renamed(&new.path, &path, e)))?;
        let file = new.file.take().expect("not installed yet");
        let old = self.journal_mut().replace(file, new.end);
        self.streams = rebuilt;
        self.signal();
        // The file before this one is closed now; the one just replaced stays open in its place.
        self.retired = None;
        // The replacement is installed. If its directory entry may not be durable the node cannot tell whether a
        // crash would bring the old journal back, so it stops acknowledging writes until it is reopened.
        let synced = File::open(&dir)
            .map_err(|e| from_io(crate::errors::named("open", &dir, e)))
            .and_then(|d| fault("dirsync").and_then(|()| crate::sync::sync_file(&d, &dir).map_err(from_io)));
        if let Err(e) = synced {
            self.retired = Some(old);
            return Err(self.stop(format!(
                "journal replaced but directory not synced; reopen required: {e}"
            )));
        }
        // The old file is unreachable now. Free its space but never leave it empty or unfenced: a stale 0.2.x
        // descriptor must read a header it rejects. Overwrite offset 0 with one complete fence frame, cut the
        // file to that frame and sync.
        let released = fault("truncate").and_then(|()| {
            let fence = Entry {
                fence: 1,
                ..Default::default()
            };
            let frame = encode_frame(&fence).map_err(from_journal)?;
            // The file that was replaced is still named by the journal's path, which it was opened by.
            old.write_all_at(&frame, 0)
                .map_err(|e| from_io(crate::errors::named("write", &path, e)))?;
            old.set_len(frame.len() as u64)
                .map_err(|e| from_io(crate::errors::named("truncate", &path, e)))?;
            crate::sync::sync_file(&old, &path).map_err(from_io)
        });
        self.retired = Some(old);
        if let Err(e) = released {
            return Err(self.stop(format!(
                "journal replaced but the old file could not be released; reopen required: {e}"
            )));
        }
        Ok(())
    }

    fn stop(&mut self, why: String) -> Error {
        self.journal_mut().stop_replaced(why.clone());
        Error::other(why)
    }
}

impl Inner {
    /// A partition's floor, its end and the position of its slowest group, or `None` for a partition the store
    /// knows nothing of. What Go reads from `lookupStream`.
    fn retention_view(&self, p: &Partition) -> Option<(i64, i64, Option<i64>)> {
        if let Some(log) = self.seg() {
            let state = log.state();
            let ps = state.part(state.pid(&p.key())?)?;
            return Some((ps.base, ps.next, ps.groups.values().map(|g| g.next).min()));
        }
        let s = self.streams.get(p)?;
        Some((s.base, s.base + s.count(), s.groups.values().map(|g| g.next).min()))
    }
}
