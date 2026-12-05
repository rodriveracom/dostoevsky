//! Mirrors `workflow_log.go`: the append-only store of one partition that the workflow package writes its
//! transitions to. Row 9 of the port.
//!
//! The store is a segmented one whose `journal.v1` holds a witness in place of the format marker: the store's
//! identity, the segment and the position the last acknowledged write ended at, and a digest of every byte before
//! that. The witness is replaced by rename after each write, while `journal.lock` stays held. Opening checks the
//! digest before anything may be cut off, and then cuts off whatever lies past the witness.

use crate::errors::named;
use crate::errors::Result;
use crate::journal::open_journal;
use crate::journal::{join, sync_path};
use crate::node::{
    closed, config_from_json, config_json, from_io, from_journal, from_seg, invalid, Config, Context, Inner, Node,
    Partition, Record,
};
use crate::publish_batch::Publication;
use crate::seam;
use crate::seglayer::{
    corrupt, corrupt_log, parse_seg_name, read_full_at, scan_segment_core, seg_name, SegError, SEG_HEADER_SIZE,
};
use crate::segmented_node::{
    check_segment_range, partial_marker, range_bytes, read_segment_range, sync, write_range, SEGMENT_MARKER,
    WORKFLOW_MAGIC,
};
use crate::{batch::Limits, batch::Page};
use dostoevsky_format::gobind::Slice;
use dostoevsky_format::sha256::{self, Hasher};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::sync::{Arc, Mutex};

type Sealed<T> = std::result::Result<T, SegError>;

/// The length of the witness: the magic, the identity, the segment, the end, the digest, and a digest of those.
const WITNESS_SIZE: usize = WORKFLOW_MAGIC.len() + 16 + 8 + 8 + 32 + 32;

/// What the witness says. Go's `workflowBoundary`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Boundary {
    generation: [u8; 16],
    segment: u64,
    end: i64,
    digest: [u8; 32],
}

impl Boundary {
    fn encode(&self) -> Vec<u8> {
        let mut b = WORKFLOW_MAGIC.to_vec();
        b.extend_from_slice(&self.generation);
        b.extend_from_slice(&self.segment.to_le_bytes());
        b.extend_from_slice(&(self.end as u64).to_le_bytes());
        b.extend_from_slice(&self.digest);
        let sum = sha256::digest(&b);
        b.extend_from_slice(&sum);
        b
    }

    /// Go's `decodeBoundary`.
    fn decode(b: &[u8]) -> Sealed<Boundary> {
        if b.len() != WITNESS_SIZE || !b.starts_with(WORKFLOW_MAGIC) {
            return Err(corrupt_log(""));
        }
        let end = b.len() - 32;
        if sha256::digest(&b[..end]) != b[end..] {
            return Err(corrupt_log(""));
        }
        let p = &b[WORKFLOW_MAGIC.len()..];
        let w = Boundary {
            generation: p[..16].try_into().expect("sixteen bytes"),
            segment: u64::from_le_bytes(p[16..24].try_into().expect("eight bytes")),
            end: u64::from_le_bytes(p[24..32].try_into().expect("eight bytes")) as i64,
            digest: p[32..64].try_into().expect("thirty-two bytes"),
        };
        if w.segment == 0 || w.end < SEG_HEADER_SIZE as i64 {
            return Err(corrupt_log(""));
        }
        Ok(w)
    }
}

/// How a new witness is made durable: the store's directory and the witness's bytes. Go's `persist`, which its
/// tests replace.
type Persist = Box<dyn Fn(&Path, &[u8]) -> Sealed<()> + Send + Sync>;

/// The witness as it stands and the digest that runs on from it. The node's lock, held for writing, guards it;
/// the mutex is there because a reader may hold the same log.
struct Seal {
    w: Boundary,
    digest: Hasher,
    persist: Persist,
}

/// The append-only, single-partition storage used by the workflow package. It has no retention and none of the
/// node's general write methods. Go's `WorkflowLog`.
pub struct WorkflowLog {
    n: Arc<Node>,
    seal: Mutex<Seal>,
}

impl std::fmt::Debug for WorkflowLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WorkflowLog")
    }
}

fn publish_witness(dir: &Path, data: &[u8]) -> Sealed<()> {
    replace_workflow_metadata(dir, "journal.v1", data)
}

/// Writes `data` to a temporary file, syncs it, renames it to `name` in `dir`, and syncs the directory. Go's
/// `replaceWorkflowMetadata`.
fn replace_workflow_metadata(dir: &Path, name: &str, data: &[u8]) -> Sealed<()> {
    let tmp = join(dir, format!(".{name}.workflow-tmp"));
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)
        .map_err(|e| named("open", &tmp, e))?;
    let written = f
        .write_all(data)
        .map_err(|e| named("write", &tmp, e))
        .and_then(|()| crate::sync::sync_file(&f, &tmp));
    crate::sync::closing(written, f, &tmp, true)?;
    let to = join(dir, name);
    std::fs::rename(&tmp, &to).map_err(|e| crate::errors::renamed(&tmp, &to, e))?;
    sync(&sync_path(dir))
}

/// Up to seventeen bytes of `WORKFLOW-ID`: one more than it should hold. Go's `readWorkflowID`.
fn read_workflow_id(dir: &Path) -> io::Result<Vec<u8>> {
    let path = join(dir, "WORKFLOW-ID");
    let mut b = Vec::new();
    File::open(&path)
        .map_err(|e| named("open", &path, e))?
        .take(17)
        .read_to_end(&mut b)
        .map_err(|e| named("read", &path, e))?;
    Ok(b)
}

/// The names in the segment directory `path`, in the order Go's `os.ReadDir` gives them.
fn names_in(path: &Path) -> Sealed<Vec<std::ffi::OsString>> {
    let listed = crate::goos::read_dir(path).map_err(|e| match e {
        crate::goos::ListError::Open(e) => named("open", path, e),
        crate::goos::ListError::Read(e) => named("readdir", path, e),
    })?;
    Ok(listed.into_iter().map(|entry| entry.name).collect())
}

/// Checks a store that has no witness yet without writing to it: `RANGE` must begin at the first segment, and
/// every segment there must scan. Go's `verifyLegacyWorkflow`.
fn verify_legacy_workflow(path: &Path) -> Sealed<()> {
    check_segment_range(path)?;
    let b = read_segment_range(path).map_err(|e| named("open", &join(path, "RANGE"), e))?;
    if u64::from_le_bytes(b[..8].try_into().expect("a checked range")) != 1 {
        return Err(corrupt_log(""));
    }
    // Verify even a newly published successor that RANGE has not yet named.
    for name in names_in(path)? {
        if let Some(id) = name.to_str().and_then(parse_seg_name) {
            scan_segment_core(path, id, false, None, None)?;
        }
    }
    Ok(())
}

impl Seal {
    /// Adds the bytes `from` to `end` of segment `id` to the digest, `end` below zero meaning the file's size.
    /// A segment hashed from its start is preceded by its number. Go's `hashBytes`.
    fn hash_bytes(&mut self, path: &Path, id: u64, mut from: i64, mut end: i64) -> Sealed<()> {
        let name = join(path, seg_name(id));
        let f = File::open(&name).map_err(|e| named("open", &name, e))?;
        let size = f.metadata().map_err(|e| named("stat", &name, e))?.len() as i64;
        if end < 0 {
            end = size;
        }
        if from < 0 || from > end || end > size {
            return corrupt(id, end, "committed bytes missing");
        }
        if from == 0 {
            self.digest.write(&id.to_le_bytes());
        }
        let mut scratch = vec![0u8; 32 << 10];
        while from < end {
            let b = &mut scratch[..(end - from).min(32 << 10) as usize];
            f.read_exact_at(b, from as u64).map_err(|e| named("read", &name, e))?;
            self.digest.write(b);
            from += b.len() as i64;
        }
        Ok(())
    }

    /// Checks the store against its witness, then removes what lies past it: a successor segment that a roll had
    /// begun, and bytes after the witnessed end. Go's `verifyAndRecover`.
    fn verify_and_recover(&mut self, path: &Path) -> Sealed<()> {
        let w = self.w;
        // RANGE itself is published atomically. During a roll it can name one successor before the witness moves.
        // Only one group can be in progress.
        let b = read_segment_range(path).map_err(|e| named("open", &join(path, "RANGE"), e))?;
        if b.len() != 20 {
            return Err(corrupt_log(""));
        }
        let last = u64::from_le_bytes(b[8..16].try_into().expect("eight bytes"));
        if b != range_bytes(1, last) || last < w.segment || last - w.segment > 1 {
            return Err(corrupt_log(""));
        }
        for name in names_in(path)? {
            if let Some(id) = name.to_str().and_then(parse_seg_name) {
                if id > w.segment && id - w.segment > 1 {
                    return Err(corrupt_log(""));
                }
            }
        }
        for id in 1..=w.segment {
            let end = if id == w.segment { w.end } else { -1 };
            self.hash_bytes(path, id, 0, end)?;
        }
        if self.digest.sum() != w.digest {
            return corrupt(w.segment, w.end, "workflow committed prefix digest mismatch");
        }
        // Reconciliation is restartable: narrow RANGE before removing its former endpoint.
        if last != w.segment {
            write_range(path, 1, w.segment)?;
        }
        let mut dirty = false;
        let next = w.segment.wrapping_add(1);
        for name in [
            seg_name(next),
            format!("seg-{next:016x}.idx"),
            format!("seg-{next:016x}.bloom"),
        ] {
            let name = join(path, name);
            match crate::journal::remove(&name) {
                Ok(()) => dirty = true,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        let filename = join(path, seg_name(w.segment));
        let size = std::fs::metadata(&filename)
            .map_err(|e| named("stat", &filename, e))?
            .len() as i64;
        if size > w.end {
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&filename)
                .map_err(|e| named("open", &filename, e))?;
            let cut = f
                .set_len(w.end as u64)
                .map_err(|e| named("truncate", &filename, e))
                .and_then(|()| crate::sync::sync_file(&f, &filename));
            crate::sync::closing(cut, f, &filename, true)?;
        }
        if dirty {
            return sync(path);
        }
        Ok(())
    }

    /// Moves the witness to the end of the log: hashes what was written since, and makes the new witness
    /// durable. The witness in memory moves only if that succeeds. Go's `seal`.
    fn seal(&mut self, n: &Inner) -> Sealed<()> {
        let (dir, active, active_end) = {
            let log = n.seg().expect("a workflow store is segmented");
            let active = log.active.as_ref().ok_or(SegError::NotStarted)?;
            (log.dir.clone(), active.id, active.end)
        };
        let mut w = self.w;
        for id in w.segment.max(1)..=active {
            let from = if id == w.segment { w.end } else { 0 };
            let end = if id == active { active_end } else { -1 };
            self.hash_bytes(&dir, id, from, end)?;
        }
        w.segment = active;
        w.end = active_end;
        w.digest = self.digest.sum();
        let store = crate::journal::dir_of(&dir);
        (self.persist)(&store, &w.encode())?;
        self.w = w;
        Ok(())
    }
}

/// What the caller of `open_replaying` runs on the log before a store from before the witness is converted.
pub type Replay<'a> = dyn FnMut(&WorkflowLog) -> Result<()> + 'a;

impl WorkflowLog {
    /// Verifies an existing witness before permitting any tail repair. A store from before the witness is
    /// adopted only after a read-only scan of its frames. Go's `OpenWorkflowLog`.
    pub fn open(dir: &Path) -> Result<WorkflowLog> {
        WorkflowLog::open_replaying(dir, None)
    }

    /// `open` with the caller's replay, which runs before a store from before the witness is converted: if the
    /// replay returns an error, the older format is left as it was. The replay may read the log and must not
    /// publish to it. Go's `OpenWorkflowLogReplaying`.
    pub fn open_replaying(dir: &Path, replay: Option<&mut Replay<'_>>) -> Result<WorkflowLog> {
        let j = open_journal(dir).map_err(from_journal)?;
        let mut nodes = Slice::default();
        nodes.set(vec!["workflow".to_string()]);
        let cfg = Config {
            node: "workflow".into(),
            nodes,
            topics: Some(vec![("transitions".to_string(), 1)]),
        };
        let raw = config_json(&cfg)?;
        let mut n = Inner::bare(config_from_json(&raw)?);
        let mut seal = Seal {
            w: Boundary::default(),
            digest: Hasher::new(),
            persist: Box::new(publish_witness),
        };
        let mut data = vec![0u8; WITNESS_SIZE + 1];
        let k = read_full_at(j.file(), &mut data, 0).map_err(from_io)?;
        data.truncate(k);
        if partial_marker(dir, &data) {
            // A torn first write of the marker; opening the segments decides what may be removed.
            data.clear();
        }
        let witnessed = data.starts_with(WORKFLOW_MAGIC);
        let path = join(dir, "segments");
        let identity = match read_workflow_id(dir) {
            Ok(identity) => Some(identity),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(from_io(e)),
        };
        if identity.as_ref().is_some_and(|id| id.len() != 16 || data.is_empty()) {
            return Err(from_seg(corrupt_log("")));
        }
        if witnessed {
            seal.w = Boundary::decode(&data).map_err(from_seg)?;
            if identity.as_deref() != Some(&seal.w.generation[..]) {
                return Err(from_seg(corrupt_log("")));
            }
            seal.digest.write(&seal.w.generation);
            seal.verify_and_recover(&path).map_err(from_seg)?;
        } else {
            if !data.is_empty() {
                if data != SEGMENT_MARKER.as_bytes() {
                    return Err(from_seg(corrupt_log("")));
                }
                verify_legacy_workflow(&path).map_err(from_seg)?;
            }
            match &identity {
                Some(identity) => seal.w.generation.copy_from_slice(identity),
                None => seam::random_bytes(&mut seal.w.generation).map_err(from_io)?,
            }
            seal.digest.write(&seal.w.generation);
        }
        n.open_segments(&j, dir, &raw, true, true)?;
        n.j = Some(j);
        let l = WorkflowLog {
            n: Node::over(n),
            seal: Mutex::new(seal),
        };
        if let Some(replay) = replay {
            replay(&l)?;
        }
        if !witnessed {
            let n = l.n.write_lock();
            let mut seal = l.seal.lock().unwrap_or_else(|e| e.into_inner());
            if identity.is_none() {
                replace_workflow_metadata(dir, "WORKFLOW-ID", &seal.w.generation).map_err(from_seg)?;
            }
            seal.seal(&n).map_err(from_seg)?;
        }
        Ok(l)
    }

    /// Appends the items as one write and moves the witness past them before it answers. A failure after the
    /// append began stops the log: what the store holds is then decided when it is next opened. Go's
    /// `PublishBatch`.
    pub fn publish_batch(&self, ctx: &Context, items: &[Publication]) -> Result<Vec<Record>> {
        let mut n = self.n.write_lock();
        if items.is_empty() || items.len() > 1024 {
            return Err(invalid());
        }
        if n.closed {
            return Err(closed());
        }
        let stop = |n: &Inner, e: SegError| from_seg(n.seg().expect("a workflow store is segmented").fail(e));
        n.seg()
            .expect("a workflow store is segmented")
            .check_failed()
            .map_err(from_seg)?;
        ctx.err()?;
        if let Err(e) = seam::at("workflow.before_append") {
            return Err(stop(&n, SegError::Injected(e)));
        }
        let records = n.publish_batch_locked(ctx, items)?;
        let mut done = seam::at("workflow.after_segment_sync_before_witness").map_err(SegError::Injected);
        if done.is_ok() {
            done = self.seal.lock().unwrap_or_else(|e| e.into_inner()).seal(&n);
        }
        if done.is_ok() {
            done = seam::at("workflow.after_witness_before_reply").map_err(SegError::Injected);
        }
        match done {
            Ok(()) => Ok(records),
            Err(e) => Err(stop(&n, e)),
        }
    }

    /// Reads durable workflow records for replay. Only immediate reads are supported. Go's `ReadBatch`.
    pub fn read_batch(&self, ctx: &Context, p: &Partition, off: i64, limits: Limits, wait: bool) -> Result<Page> {
        if wait || limits.records < 1 || limits.bytes < 1 {
            return Err(invalid());
        }
        let n = self.n.read_lock();
        if n.closed {
            return Err(closed());
        }
        let mut log = n.seg().expect("a workflow store is segmented");
        log.check_failed().map_err(from_seg)?;
        ctx.err()?;
        Inner::read_segment_page(&n, &mut log, ctx, p, off, limits)
    }

    /// Go's `Close`.
    pub fn close(&self) -> Result<()> {
        self.n.close()
    }
}

#[cfg(test)]
#[path = "workflow_log_tests.rs"]
mod tests;
