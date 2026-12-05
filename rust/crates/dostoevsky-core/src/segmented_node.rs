//! Mirrors `segmented_node.go`: the `RANGE` file, which names the first and last segment a store needs, the
//! checks for a first initialisation that was abandoned part of the way, and the node's half of a segmented
//! store: opening, publishing, committing, retention and reading a page.

use crate::batch::{Limits, Page};
use crate::entry::Checkpoint;
use crate::errors::named;
use crate::errors::{Error, Kind};
use crate::journal::{join, sync_path};
use crate::journal::{Journal, MAX_FRAME};
use crate::node::{
    bytes_of, closed, config_from_json, conflict, empty, expired, from_io, from_seg, invalid, journal_full, limit,
    not_owner, Context, Inner, Node, Partition, Record,
};
use crate::publish_batch::Publication;
use crate::seam;
use crate::seglayer::{
    corrupt, corrupt_log, open_seg_log, read_full_at, scan_segment_core, seg_name, seg_tmp_name, FrameReader,
    OwnedRecord, Result, SegError, SegLog, SEG_HEADER_SIZE,
};
use crate::sync::{sync_dir, SyncDirError};
use dostoevsky_format::checkpoint3::append_checkpoint3;
use dostoevsky_format::crc32c;
use dostoevsky_format::frame3::{
    append_commit3, append_record3, append_topic_def3, nanos_to_time, parse_record3, Commit3, Record3, TopicDef3,
    F3_RECORD,
};
use dostoevsky_format::gobind::Slice;
use dostoevsky_format::gojson::to_string_like_go;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::unix::fs::FileExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

/// What the format marker of a segmented store holds. Go's `segmentMarker`.
pub const SEGMENT_MARKER: &str = "DOSTOEVSKY-SEGMENTED-01\n";

/// The content of `RANGE`: the first and last segment IDs and a check. Go's `rangeBytes`.
pub fn range_bytes(first: u64, last: u64) -> [u8; 20] {
    let mut b = [0u8; 20];
    b[..8].copy_from_slice(&first.to_le_bytes());
    b[8..16].copy_from_slice(&last.to_le_bytes());
    let check = crc32c::checksum(&b[..16]);
    b[16..].copy_from_slice(&check.to_le_bytes());
    b
}

/// Up to 21 bytes of `RANGE`: one more than it should hold, so that a longer file shows.
pub fn read_segment_range(dir: &Path) -> io::Result<Vec<u8>> {
    let mut b = Vec::new();
    File::open(join(dir, "RANGE"))?.take(21).read_to_end(&mut b)?;
    Ok(b)
}

/// Checks `RANGE` and that the two segments it names are there. Go's `checkSegmentRange`.
pub fn check_segment_range(dir: &Path) -> Result<()> {
    let b = read_segment_range(dir)
        .map_err(|e| corrupt_log(format!("segment range: {}", named("open", &join(dir, "RANGE"), e))))?;
    if b.len() != 20 || crc32c::checksum(&b[..16]).to_le_bytes() != b[16..] {
        return Err(corrupt_log("invalid segment range"));
    }
    let first = u64::from_le_bytes(b[..8].try_into().expect("eight bytes"));
    let last = u64::from_le_bytes(b[8..16].try_into().expect("eight bytes"));
    if first == 0 || first > last {
        return Err(corrupt_log(""));
    }
    for id in [first, last] {
        let name = join(dir, seg_name(id));
        if let Err(e) = std::fs::metadata(&name) {
            return Err(SegError::Corrupt(crate::seglayer::CorruptLogError {
                segment: id,
                offset: 0,
                reason: format!("required segment unavailable: {}", named("stat", &name, e)),
            }));
        }
    }
    Ok(())
}

/// Writes `RANGE` again unless it already names `first` and the active segment. Go's `ensureSegmentRange`.
pub(crate) fn ensure_segment_range(log: &SegLog, first: u64) -> Result<()> {
    let active = log.active.as_ref().ok_or(SegError::NotStarted)?.id;
    if read_segment_range(&log.dir)? == range_bytes(first, active) {
        return Ok(());
    }
    write_segment_range(log, first)
}

/// Writes `RANGE` for `first` and the active segment: a temporary file, synced, then renamed over the old one,
/// with the point `range.publish` between the two, and the directory synced. Go's `writeSegmentRange`.
pub(crate) fn write_segment_range(log: &SegLog, first: u64) -> Result<()> {
    let active = log.active.as_ref().ok_or(SegError::NotStarted)?.id;
    write_range(&log.dir, first, active)
}

/// Writes `RANGE` in the segment directory `dir` for the segments `first` to `last`.
pub(crate) fn write_range(dir: &Path, first: u64, last: u64) -> Result<()> {
    // Each step's error names the step and the path, as the errors of Go's `os` package do.
    let tmp = join(dir, "RANGE.tmp");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)
        .map_err(|e| named("open", &tmp, e))?;
    // Go closes the staging file whatever the write and the sync gave, and a close that fails stops the
    // publication like either of them.
    let written = file
        .write_all(&range_bytes(first, last))
        .map_err(|e| named("write", &tmp, e))
        .and_then(|()| crate::sync::sync_file(&file, &tmp));
    crate::sync::closing(written, file, &tmp, false)?;
    seam::at("range.publish").map_err(SegError::Injected)?;
    let to = join(dir, "RANGE");
    std::fs::rename(&tmp, &to).map_err(|e| crate::errors::renamed(&tmp, &to, e))?;
    sync(dir)
}

pub(crate) fn sync(dir: &Path) -> Result<()> {
    sync_dir(dir).map_err(|e| match e {
        SyncDirError::Injected(e) => SegError::Injected(e),
        SyncDirError::Io(e) => SegError::Io(e),
    })
}

/// Whether `b`, the bytes of a format marker, is a beginning of the segment marker and not all of it, in a
/// directory that has a `segments` entry: the marker was being written when the process died. Go's
/// `partialMarker`.
pub fn partial_marker(dir: &Path, b: &[u8]) -> bool {
    if b.is_empty() || b.len() >= SEGMENT_MARKER.len() || b != &SEGMENT_MARKER.as_bytes()[..b.len()] {
        return false;
    }
    std::fs::symlink_metadata(join(dir, "segments")).is_ok()
}

/// Undoes a first initialisation that was abandoned: empties the marker, then removes the segment directory
/// `path` inside `dir`, syncing at each step so that a crash in the middle leaves a state this can undo again.
/// Go's `clearAbandonedInit`.
pub(crate) fn clear_abandoned_init(marker: &File, dir: &Path, path: &Path) -> Result<()> {
    // The marker is the journal file, opened by its joined path.
    let journal = join(dir, "journal.v1");
    marker.set_len(0).map_err(|e| named("truncate", &journal, e))?;
    crate::sync::sync_file(marker, &journal)?;
    match crate::journal::remove(&join(path, "RANGE")) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    sync(path)?;
    match crate::goos::remove_all(path) {
        // Go's RemoveAll does not mind a directory that is already gone.
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
        _ => {}
    }
    sync(&sync_path(dir))
}

/// Whether the segment directory `path` holds nothing but a first initialisation that never completed: at most
/// segment 1, `RANGE` and their temporary files, all regular files; a `RANGE` only together with segment 1 and
/// naming exactly it; and a segment 1 that is a whole start checkpoint of an empty state and nothing after it.
/// Go's `abandonedFirstInit`.
pub fn abandoned_first_init(path: &Path) -> Result<bool> {
    let (mut first, mut ranged) = (false, false);
    for entry in crate::goos::read_dir(path).map_err(io::Error::from)? {
        match entry.name.to_str() {
            Some(name) if name == seg_name(1) => first = true,
            Some("RANGE") => ranged = true,
            Some(name) if name == seg_tmp_name(1) || name == "RANGE.tmp" => {}
            _ => return Ok(false),
        }
        if !entry.is_regular(path)? {
            return Ok(false);
        }
    }
    if ranged {
        let named = read_segment_range(path)?;
        if !first || named != range_bytes(1, 1) {
            return Ok(false);
        }
    }
    if !first {
        return Ok(true);
    }
    let Ok((segment, state)) = scan_segment_core(path, 1, false, None, None) else {
        return Ok(false);
    };
    let size = std::fs::metadata(join(path, seg_name(1)))?.len() as i64;
    Ok(segment.end == segment.data_start && size == segment.end && state.partition_count() == 0)
}

// ----- the node's half -----

type NodeResult<T> = crate::errors::Result<T>;

/// Where a segment's tail is rolled over. Go's `segmentTarget`.
const SEGMENT_TARGET: i64 = 8 << 20;

/// What the format marker of a workflow store begins with. Go's `workflowMagic`.
pub(crate) const WORKFLOW_MAGIC: &[u8] = b"DOST-WORKFLOW-02\n";

/// The last byte position the sparse index can hold. A segment's tail is bounded by the rollover target, but its
/// start checkpoint holds every group's state and is not. Go's `segmentPosLimit`, which its tests lower.
pub(crate) static SEGMENT_POS_LIMIT: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(u32::MAX as i64);

fn bad_marker() -> Error {
    from_seg(corrupt_log("bad format marker"))
}

/// Go's `errWorkflowStore`, which matches `ErrSegmentedJournal`.
fn workflow_store() -> Error {
    Error::new(
        Kind::SegmentedJournal,
        "this is a workflow store: only the workflow package opens it, and there is no separate inspection tool",
    )
}

fn record_from(p: &Partition, r: OwnedRecord) -> Record {
    let mut value = Slice::default();
    value.set(r.value);
    Record {
        topic: p.topic.clone(),
        number: p.number,
        key: to_string_like_go(&r.key),
        value,
        id: to_string_like_go(&r.id),
        offset: r.offset as i64,
        time: nanos_to_time(r.time),
        zone: 0,
    }
}

/// Retires sealed segment `id` if nothing needs it any more: it is the oldest sealed segment, and every record in
/// it lies below its partition's retention floor. `RANGE` is moved past the segment and made durable first, then
/// the file is removed and the directory synced, and only then does the log forget the segment. Returns the bytes
/// the file held, or `None`, with every file in place, for a segment that may not go. One pass of the loop in
/// Go's `segmentRetain`, which removes only a contiguous prefix so that a missing segment still shows.
pub(crate) fn retire_segment(log: &mut SegLog, id: u64) -> Result<Option<i64>> {
    if log.ids.first() != Some(&id) {
        return Ok(None);
    }
    let x = log.sealed_index(id)?;
    for pid in x.partitions() {
        let Some(ps) = log.state.part(pid) else {
            // Go indexes its map of states with the ID and would stop the process here.
            return Err(corrupt_log(format!(
                "segment {id} holds records of partition id {pid}, which the log does not define"
            )));
        };
        if x.first(pid) + x.count(pid) > ps.base as u64 {
            return Ok(None);
        }
    }
    let path = join(&log.dir, seg_name(id));
    let size = std::fs::metadata(&path)?.len() as i64;
    if let Err(e) = write_segment_range(log, id + 1) {
        return Err(log.fail(e));
    }
    crate::journal::remove(&path)?;
    // Persist each prefix deletion before deleting its successor.
    if let Err(e) = sync(&log.dir) {
        return Err(log.fail(e));
    }
    log.retire(id);
    Ok(Some(size))
}

impl Inner {
    /// Decides whether the directory is a segmented store, and opens or creates it if so. Go's `openSegments`.
    pub(crate) fn open_segments(
        &mut self,
        j: &Journal,
        dir: &Path,
        raw: &[u8],
        requested: bool,
        workflow: bool,
    ) -> NodeResult<bool> {
        let mut b = [0u8; SEGMENT_MARKER.len()];
        let k = read_full_at(j.file(), &mut b, 0).map_err(from_io)?;
        let head = &b[..k];
        let mut marked = head == SEGMENT_MARKER.as_bytes();
        let partial = partial_marker(dir, head);
        if head.starts_with(WORKFLOW_MAGIC) {
            if !workflow {
                return Err(workflow_store());
            }
            marked = true;
        }
        let path = join(dir, "segments");
        if !marked && k != 0 && !partial {
            if k < SEGMENT_MARKER.len() && std::fs::metadata(&path).is_ok() {
                return Err(bad_marker());
            }
            if requested {
                return Err(Error::new(
                    Kind::Invalid,
                    "invalid argument: existing journal requires migration",
                ));
            }
            return Ok(false);
        }
        if !marked {
            match std::fs::symlink_metadata(&path) {
                Ok(info) => {
                    // The marker is written before the first append, so a first initialization that stopped
                    // short of it acknowledged nothing. Only its own leftovers are removed, and only from a real
                    // directory: through a link they could be another store's, which this lock does not cover.
                    let abandoned = requested && info.is_dir() && abandoned_first_init(&path).map_err(from_seg)?;
                    if !abandoned {
                        if partial {
                            return Err(bad_marker());
                        }
                        return Err(Error::other("unmarked segmented directory; refusing initialization"));
                    }
                    clear_abandoned_init(j.file(), dir, &path).map_err(from_seg)?;
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(from_io(e)),
            }
            if !requested {
                return Ok(false);
            }
        }
        if marked {
            check_segment_range(&path).map_err(from_seg)?;
        }
        let mut log = open_seg_log(&path).map_err(from_seg)?;
        if marked {
            let Some(active) = log.active.as_ref().map(|a| a.id) else {
                return Err(Error::other("segmented store has no active segment"));
            };
            let saved = config_from_json(log.state.config())?;
            if saved.node != self.cfg.node
                || saved.nodes.get().unwrap_or_default() != self.cfg.nodes.get().unwrap_or_default()
            {
                return Err(invalid());
            }
            let own: BTreeMap<&str, i64> = self
                .cfg
                .topics
                .iter()
                .flatten()
                .map(|(t, n)| (t.as_str(), *n))
                .collect();
            let saved_topics = saved.topics.as_deref().unwrap_or_default();
            if saved_topics
                .iter()
                .any(|(t, count)| own.get(t.as_str()).copied().unwrap_or(0) != *count)
            {
                return Err(invalid());
            }
            if saved_topics.len() != own.len() {
                log.state.set_config(raw);
                let id = active + 1;
                let cp = log.state.snapshot(id, id);
                log.roll(&cp).map_err(from_seg)?;
            }
            let first = log
                .ids
                .first()
                .copied()
                .unwrap_or(log.active.as_ref().expect("checked above").id);
            ensure_segment_range(&log, first).map_err(from_seg)?;
        } else {
            log.state.set_config(raw);
            let cp = log.state.snapshot(1, 1);
            log.start(&cp).map_err(from_seg)?;
            write_segment_range(&log, 1).map_err(from_seg)?;
            sync(&sync_path(dir)).map_err(from_seg)?;
            let journal = join(dir, "journal.v1");
            j.file()
                .write_all_at(SEGMENT_MARKER.as_bytes(), 0)
                .map_err(|e| from_io(named("write", &journal, e)))?;
            crate::sync::sync_file(j.file(), &journal).map_err(from_io)?;
        }
        let active = log.active.as_ref().expect("a store that opened has an active segment");
        log.bytes = active.end;
        if active.torn.bytes > 0 {
            self.truncated = active.torn;
        }
        for id in log.ids.clone() {
            log.bytes += std::fs::metadata(join(&path, seg_name(id))).map_err(from_io)?.len() as i64;
        }
        log.enable_id_filters();
        self.segments = Some(std::sync::Mutex::new(log));
        self.roll_bytes = SEGMENT_TARGET;
        Ok(true)
    }

    /// Go's `segmentRecord`.
    pub(crate) fn segment_record(log: &mut SegLog, p: &Partition, offset: i64) -> NodeResult<Record> {
        let pid = log.state.pid(&p.key()).unwrap_or(0);
        let r = log.read_record(pid, offset as u64).map_err(from_seg)?;
        Ok(record_from(p, r))
    }

    /// The record already stored under a message ID in the partition, if one is. Go's `segmentPrior`.
    fn segment_prior(log: &mut SegLog, p: &Partition, id: &str) -> NodeResult<Option<Record>> {
        let Some(pid) = log.state.pid(&p.key()) else {
            return Ok(None);
        };
        let base = log.state.part(pid).map_or(0, |ps| ps.base) as u64;
        let window = log.ids.len();
        let (mut found, mut read_err) = (None, None);
        let searched = log.find_ids(pid, id.as_bytes(), window, &mut |segment, off, index, reader| {
            if off < base {
                return false;
            }
            let Some(pos) = index.find(pid, off) else {
                read_err = Some(corrupt_log(""));
                return true;
            };
            match reader.read(segment, pos, pid, off) {
                Err(e) => {
                    read_err = Some(e);
                    true
                }
                Ok(rec) if rec.id == id.as_bytes() => {
                    found = Some(record_from(p, rec));
                    true
                }
                Ok(_) => false,
            }
        });
        // Go's errors.Join: the first error's kinds decide, and the texts stand on two lines.
        match (searched.err().map(from_seg), read_err.map(from_seg)) {
            (None, None) => Ok(found),
            (Some(e), None) | (None, Some(e)) => Err(e),
            (Some(a), Some(b)) => {
                let mut joined = Error::other(format!("{}\n{}", a.message(), b.message()));
                for kind in Kind::ALL {
                    if a.is(kind) || b.is(kind) {
                        joined = joined.also(kind);
                    }
                }
                Err(joined)
            }
        }
    }

    /// Go's `segmentRoll`.
    pub(crate) fn segment_roll(log: &mut SegLog, cp: &dostoevsky_format::checkpoint3::Checkpoint3) -> NodeResult<()> {
        log.roll(cp).map_err(from_seg)?;
        let first = log.ids[0];
        if let Err(e) = write_segment_range(log, first) {
            return Err(from_seg(log.fail(e)));
        }
        log.bytes += log.active.as_ref().expect("a rolled log has an active segment").end;
        Ok(())
    }

    /// Appends frames, rolling first when the active tail is full. `indexed` says the frames hold records, whose
    /// positions the sparse index must be able to store. Go's `segmentAppend`.
    pub(crate) fn segment_append(
        &self,
        log: &mut SegLog,
        frames: &[u8],
        ceiling: i64,
        indexed: bool,
    ) -> NodeResult<()> {
        log.check_failed().map_err(from_seg)?;
        let active = log.active.as_ref().expect("an open store has an active segment");
        // A catalog checkpoint may exceed the segment target. Count only the appended tail.
        if active.end - active.data_start >= self.roll_bytes {
            let id = active.id + 1;
            let cp = log.state.snapshot(id, id);
            if ceiling > 0 {
                let mut encoded = Vec::new();
                append_checkpoint3(&mut encoded, &cp).map_err(|e| from_seg(SegError::Checkpoint(e)))?;
                if (encoded.len() + SEG_HEADER_SIZE + frames.len()) as i64 > ceiling - log.bytes {
                    return Err(journal_full());
                }
            }
            Self::segment_roll(log, &cp)?;
        }
        if ceiling > 0 && frames.len() as i64 > ceiling - log.bytes {
            return Err(journal_full());
        }
        // Refused before anything is written: a record past the limit would be acknowledged and then looked up
        // at a truncated position.
        let end = log.active.as_ref().expect("checked above").end;
        if indexed && frames.len() as i64 > SEGMENT_POS_LIMIT.load(std::sync::atomic::Ordering::Relaxed) - end {
            return Err(Error::new(
                Kind::Limit,
                "size limit exceeded: the segment's checkpoint leaves no indexable room for records; reduce consumer \
                 group state",
            ));
        }
        log.append(frames).map_err(from_seg)?;
        log.bytes += frames.len() as i64;
        Ok(())
    }

    /// Go's `segmentBatch`.
    pub(crate) fn segment_batch(
        &mut self,
        log: &mut SegLog,
        ctx: &Context,
        items: &[Publication],
    ) -> NodeResult<Vec<Record>> {
        log.check_failed().map_err(from_seg)?;
        let mut seen: HashMap<(Partition, String), usize> = HashMap::new();
        // Each record written: its place in `out`, where its frame starts in the buffer, its partition ID.
        let mut steps: Vec<(usize, usize, u32)> = Vec::new();
        let mut pids: BTreeMap<Partition, u32> = BTreeMap::new();
        let mut counts: BTreeMap<Partition, i64> = BTreeMap::new();
        let mut next_pid = log.state.next_pid();
        let mut out: Vec<Record> = vec![Record::default(); items.len()];
        let mut times: Vec<i64> = vec![0; items.len()];
        let mut buf = std::mem::take(&mut log.publish_buf);
        buf.clear();
        let mut input_bytes = 0usize;
        let frame = |e| from_seg(SegError::Frame(e));
        for (i, item) in items.iter().enumerate() {
            ctx.err()?;
            let m = &item.message;
            let value = m.value.as_deref().unwrap_or_default();
            input_bytes += value.len() + m.key.len() + m.id.len() + item.topic.len();
            if input_bytes > MAX_FRAME {
                return Err(limit());
            }
            if value.len() > crate::node::MAX_VALUE || m.key.len() > 4096 || m.id.len() > 256 {
                return Err(limit());
            }
            let p = self.partition(&item.topic, &m.key)?;
            if self.owner(&p)? != self.cfg.node {
                return Err(not_owner());
            }
            if !m.id.is_empty() {
                let key = (p.clone(), m.id.clone());
                let prior = match seen.get(&key) {
                    Some(j) => Some(out[*j].clone()),
                    None => Self::segment_prior(log, &p, &m.id)?,
                };
                if let Some(prior) = prior {
                    if prior.key != m.key || bytes_of(&prior.value) != value {
                        return Err(conflict());
                    }
                    out[i] = prior;
                    continue;
                }
                if items.len() > 1 {
                    seen.insert(key, i);
                }
            }
            let mut base = 0;
            let pid = match (log.state.pid(&p.key()), pids.get(&p)) {
                (Some(pid), _) => {
                    base = log.state.part(pid).map_or(0, |ps| ps.next);
                    pid
                }
                (None, Some(pid)) => *pid,
                (None, None) => {
                    if next_pid == u32::MAX {
                        return Err(limit());
                    }
                    let pid = next_pid;
                    next_pid += 1;
                    pids.insert(p.clone(), pid);
                    let def = TopicDef3 {
                        partition: pid,
                        number: p.number as u32,
                        topic: p.topic.as_bytes(),
                    };
                    append_topic_def3(&mut buf, &def).map_err(frame)?;
                    pid
                }
            };
            let count = counts.entry(p.clone()).or_default();
            let now = seam::now_nanos();
            let r = crate::node::record_of(&p, m.clone(), base + *count, nanos_to_time(now));
            *count += 1;
            steps.push((i, buf.len(), pid));
            let rec = Record3 {
                partition: pid,
                offset: r.offset as u64,
                time: now,
                key: m.key.as_bytes(),
                id: m.id.as_bytes(),
                value,
            };
            (out[i], times[i]) = (r, now);
            append_record3(&mut buf, &rec).map_err(frame)?;
            if buf.len() > MAX_FRAME {
                return Err(limit());
            }
        }
        if buf.is_empty() {
            return Ok(out);
        }
        self.segment_append(log, &buf, self.max_bytes, true)?;
        for (p, pid) in &pids {
            if let Err(e) = log.state.define(*pid, p.key()) {
                return Err(from_seg(log.fail(SegError::Log(e))));
            }
        }
        let start = log.active.as_ref().expect("checked by the append").end - buf.len() as i64;
        for (i, at, pid) in &steps {
            let r = &out[*i];
            if let Some(ps) = log.state.part_mut(*pid) {
                ps.next += 1;
            }
            let seen = Record3 {
                partition: *pid,
                offset: r.offset as u64,
                time: times[*i],
                id: r.id.as_bytes(),
                ..Default::default()
            };
            log.observe(&seen, start + *at as i64);
        }
        self.signal();
        // Large bursts use transient storage. Keep a small working buffer only.
        if buf.capacity() <= 64 << 10 {
            buf.clear();
            log.publish_buf = buf;
        }
        Ok(out)
    }

    /// Go's `segmentCommit`.
    pub(crate) fn segment_commit(&mut self, log: &mut SegLog, c: &Checkpoint) -> NodeResult<()> {
        let p = Partition::new(&c.topic, c.number);
        let pid = log.state.pid(&p.key()).unwrap_or(0);
        let cmd = Commit3 {
            partition: pid,
            group: c.group.as_bytes(),
            next: c.next as u64,
            expected: c.expected.map(|e| e as u64),
            state: bytes_of(&c.state),
        };
        let mut frame = Vec::new();
        append_commit3(&mut frame, &cmd).map_err(|e| from_seg(SegError::Frame(e)))?;
        self.segment_append(log, &frame, self.commit_ceiling(), false)?;
        if let Err(e) = log.state.apply_commit(&cmd) {
            return Err(from_seg(log.fail(SegError::Log(e))));
        }
        Ok(())
    }

    /// Go's `segmentRetain`.
    pub(crate) fn segment_retain(&mut self, log: &mut SegLog, floors: &BTreeMap<Partition, i64>) -> NodeResult<()> {
        log.check_failed().map_err(from_seg)?;
        let changed = floors.iter().any(|(p, f)| Self::bounds_in(log, p).0 != *f);
        if !changed && log.ids.is_empty() {
            return Ok(());
        }
        let wanted: BTreeMap<u32, i64> = floors
            .iter()
            .filter_map(|(p, f)| Some((log.state.pid(&p.key())?, *f)))
            .collect();
        if changed {
            let id = log.active.as_ref().expect("an open store has an active segment").id + 1;
            let mut cp = log.state.snapshot(id, id);
            for part in &mut cp.partitions {
                if let Some(f) = wanted.get(&part.partition) {
                    part.base = *f as u64;
                }
            }
            Self::segment_roll(log, &cp)?;
        }
        for (pid, f) in &wanted {
            if let Some(ps) = log.state.part_mut(*pid) {
                ps.base = *f;
            }
        }
        self.signal();
        // Removing only a contiguous prefix preserves the missing-segment corruption check.
        while let Some(old) = log.ids.first().copied() {
            match retire_segment(log, old).map_err(from_seg)? {
                Some(size) => log.bytes -= size,
                None => break,
            }
        }
        Ok(())
    }

    /// Scans forward from a sparse index entry. The caller holds the node's lock for reading. Go's
    /// `readSegmentPage`.
    pub(crate) fn read_segment_page(
        &self,
        log: &mut SegLog,
        ctx: &Context,
        p: &Partition,
        start: i64,
        mut lim: Limits,
    ) -> NodeResult<Page> {
        let mut page = Page {
            records: Vec::new(),
            next: start,
        };
        if start < 0 {
            return Err(invalid());
        }
        if self.owner(p)? != self.cfg.node {
            return Err(not_owner());
        }
        let (base, next) = Self::bounds_in(log, p);
        if start >= next {
            return Err(empty());
        }
        if start < base {
            return Err(expired());
        }
        let pid = log.state.pid(&p.key()).unwrap_or(0);
        while page.next < next && (page.records.len() as i64) < lim.records {
            ctx.err()?;
            let (id, mut pos) = log.locate(pid, page.next as u64).map_err(from_seg)?;
            let next_before = page.next;
            let active = log.active.as_ref().expect("an open store has an active segment");
            let sealed;
            let (file, size) = if id == active.id {
                (active.file(), active.end)
            } else {
                sealed = std::fs::File::open(join(&log.dir, seg_name(id))).map_err(from_io)?;
                let size = sealed.metadata().map_err(from_io)?.len() as i64;
                (&sealed, size)
            };
            let mut reader = FrameReader::new(file, size, 64 << 10);
            let mut done = false;
            while pos < size {
                ctx.err()?;
                let (typ, body, k) = match reader.next(pos) {
                    Ok(frame) => frame,
                    Err(e) => return Err(from_seg(corrupt::<()>(id, pos, e).unwrap_err())),
                };
                pos += k as i64;
                if typ != F3_RECORD {
                    continue;
                }
                let r = parse_record3(&reader.buf[body]).map_err(|e| from_seg(SegError::Frame(e)))?;
                if r.partition != pid || r.offset < page.next as u64 {
                    continue;
                }
                if r.offset != page.next as u64 {
                    let missing = format!("missing offset {}", page.next);
                    return Err(from_seg(corrupt::<()>(id, pos, missing).unwrap_err()));
                }
                let cost = (r.key.len() + r.id.len() + r.value.len()) as i64;
                if cost > lim.bytes {
                    if page.records.is_empty() {
                        return Err(limit());
                    }
                    done = true;
                    break;
                }
                lim.bytes -= cost;
                let owned = OwnedRecord {
                    partition: pid,
                    offset: r.offset,
                    time: r.time,
                    key: r.key.to_vec(),
                    id: r.id.to_vec(),
                    value: r.value.to_vec(),
                };
                page.records.push(record_from(p, owned));
                page.next += 1;
                if page.records.len() as i64 == lim.records {
                    done = true;
                    break;
                }
            }
            if done {
                break;
            }
            if next_before == page.next {
                let missing = format!("missing offset {}", page.next);
                return Err(from_seg(corrupt::<()>(id, pos, missing).unwrap_err()));
            }
        }
        Ok(page)
    }
}

impl Node {
    /// Turns on admission by frequency for the cache of sealed indexes. Call after opening a segmented node.
    /// False on legacy storage. Cache policy belongs to the process and has no effect on durable state. Go's
    /// `EnableIndexAdmission` (`admission.go`).
    pub fn enable_index_admission(&self) -> bool {
        match self.read_lock().seg() {
            Some(mut log) => {
                log.enable_index_admission();
                true
            }
            None => false,
        }
    }

    /// Verifies the ID filters of the sealed segments and builds any that are missing. Use it before admitting
    /// traffic to move first-use work off the publish path. It takes the writer lock for the operation.
    /// Cancellation takes effect between segments. Go's `PrepareIDFilters` (`idfilter.go`).
    pub fn prepare_id_filters(&self, ctx: &Context) -> NodeResult<()> {
        let mut n = self.write_lock();
        if n.closed {
            return Err(closed());
        }
        if n.segments.is_none() {
            return Err(invalid());
        }
        n.with_log(|_, log| {
            let mut ended = Ok(());
            log.prepare_id_filters(&mut || {
                ended = ctx.err();
                ended.is_ok()
            })
            .map_err(from_seg)?;
            ended
        })
    }
}
