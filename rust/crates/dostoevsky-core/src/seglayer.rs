//! Mirrors `seglayer.go`, with the parts of `idfilter.go` and `admission.go` that act on it: the segmented store's
//! files. A log is a directory of segments `seg-<16 hex digits>.log`, numbered from 1 without gaps. Each begins
//! with a 16-byte header and a checkpoint, so each can be read on its own. The highest is the active one and is
//! appended to; the others are sealed and never change. Beside a sealed segment lie two hints that can always be
//! rebuilt from it: its index (`.idx`) and the filter of its message IDs (`.bloom`).
//!
//! Three things are shaped differently from Go, and none changes what is written or answered:
//! - Go reaches the file system through an interface (`fsys`) that its tests replace to make writes fail. Here the
//!   calls are the standard library's, and the named points (`segment.write`, `segment.sync`,
//!   `workflow.mid_append`) are where a test makes them fail.
//! - Go guards the list of sealed segments, the index cache and the pins with a mutex, and loads cold indexes
//!   under a second one. Here the log is one value with exclusive access; the node that owns it supplies the
//!   locking.
//! - Go writes a sealed segment's index file in the background when the engine asks for that (`sealAsync`) and
//!   waits for it on close. Here it is written before `roll` returns, as Go does with `sealAsync` off.

use crate::admission::IndexFrequency;
use crate::errors::{named, renamed};
use crate::journal::join;
use crate::journal::Truncation;
use crate::logstate::{LogError, LogState};
use crate::replay::{Applied, ReplayError, Replayer};
use crate::seam;
use crate::sync::{sync_file, sync_journal_data};
use dostoevsky_format::checkpoint3::{append_checkpoint3, Checkpoint3, CheckpointError, F3_CP_BEGIN};
use dostoevsky_format::crc32c;
use dostoevsky_format::frame3::{
    parse_record3, read_frame3, Frame3Error, Record3, F3_RECORD, FRAME3_HEADER, FRAME3_MAX,
};
use dostoevsky_format::idfilter::{
    filter_name, make_id_filter, mix_filter_hash, IdFilter, FILTER_CACHE_BYTES, MAX_FILTER_BYTES,
};
use dostoevsky_format::segindex::{decode_seg_index, encode_seg_index, id_hash, idx_name, IdxFooterInfo, SegIndex};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::io;
use std::ops::Range;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

pub const SEG_HEADER_SIZE: usize = 16;
pub const SEG_SIGNATURE: &[u8; 8] = b"DOST0003";
pub const SEG_VERSION: u16 = 3;
/// How many sealed segments' indexes the cache holds at most.
pub const IDX_CACHE_SIZE: usize = 32;
/// The bytes of ID tables the index cache may hold.
const IDX_CACHE_ID_BYTES: usize = 8 << 20;
/// What index admission sets aside from that for its sketch. Go's `frequencyCharge`.
const FREQUENCY_CHARGE: usize = 1152;

/// How much of a segment a scan reads at a time. Go's `replayChunk`, a variable its tests lower.
pub static REPLAY_CHUNK: AtomicUsize = AtomicUsize::new(1 << 20);

pub fn seg_name(id: u64) -> String {
    format!("seg-{id:016x}.log")
}

pub fn seg_tmp_name(id: u64) -> String {
    format!("seg-{id:016x}.tmp")
}

/// The ID in a segment's file name: `seg-`, sixteen lowercase hex digits, `.log`, and not zero.
pub fn parse_seg_name(name: &str) -> Option<u64> {
    let hex = name.strip_prefix("seg-")?.strip_suffix(".log")?;
    if hex.len() != 16 || !hex.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)) {
        return None;
    }
    u64::from_str_radix(hex, 16).ok().filter(|id| *id != 0)
}

pub fn seg_header() -> Vec<u8> {
    let mut h = Vec::with_capacity(SEG_HEADER_SIZE);
    h.extend_from_slice(SEG_SIGNATURE);
    h.extend_from_slice(&SEG_VERSION.to_le_bytes());
    h.extend_from_slice(&0u16.to_le_bytes());
    let check = crc32c::checksum(&h);
    h.extend_from_slice(&check.to_le_bytes());
    h
}

/// Go's `checkSegHeader`; the error is its text.
pub fn check_seg_header(h: &[u8]) -> std::result::Result<(), String> {
    if h.len() < SEG_HEADER_SIZE || &h[..8] != SEG_SIGNATURE {
        return Err("not a segment header".into());
    }
    if le32(&h[12..]) != crc32c::checksum(&h[..12]) {
        return Err("segment header check failed".into());
    }
    let version = u16::from_le_bytes([h[8], h[9]]);
    if version != SEG_VERSION {
        return Err(format!("segment format version {version}, expected {SEG_VERSION}"));
    }
    let flags = u16::from_le_bytes([h[10], h[11]]);
    if flags != 0 {
        return Err(format!("segment flags {flags:#x}"));
    }
    Ok(())
}

fn le32(b: &[u8]) -> u32 {
    u32::from_le_bytes([b[0], b[1], b[2], b[3]])
}

fn le64(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().expect("eight bytes"))
}

/// Go's `CorruptLogError`: a committed segment that does not verify. `offset` is negative when the fault is not at
/// a place in the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorruptLogError {
    pub segment: u64,
    pub offset: i64,
    pub reason: String,
}

const CORRUPT_LOG: &str = "dostoevsky: the log is corrupt: a committed segment failed validation";
const UNCERTAIN: &str = "dostoevsky: the log fenced itself: durability of the last step is uncertain";

impl std::fmt::Display for CorruptLogError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.offset < 0 {
            write!(f, "{CORRUPT_LOG}: segment {}: {}", self.segment, self.reason)
        } else {
            write!(
                f,
                "{CORRUPT_LOG}: segment {} at offset {}: {}",
                self.segment, self.offset, self.reason
            )
        }
    }
}

#[derive(Debug)]
pub enum SegError {
    /// The system refused something.
    Io(io::Error),
    /// A test's point fired.
    Injected(seam::Injected),
    /// Go's `ErrCorruptLog`.
    Corrupt(CorruptLogError),
    /// Go's `ErrCorruptLog` with other words after it, or with none.
    CorruptLog(String),
    /// Go's `errSegUncertain`: a new segment was renamed into place and the directory could not be synced, so
    /// whether the segment survives a crash is not known.
    Uncertain(String),
    /// "segment write: " and the cause.
    Write(Box<SegError>),
    Frame(Frame3Error),
    Checkpoint(CheckpointError),
    Log(LogError),
    /// Go's `errIdxInvalid`, with what follows it.
    IdxInvalid(String),
    /// Go's `errSegNotFound`.
    NotFound,
    /// Go's `errSegGone`.
    Gone,
    /// "segment log not started" and "segment log already started".
    NotStarted,
    AlreadyStarted,
    /// The record callback of a scan refused a record; the error is the callback's own.
    Callback(String),
    /// An earlier write or roll failed, and the log refuses writes until it is opened again. The error is the
    /// one that failed, as Go returns the same error again.
    Failed(Arc<SegError>),
}

impl SegError {
    /// The error itself, or the one a refused write repeats.
    pub fn root(&self) -> &SegError {
        match self {
            SegError::Failed(e) => e.root(),
            SegError::Write(e) => e.root(),
            other => other,
        }
    }
}

impl std::fmt::Display for SegError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SegError::Io(e) => f.write_str(&crate::errors::go_io_text(e)),
            SegError::Injected(e) => e.fmt(f),
            SegError::Corrupt(e) => e.fmt(f),
            SegError::CorruptLog(what) if what.is_empty() => f.write_str(CORRUPT_LOG),
            SegError::CorruptLog(what) => write!(f, "{CORRUPT_LOG}: {what}"),
            SegError::Uncertain(why) => write!(f, "{UNCERTAIN}: {why}"),
            SegError::Write(e) => write!(f, "segment write: {e}"),
            SegError::Frame(e) => e.fmt(f),
            SegError::Checkpoint(e) => e.fmt(f),
            SegError::Log(e) => e.fmt(f),
            SegError::IdxInvalid(what) if what.is_empty() => f.write_str("idx file invalid"),
            SegError::IdxInvalid(what) => write!(f, "idx file invalid: {what}"),
            SegError::NotFound => f.write_str("segment log: no such record"),
            SegError::Gone => f.write_str("segment log: the segment was retired"),
            SegError::NotStarted => f.write_str("segment log not started"),
            SegError::AlreadyStarted => f.write_str("segment log already started"),
            SegError::Callback(why) => f.write_str(why),
            SegError::Failed(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for SegError {}

impl From<io::Error> for SegError {
    fn from(e: io::Error) -> SegError {
        SegError::Io(e)
    }
}

impl From<LogError> for SegError {
    fn from(e: LogError) -> SegError {
        SegError::Log(e)
    }
}

pub type Result<T> = std::result::Result<T, SegError>;

/// Go's `ErrCorruptLog` followed by `what`.
pub fn corrupt_log(what: impl Into<String>) -> SegError {
    SegError::CorruptLog(what.into())
}

pub(crate) fn corrupt<T>(segment: u64, offset: i64, reason: impl std::fmt::Display) -> Result<T> {
    Err(SegError::Corrupt(CorruptLogError {
        segment,
        offset,
        reason: reason.to_string(),
    }))
}

/// An open segment.
#[derive(Debug)]
pub struct Segment {
    /// Where the frames after the start checkpoint begin.
    pub(crate) data_start: i64,
    /// What a scan cut off the end.
    pub(crate) torn: Truncation,
    file: File,
    /// The path the file was opened by, which the errors of its syncs name.
    path: PathBuf,
    pub(crate) id: u64,
    /// The logical end: where the next append goes.
    pub(crate) end: i64,
    /// The position of the last frame and the body check it carries: what an index file records.
    pub(crate) last_pos: i64,
    pub(crate) last_crc: u32,
}

/// The position and body check of the last frame in `frames`, which start at `base` in their file. Whole frames
/// only, and at least one. Go's `lastFrameOf`.
pub fn last_frame_of(frames: &[u8], base: i64) -> std::result::Result<(i64, u32), Frame3Error> {
    let (mut at, mut pos, mut crc) = (0, 0, 0);
    while at < frames.len() {
        if frames.len() - at < FRAME3_HEADER {
            return Err(Frame3Error::Short);
        }
        let n = le32(&frames[at..]) as usize;
        if n > FRAME3_MAX || at + FRAME3_HEADER + n > frames.len() {
            return Err(Frame3Error::Short);
        }
        (pos, crc) = (base + at as i64, le32(&frames[at + 10..]));
        at += FRAME3_HEADER + n;
    }
    if at == 0 {
        return Err(Frame3Error::Short);
    }
    Ok((pos, crc))
}

fn create_new(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

fn sync_directory(dir: &Path) -> io::Result<()> {
    let opened = File::open(dir).map_err(|e| named("open", dir, e))?;
    crate::sync::closing(sync_file(&opened, dir), opened, dir, true)
}

/// Makes segment `id` with `cp` as its start checkpoint: written under a temporary name, synced, renamed into
/// place, and the directory synced. Go's `createSegment`.
pub(crate) fn create_segment(dir: &Path, id: u64, cp: &Checkpoint3) -> Result<Segment> {
    let mut cp = cp.clone();
    cp.segment = id;
    let mut data = seg_header();
    append_checkpoint3(&mut data, &cp).map_err(SegError::Checkpoint)?;
    let (tmp, final_path) = (join(dir, seg_tmp_name(id)), join(dir, seg_name(id)));
    let file = create_new(&tmp)?;
    let written = file
        .write_all_at(&data, 0)
        .map_err(|e| named("write", &tmp, e))
        .and_then(|()| sync_file(&file, &tmp))
        .and_then(|()| std::fs::rename(&tmp, &final_path).map_err(|e| renamed(&tmp, &final_path, e)));
    if let Err(e) = written {
        drop(file);
        let _ = crate::journal::remove(&tmp); // opening the log removes leftovers anyway
        return Err(e.into());
    }
    if let Err(e) = sync_directory(dir) {
        return Err(SegError::Uncertain(e.to_string()));
    }
    let (last_pos, last_crc) =
        last_frame_of(&data[SEG_HEADER_SIZE..], SEG_HEADER_SIZE as i64).map_err(SegError::Frame)?;
    Ok(Segment {
        data_start: data.len() as i64,
        torn: Truncation::default(),
        file,
        // Go keeps the handle it wrote the segment through, whose name is the staging one.
        path: tmp,
        id,
        end: data.len() as i64,
        last_pos,
        last_crc,
    })
}

impl Segment {
    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    /// Closes the segment's file and reports what the close gave, where Go checks `seg.f.Close()`. The error
    /// names the operation and the path the file was opened by.
    pub(crate) fn close_checked(self) -> io::Result<()> {
        crate::sync::close_file(self.file, &self.path)
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    /// The logical end: where the next append goes.
    pub fn end(&self) -> i64 {
        self.end
    }

    /// Where the frames after the start checkpoint begin.
    pub fn data_start(&self) -> i64 {
        self.data_start
    }

    /// What a scan cut off the end.
    pub fn torn(&self) -> Truncation {
        self.torn
    }

    /// The position of the last frame and the body check it carries.
    pub fn last_frame(&self) -> (i64, u32) {
        (self.last_pos, self.last_crc)
    }

    /// Writes whole frames at the end and syncs them. Go's `segment.append`. Only the log calls it, so that a
    /// failure stops the log.
    pub(crate) fn append(&mut self, frames: &[u8]) -> Result<()> {
        let write = |e: SegError| SegError::Write(Box::new(e));
        let (last_pos, last_crc) = last_frame_of(frames, self.end).map_err(|e| write(SegError::Frame(e)))?;
        if seam::due("workflow.mid_append") {
            // Half of the bytes reach the file, and then the point fires.
            self.file
                .write_all_at(&frames[..frames.len() / 2], self.end as u64)
                .map_err(|e| write(e.into()))?;
            seam::fire("workflow.mid_append").map_err(|e| write(SegError::Injected(e)))?;
        }
        seam::at("segment.write").map_err(|e| write(SegError::Injected(e)))?;
        self.file
            .write_all_at(frames, self.end as u64)
            .map_err(|e| write(e.into()))?;
        seam::at("segment.sync").map_err(|e| write(SegError::Injected(e)))?;
        sync_journal_data(&self.file, &self.path).map_err(|e| write(e.into()))?;
        self.end += frames.len() as i64;
        (self.last_pos, self.last_crc) = (last_pos, last_crc);
        Ok(())
    }
}

pub(crate) fn read_full_at(file: &File, buf: &mut [u8], at: u64) -> io::Result<usize> {
    let mut done = 0;
    while done < buf.len() {
        match file.read_at(&mut buf[done..], at + done as u64) {
            Ok(0) => break,
            Ok(n) => done += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(done)
}

pub(crate) enum NextError {
    Frame(Frame3Error),
    Io(io::Error),
}

impl std::fmt::Display for NextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NextError::Frame(e) => e.fmt(f),
            NextError::Io(e) => e.fmt(f),
        }
    }
}

/// Reads frames through a buffer. Go's `frameReader`.
pub(crate) struct FrameReader<'f> {
    file: &'f File,
    size: i64,
    pub(crate) buf: Vec<u8>,
    buf_at: i64,
    /// Zero for [`REPLAY_CHUNK`].
    chunk: usize,
}

impl<'f> FrameReader<'f> {
    pub(crate) fn new(file: &'f File, size: i64, chunk: usize) -> FrameReader<'f> {
        FrameReader {
            file,
            size,
            buf: Vec::new(),
            buf_at: 0,
            chunk,
        }
    }

    fn chunk(&self) -> usize {
        match self.chunk {
            0 => REPLAY_CHUNK.load(Ordering::Relaxed),
            n => n,
        }
    }

    fn fill(&mut self, off: i64, want: usize) -> std::result::Result<(), NextError> {
        let want = (want as i64).min(self.size - off).max(0) as usize;
        self.buf.resize(want, 0);
        self.buf_at = off;
        match read_full_at(self.file, &mut self.buf, off as u64) {
            Ok(n) if n == want => Ok(()),
            Ok(_) => {
                self.buf.clear();
                Err(NextError::Io(io::ErrorKind::UnexpectedEof.into()))
            }
            Err(e) => {
                self.buf.clear();
                Err(NextError::Io(e))
            }
        }
    }

    /// The frame at `off`: its type, where its body lies in the buffer, and its whole length.
    pub(crate) fn next(&mut self, off: i64) -> std::result::Result<(u8, Range<usize>, usize), NextError> {
        if off < self.buf_at || off >= self.buf_at + self.buf.len() as i64 {
            self.fill(off, self.chunk())?;
        }
        let from = (off - self.buf_at) as usize;
        let mut read = read_frame3(&self.buf[from..]).map(|(typ, _, n)| (typ, n));
        if read == Err(Frame3Error::Short) && self.buf_at + (self.buf.len() as i64) < self.size {
            let mut want = FRAME3_HEADER;
            let have = self.buf.len() - from;
            if have >= FRAME3_HEADER {
                want += le32(&self.buf[from..]) as usize;
            } else {
                // Not even the header is in the buffer: read it first, to learn the length.
                self.fill(off, FRAME3_HEADER)?;
                match read_frame3(&self.buf).map(|(typ, _, n)| (typ, n)) {
                    Err(Frame3Error::Short) => {}
                    other => return self.located(0, other),
                }
                if self.buf.len() < FRAME3_HEADER {
                    return Err(NextError::Frame(Frame3Error::Short));
                }
                want += le32(&self.buf) as usize;
            }
            self.fill(off, self.chunk().max(want))?;
            read = read_frame3(&self.buf).map(|(typ, _, n)| (typ, n));
            return self.located(0, read);
        }
        self.located(from, read)
    }

    fn located(
        &self,
        from: usize,
        read: std::result::Result<(u8, usize), Frame3Error>,
    ) -> std::result::Result<(u8, Range<usize>, usize), NextError> {
        let (typ, n) = read.map_err(NextError::Frame)?;
        Ok((typ, from + FRAME3_HEADER..from + n, n))
    }

    /// The body check of the frame at `off`, which `next` has just returned.
    fn body_check(&self, off: i64) -> u32 {
        le32(&self.buf[(off - self.buf_at) as usize + 10..])
    }
}

/// What a scan calls for each record: the record, where its frame starts and how long the frame is.
pub type OnRecord<'a> = dyn FnMut(&Record3<'_>, i64, usize) -> std::result::Result<(), String> + 'a;
/// What a scan calls once, when the start checkpoint has been adopted.
pub type OnStart<'a> = dyn FnMut(&LogState) + 'a;

/// Opens segment `id` and replays it from its start: the header, the start checkpoint, then every frame. A tail
/// that is not a whole frame, or a retention checkpoint that is not complete, is cut off when `may_truncate` is
/// set, which is right for the active segment only; in a sealed one it is corruption. Anything else that does not
/// verify is corruption. Go's `scanSegmentCore`.
pub(crate) fn scan_segment_core(
    dir: &Path,
    id: u64,
    may_truncate: bool,
    mut on_record: Option<&mut OnRecord<'_>>,
    mut on_start: Option<&mut OnStart<'_>>,
) -> Result<(Segment, LogState)> {
    let path = join(dir, seg_name(id));
    let file = OpenOptions::new().read(true).write(may_truncate).open(&path)?;
    let size = file.metadata()?.len() as i64;
    if size < SEG_HEADER_SIZE as i64 {
        return corrupt(id, 0, format!("{size} bytes, shorter than the header"));
    }
    let mut header = [0u8; SEG_HEADER_SIZE];
    file.read_exact_at(&mut header, 0)?;
    if let Err(why) = check_seg_header(&header) {
        return corrupt(id, 0, why);
    }
    let mut st = LogState::new();
    let mut replayer = Replayer::new();
    replayer.want_segment = Some(id);
    let mut reader = FrameReader::new(&file, size, 0);
    let (mut at, mut cp_start, mut torn) = (SEG_HEADER_SIZE as i64, -1i64, false);
    let (mut last_pos, mut before_cp_pos) = (0i64, 0i64);
    let (mut last_crc, mut before_cp_crc) = (0u32, 0u32);
    let (mut data_start, mut started) = (0i64, false);
    while at < size {
        let (typ, body, n) = match reader.next(at) {
            Ok(frame) => frame,
            Err(NextError::Frame(Frame3Error::Short)) => {
                torn = true;
                break;
            }
            Err(e) => return corrupt(id, at, e),
        };
        if at == SEG_HEADER_SIZE as i64 && typ != F3_CP_BEGIN {
            return corrupt(
                id,
                at,
                format!("the first frame is type {typ}, not the start checkpoint"),
            );
        }
        if typ == F3_CP_BEGIN && !replayer.in_checkpoint() {
            (cp_start, before_cp_pos, before_cp_crc) = (at, last_pos, last_crc);
        }
        match replayer.frame(&mut st, typ, &reader.buf[body]) {
            Ok(Applied::Record(rec)) => {
                if let Some(on_record) = on_record.as_mut() {
                    on_record(&rec, at, n).map_err(SegError::Callback)?;
                }
            }
            Ok(_) => {}
            Err(e) => return corrupt(id, at, e),
        }
        (last_pos, last_crc) = (at, reader.body_check(at));
        at += n as i64;
        if !started && replayer.checkpoints == 1 {
            started = true;
            data_start = at;
            if let Some(on_start) = on_start.as_mut() {
                on_start(&st);
            }
        }
    }
    if replayer.in_checkpoint() {
        if replayer.checkpoints == 0 {
            return corrupt(id, cp_start, "the start checkpoint is incomplete");
        }
        // A retention checkpoint that is not complete has had no effect: the segment ends before it.
        (at, torn, last_pos, last_crc) = (cp_start, true, before_cp_pos, before_cp_crc);
    }
    if replayer.checkpoints == 0 {
        return corrupt(id, SEG_HEADER_SIZE as i64, "no start checkpoint");
    }
    if torn || at < size {
        if !may_truncate {
            return corrupt(id, at, "a sealed segment has a torn or partial tail");
        }
        file.set_len(at as u64).map_err(|e| named("truncate", &path, e))?;
    }
    if may_truncate {
        sync_file(&file, &path)?;
    }
    drop(reader);
    Ok((
        Segment {
            data_start,
            torn: Truncation { at, bytes: size - at },
            file,
            path,
            id,
            end: at,
            last_pos,
            last_crc,
        },
        st,
    ))
}

/// Go's `scanSegment`: the active segment, whose torn tail is cut.
#[allow(dead_code)] // its callers are backup and verification, which come with row 8
pub(crate) fn scan_segment(dir: &Path, id: u64, on_record: Option<&mut OnRecord<'_>>) -> Result<(Segment, LogState)> {
    scan_segment_core(dir, id, true, on_record, None)
}

/// Readers of sealed segments, and the segments retired while one was reading. Go's `segPins`.
#[derive(Debug, Default)]
pub struct SegPins {
    readers: HashMap<u64, usize>,
    dead: BTreeSet<u64>,
}

impl SegPins {
    /// Registers a reader. False when the segment was retired: it must not be opened.
    pub fn acquire(&mut self, id: u64) -> bool {
        if self.dead.contains(&id) {
            return false;
        }
        *self.readers.entry(id).or_insert(0) += 1;
        true
    }

    /// A reader is done. True when it was the last one of a retired segment: the files can go now.
    pub fn release(&mut self, id: u64) -> bool {
        let left = self.readers.get(&id).copied().unwrap_or(0).saturating_sub(1);
        if left > 0 {
            self.readers.insert(id, left);
            return false;
        }
        self.readers.remove(&id);
        self.dead.remove(&id)
    }

    /// The segment is retired. True when no reader holds it, so its files can go at once.
    pub fn retire(&mut self, id: u64) -> bool {
        if self.readers.get(&id).copied().unwrap_or(0) > 0 {
            self.dead.insert(id);
            return false;
        }
        true
    }
}

/// The filters of sealed segments that are in memory. Go's `idFilterCache`.
#[derive(Debug, Default)]
pub struct IdFilterCache {
    /// Every sealed segment's filter in log order, when all of them are resident.
    ordered: Option<Vec<IdFilter>>,
    entries: HashMap<u64, IdFilter>,
    order: Vec<u64>,
    bytes: usize,
}

impl IdFilterCache {
    pub fn remove(&mut self, id: u64) {
        if let Some(f) = self.entries.remove(&id) {
            self.ordered = None;
            self.bytes -= f.0.len();
            self.order.retain(|k| *k != id);
        }
    }

    pub fn put(&mut self, id: u64, f: IdFilter) {
        if self.entries.contains_key(&id) {
            return;
        }
        self.ordered = None;
        while self.bytes + f.0.len() > FILTER_CACHE_BYTES && !self.order.is_empty() {
            let k = self.order.remove(0);
            if let Some(old) = self.entries.remove(&k) {
                self.bytes -= old.0.len();
            }
        }
        self.bytes += f.0.len();
        self.entries.insert(id, f);
        self.order.push(id);
    }

    pub fn get(&self, id: u64) -> Option<&IdFilter> {
        self.entries.get(&id)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The filters of `ids` in that order, when every one of them and nothing else is resident.
    fn ordered_filters(&mut self, ids: &[u64]) -> bool {
        if self.ordered.is_some() {
            return true;
        }
        if self.entries.len() != ids.len() {
            return false;
        }
        let Some(filters) = ids
            .iter()
            .map(|id| self.entries.get(id).cloned())
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        self.ordered = Some(filters);
        true
    }
}

/// A record read from a segment, with its own copies of the bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OwnedRecord {
    pub partition: u32,
    pub offset: u64,
    pub time: i64,
    pub key: Vec<u8>,
    pub id: Vec<u8>,
    pub value: Vec<u8>,
}

/// A directory of segments. Go's `segLog`.
#[derive(Debug)]
pub struct SegLog {
    /// The node's scratch for encoding the frames of a publication. Go's `publishBuf`.
    pub(crate) publish_buf: Vec<u8>,
    /// The size of every segment file together, which the node keeps for its cap. Go's `bytes`.
    pub(crate) bytes: i64,
    /// Set by the node when it uses ID filters.
    pub(crate) filters: Option<IdFilterCache>,
    /// Exact lookups of an ID in a sealed segment's index.
    pub(crate) id_probes: u64,
    /// Indexes loaded because they were not in the cache.
    pub(crate) index_loads: u64,
    pub(crate) dir: PathBuf,
    /// Sealed segment IDs, ascending. The active segment is not among them.
    pub(crate) ids: Vec<u64>,
    pub(crate) active: Option<Segment>,
    /// As of opening: the state the active segment replays to.
    pub(crate) state: LogState,
    /// The active segment's index: built by the scan, extended by `observe`.
    pub(crate) idx: Option<SegIndex>,
    /// Set by a failed write or roll: the log refuses further writes until it is opened again.
    failed: Option<Arc<SegError>>,
    cache: HashMap<u64, Arc<SegIndex>>,
    frequency: Option<IndexFrequency>,
    cache_id_bytes: usize,
    cache_order: Vec<u64>,
    pins: SegPins,
    /// Indexes rebuilt by scanning a segment because the index file was missing or wrong.
    pub(crate) rebuilds: usize,
    /// The last failure to write an index file. It is a hint, so never fatal.
    pub(crate) idx_err: Option<String>,
}

fn id_table_bytes(x: &SegIndex) -> usize {
    x.ids.slots() * 16
}

fn start_index(st: &LogState) -> SegIndex {
    SegIndex::new(st.start_next())
}

/// Opens the log in `dir`, creating the directory. Leftover temporary segments are removed, the IDs must be
/// contiguous, and the highest segment is replayed and its torn tail cut. With no segment the log is empty and
/// waits for `start`. Go's `openSegLog`.
pub(crate) fn open_seg_log(dir: &Path) -> Result<SegLog> {
    crate::goos::mkdir_all(dir)?;
    let mut ids = Vec::new();
    for entry in crate::goos::read_dir(dir).map_err(io::Error::from)? {
        // A name is bytes, as in Go, where a string holds any bytes: a staging name that is not UTF-8 is a
        // leftover like any other and is removed.
        let name = entry.name;
        let bytes = name.as_bytes();
        if bytes.starts_with(b"seg-") && bytes.ends_with(b".tmp") {
            crate::journal::remove(&join(dir, &name))?;
            continue;
        }
        ids.extend(name.to_str().and_then(parse_seg_name));
    }
    ids.sort_unstable();
    for pair in ids.windows(2) {
        if pair[1] != pair[0] + 1 {
            return corrupt(
                pair[0] + 1,
                -1,
                format!(
                    "the segment is missing (segments {} and {} are present)",
                    pair[0], pair[1]
                ),
            );
        }
    }
    let mut log = SegLog {
        publish_buf: Vec::new(),
        bytes: 0,
        filters: None,
        id_probes: 0,
        index_loads: 0,
        dir: dir.to_path_buf(),
        ids: Vec::new(),
        active: None,
        state: LogState::new(),
        idx: None,
        failed: None,
        cache: HashMap::new(),
        frequency: None,
        cache_id_bytes: 0,
        cache_order: Vec::new(),
        pins: SegPins::default(),
        rebuilds: 0,
        idx_err: None,
    };
    let Some(top) = ids.pop() else {
        return Ok(log);
    };
    let (segment, state, idx) = scan_with_index(dir, top, true)?;
    (log.active, log.state, log.idx, log.ids) = (Some(segment), state, Some(idx), ids);
    Ok(log)
}

/// Replays a segment and builds its index on the way.
fn scan_with_index(dir: &Path, id: u64, may_truncate: bool) -> Result<(Segment, LogState, SegIndex)> {
    let idx = std::cell::RefCell::new(SegIndex::new(BTreeMap::new()));
    let (segment, state) = scan_segment_core(
        dir,
        id,
        may_truncate,
        Some(&mut |rec, at, _| {
            idx.borrow_mut().observe(rec, at);
            Ok(())
        }),
        Some(&mut |st| idx.borrow_mut().start_next = st.start_next()),
    )?;
    Ok((segment, state, idx.into_inner()))
}

fn footer_of(segment: &Segment) -> IdxFooterInfo {
    IdxFooterInfo {
        segment: segment.id,
        size: segment.end as u64,
        last_pos: segment.last_pos as u64,
        last_crc: segment.last_crc,
    }
}

impl SegLog {
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Sealed segment IDs, ascending. The active segment is not among them.
    pub fn ids(&self) -> &[u64] {
        &self.ids
    }

    pub fn active(&self) -> Option<&Segment> {
        self.active.as_ref()
    }

    /// As of opening: the state the active segment replays to.
    pub fn state(&self) -> &LogState {
        &self.state
    }

    /// Exact lookups of an ID in a sealed segment's index, indexes loaded because they were not in the cache, and
    /// indexes rebuilt from their segment because the index file was missing or wrong.
    pub fn counters(&self) -> (u64, u64, usize) {
        (self.id_probes, self.index_loads, self.rebuilds)
    }

    /// The last failure to write an index file, if any. The file is a hint, so this is never fatal.
    pub fn idx_err(&self) -> Option<&str> {
        self.idx_err.as_deref()
    }

    /// Turns on the ID filters: from here on a sealed segment gets a filter in memory and a filter file.
    pub(crate) fn enable_id_filters(&mut self) {
        self.filters.get_or_insert_with(IdFilterCache::default);
    }

    pub(crate) fn check_failed(&self) -> Result<()> {
        match &self.failed {
            Some(e) => Err(SegError::Failed(e.clone())),
            None => Ok(()),
        }
    }

    pub(crate) fn fail(&mut self, e: SegError) -> SegError {
        let e = Arc::new(e);
        self.failed = Some(e.clone());
        SegError::Failed(e)
    }

    /// The error that stopped the log, if one did.
    pub fn failed(&self) -> Option<&SegError> {
        self.failed.as_deref()
    }

    /// Creates the first segment of an empty log, with `cp` as its start checkpoint.
    pub(crate) fn start(&mut self, cp: &Checkpoint3) -> Result<()> {
        if self.active.is_some() || !self.ids.is_empty() {
            return Err(SegError::AlreadyStarted);
        }
        let mut st = LogState::new();
        st.load(cp)?;
        let segment = create_segment(&self.dir, 1, cp).map_err(|e| self.fail(e))?;
        self.idx = Some(start_index(&st));
        (self.active, self.state) = (Some(segment), st);
        Ok(())
    }

    /// Tells the active segment's index about a record that was appended at `pos`.
    pub(crate) fn observe(&mut self, rec: &Record3<'_>, pos: i64) {
        if let Some(idx) = self.idx.as_mut() {
            idx.observe(rec, pos);
        }
    }

    /// Appends whole frames to the active segment and syncs them. A failure stops the log.
    pub(crate) fn append(&mut self, frames: &[u8]) -> Result<()> {
        self.check_failed()?;
        let Some(active) = self.active.as_mut() else {
            return Err(SegError::NotStarted);
        };
        active.append(frames).map_err(|e| self.fail(e))
    }

    /// Seals the active segment and starts the next one with `cp` as its start checkpoint. The sealed segment's
    /// index goes into the cache and into its index file; a failure to write that file is recorded and is not an
    /// error, because the file is a hint.
    pub(crate) fn roll(&mut self, cp: &Checkpoint3) -> Result<()> {
        self.check_failed()?;
        let Some(old_id) = self.active.as_ref().map(|s| s.id) else {
            return Err(SegError::NotStarted);
        };
        let mut st = LogState::new();
        st.load(cp)?;
        let segment = create_segment(&self.dir, old_id + 1, cp).map_err(|e| self.fail(e))?;
        let old = self.active.replace(segment).expect("checked above");
        let mut old_idx = self
            .idx
            .replace(start_index(&st))
            .expect("an active segment has an index");
        let info = footer_of(&old);
        old_idx.footer = info;
        let old_idx = Arc::new(old_idx);
        self.ids.push(old.id);
        self.cache_put(old.id, old_idx.clone());
        if self.filters.is_some() {
            if old_idx.ids.is_empty() {
                self.filters
                    .as_mut()
                    .expect("checked above")
                    .put(old.id, IdFilter::default());
            } else {
                let _ = self.remember_filter(old.id, &old_idx); // a hint: its failure changes nothing
            }
        }
        drop(old);
        if let Err(e) = self.write_hint(&idx_name(old_id), &encode_seg_index(&old_idx, info)) {
            self.idx_err = Some(e.to_string());
        }
        Ok(())
    }

    /// Closes the log. Go's `close`; the descriptor closes when the value is dropped.
    pub(crate) fn close(self) {}

    /// Writes a hint file beside the segments: under a temporary name, synced, renamed, the directory synced.
    fn write_hint(&self, name: &str, data: &[u8]) -> io::Result<()> {
        let (tmp, final_path) = (join(&self.dir, format!("{name}.tmp")), join(&self.dir, name));
        let _ = crate::journal::remove(&tmp); // a leftover from an attempt that crashed
        let file = create_new(&tmp)?;
        let written = file
            .write_all_at(data, 0)
            .map_err(|e| named("write", &tmp, e))
            .and_then(|()| sync_file(&file, &tmp))
            .and_then(|()| std::fs::rename(&tmp, &final_path).map_err(|e| renamed(&tmp, &final_path, e)));
        drop(file);
        if let Err(e) = written {
            let _ = crate::journal::remove(&tmp);
            return Err(e);
        }
        sync_directory(&self.dir)
    }

    fn evict_index(&mut self, i: usize) {
        let id = self.cache_order.remove(i);
        if let Some(x) = self.cache.remove(&id) {
            self.cache_id_bytes -= id_table_bytes(&x);
        }
    }

    /// Go's `cachePut`: the newest 32 indexes, and no more than 8 MiB of ID tables unless one index alone is more.
    /// With admission on, [`SegLog::admit_index`] decides instead.
    fn cache_put(&mut self, id: u64, x: Arc<SegIndex>) {
        if self.frequency.is_some() {
            self.admit_index(id, x);
            return;
        }
        match self.cache.get(&id) {
            Some(prev) => self.cache_id_bytes -= id_table_bytes(prev),
            None => self.cache_order.push(id),
        }
        self.cache_id_bytes += id_table_bytes(&x);
        self.cache.insert(id, x);
        while self.cache_order.len() > IDX_CACHE_SIZE
            || (self.cache_order.len() > 1 && self.cache_id_bytes > IDX_CACHE_ID_BYTES)
        {
            self.evict_index(0);
        }
    }

    /// Turns on admission by frequency for the index cache. Go's `EnableIndexAdmission`, for the log.
    pub(crate) fn enable_index_admission(&mut self) {
        if self.frequency.is_none() {
            self.frequency = Some(IndexFrequency::default());
            while !self.cache_order.is_empty() && self.cache_id_bytes > IDX_CACHE_ID_BYTES - FREQUENCY_CHARGE {
                self.evict_index(0);
            }
        }
    }

    /// Go's `admitIndex`: an index enters the cache only if the residents it would push out are asked for less
    /// often than it is.
    fn admit_index(&mut self, id: u64, x: Arc<SegIndex>) {
        const BUDGET: usize = IDX_CACHE_ID_BYTES - FREQUENCY_CHARGE;
        let size = id_table_bytes(&x);
        if size > BUDGET || self.cache.contains_key(&id) {
            return; // too large, or already there: a sealed index never changes
        }
        let frequency = self.frequency.as_ref().expect("admission is on");
        let score = frequency.score(id);
        let mut shortage = (self.cache_id_bytes + size) as i64 - BUDGET as i64;
        if shortage > 0 {
            for resident in &self.cache_order {
                if frequency.score(*resident) < score {
                    shortage -= id_table_bytes(&self.cache[resident]) as i64;
                    if shortage <= 0 {
                        break;
                    }
                }
            }
            if shortage > 0 {
                return;
            }
        }
        while self.cache_order.len() >= IDX_CACHE_SIZE || self.cache_id_bytes + size > BUDGET {
            let frequency = self.frequency.as_ref().expect("admission is on");
            let (mut victim, mut least) = (0, frequency.score(self.cache_order[0]));
            for (i, k) in self.cache_order.iter().enumerate() {
                let v = frequency.score(*k);
                if v < least {
                    (least, victim) = (v, i);
                }
            }
            if score <= least {
                return;
            }
            self.evict_index(victim);
        }
        self.cache_order.push(id);
        self.cache_id_bytes += size;
        self.cache.insert(id, x);
    }

    /// Whether a sealed segment's index is in the cache.
    pub fn index_cached(&self, id: u64) -> bool {
        self.cache.contains_key(&id)
    }

    /// Reads a sealed segment's index file and checks it against the segment. Any failure means "rebuild".
    fn load_idx_file(&self, id: u64) -> Result<SegIndex> {
        let file = File::open(join(&self.dir, idx_name(id)))?;
        let size = file.metadata()?.len();
        if size > 32 << 20 {
            return Err(SegError::IdxInvalid(format!("{size} bytes")));
        }
        let mut b = vec![0u8; size as usize];
        let n = read_full_at(&file, &mut b, 0)?;
        b.truncate(n);
        let (mut x, info) = decode_seg_index(&b).map_err(|(_, e)| SegError::IdxInvalid(e.0))?;
        self.check_index_segment(id, info)?;
        x.footer = info;
        Ok(x)
    }

    /// Whether a hint's footer describes the segment as it is: its ID, its size, and its last frame.
    fn check_index_segment(&self, id: u64, info: IdxFooterInfo) -> Result<()> {
        let segment = File::open(join(&self.dir, seg_name(id)))?;
        let size = segment.metadata()?.len();
        if info.segment != id
            || info.size != size
            || info.last_pos < SEG_HEADER_SIZE as u64
            || info.last_pos >= info.size
        {
            return Err(SegError::IdxInvalid(format!(
                "it describes segment {} of {} bytes, not segment {id} of {size}",
                info.segment, info.size
            )));
        }
        let mut reader = FrameReader::new(&segment, size as i64, 0);
        let matches = match reader.next(info.last_pos as i64) {
            Ok((_, _, n)) => {
                info.last_pos + n as u64 == size && reader.body_check(info.last_pos as i64) == info.last_crc
            }
            Err(_) => false,
        };
        if !matches {
            return Err(SegError::IdxInvalid("the last frame does not match the segment".into()));
        }
        Ok(())
    }

    /// Builds a sealed segment's index by replaying the segment, and writes the index file again.
    fn rebuild_idx(&mut self, id: u64) -> Result<SegIndex> {
        let (segment, _, mut idx) = scan_with_index(&self.dir, id, false)?;
        self.rebuilds += 1;
        let info = footer_of(&segment);
        drop(segment);
        idx.footer = info;
        if let Err(e) = self.write_hint(&idx_name(id), &encode_seg_index(&idx, info)) {
            self.idx_err = Some(e.to_string());
        }
        Ok(idx)
    }

    /// A sealed segment's index: from the cache, else from its file, else rebuilt from the segment.
    pub(crate) fn sealed_index(&mut self, id: u64) -> Result<Arc<SegIndex>> {
        if let Some(frequency) = self.frequency.as_mut() {
            frequency.observe(id);
        }
        if let Some(x) = self.cache.get(&id) {
            return Ok(x.clone());
        }
        self.index_loads += 1;
        let x = match self.load_idx_file(id) {
            Ok(x) => x,
            Err(_) => self.rebuild_idx(id)?,
        };
        let x = Arc::new(x);
        self.cache_put(id, x.clone());
        Ok(x)
    }

    /// The segment that holds the record and where to start reading for it: the position of the nearest indexed
    /// record at or before it. Go's `locate`.
    pub(crate) fn locate(&mut self, pid: u32, off: u64) -> Result<(u64, i64)> {
        if let Some(idx) = self.idx.as_ref().filter(|idx| off >= idx.first(pid)) {
            return match idx.find(pid, off) {
                Some(pos) => Ok((self.active.as_ref().expect("an index has a segment").id, pos)),
                None => Err(SegError::NotFound),
            };
        }
        let ids = self.ids.clone();
        // Go's sort.Search: the first sealed segment whose first offset for the partition is beyond `off`.
        let (mut low, mut high) = (0, ids.len());
        while low < high {
            let middle = (low + high) / 2;
            if self.sealed_index(ids[middle])?.first(pid) > off {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        let Some(i) = low.checked_sub(1) else {
            return Err(SegError::NotFound);
        };
        match self.sealed_index(ids[i])?.find(pid, off) {
            Some(pos) => Ok((ids[i], pos)),
            None => Err(SegError::NotFound),
        }
    }

    /// Registers a reader of a sealed segment. False when the segment was retired.
    pub(crate) fn pin(&mut self, id: u64) -> bool {
        self.pins.acquire(id)
    }

    /// A reader is done; a retired segment's files go with its last reader.
    pub(crate) fn unpin(&mut self, id: u64) {
        if self.pins.release(id) {
            self.remove_segment_files(id);
        }
    }

    fn remove_segment_files(&self, id: u64) {
        for name in [seg_name(id), idx_name(id), filter_name(id)] {
            let _ = crate::journal::remove(&join(&self.dir, name));
        }
    }

    /// Takes a sealed segment out of the log. Its files go now, or when its last reader is done.
    pub(crate) fn retire(&mut self, id: u64) {
        if let Some(filters) = self.filters.as_mut() {
            filters.remove(id);
        }
        self.ids.retain(|k| *k != id);
        if let Some(x) = self.cache.remove(&id) {
            self.cache_id_bytes -= id_table_bytes(&x);
        }
        self.cache_order.retain(|k| *k != id);
        if self.pins.retire(id) {
            self.remove_segment_files(id);
        }
    }

    pub(crate) fn read_record(&mut self, pid: u32, off: u64) -> Result<OwnedRecord> {
        let (id, pos) = self.locate(pid, off)?;
        self.read_located_record(id, pos, pid, off)
    }

    /// Reads forward from `pos` in segment `id` to the record of partition `pid` at offset `off`.
    pub(crate) fn read_located_record(&mut self, id: u64, pos: i64, pid: u32, off: u64) -> Result<OwnedRecord> {
        if let Some(active) = self.active.as_ref().filter(|a| a.id == id) {
            return read_record_in(&active.file, active.end, id, pos, pid, off);
        }
        if !self.pin(id) {
            return Err(SegError::Gone);
        }
        let found = File::open(join(&self.dir, seg_name(id)))
            .and_then(|file| Ok((file.metadata()?.len() as i64, file)))
            .map_err(SegError::Io)
            .and_then(|(size, file)| read_record_in(&file, size, id, pos, pid, off));
        self.unpin(id);
        found
    }

    /// Writes a sealed segment's filter file and keeps the filter in memory. Go's `rememberFilter`.
    pub(crate) fn remember_filter(&mut self, id: u64, x: &SegIndex) -> io::Result<()> {
        let filter = make_id_filter(&x.ids);
        let info = x.footer;
        let mut b = b"DOSTBLM2".to_vec();
        for v in [id, info.size, info.last_pos] {
            b.extend_from_slice(&v.to_le_bytes());
        }
        b.extend_from_slice(&info.last_crc.to_le_bytes());
        b.extend_from_slice(&filter.0);
        let check = crc32c::checksum(&b);
        b.extend_from_slice(&check.to_le_bytes());
        if let Some(filters) = self.filters.as_mut() {
            filters.put(id, filter);
        }
        self.write_hint(&filter_name(id), &b)
    }

    /// Reads a sealed segment's filter file and checks it against the segment. Go's `readFilter`.
    pub fn read_filter(&self, id: u64) -> Result<IdFilter> {
        let file = File::open(join(&self.dir, filter_name(id)))?;
        let size = file.metadata()?.len() as usize;
        if !(40..=MAX_FILTER_BYTES + 40).contains(&size) {
            return Err(SegError::IdxInvalid(String::new()));
        }
        let mut b = vec![0u8; size];
        if read_full_at(&file, &mut b, 0)? != size {
            return Err(SegError::Io(io::ErrorKind::UnexpectedEof.into()));
        }
        let end = size - 4;
        if &b[..8] != b"DOSTBLM2" || le32(&b[end..]) != crc32c::checksum(&b[..end]) {
            return Err(SegError::IdxInvalid(String::new()));
        }
        let info = IdxFooterInfo {
            segment: le64(&b[8..]),
            size: le64(&b[16..]),
            last_pos: le64(&b[24..]),
            last_crc: le32(&b[32..]),
        };
        self.check_index_segment(id, info)?;
        Ok(IdFilter(b[36..end].to_vec()))
    }

    /// Loads every sealed segment's filter, from its file or else from its index, writing the file then. Before
    /// each segment it asks `go_on`, and stops with `false` when that says no. Go's `PrepareIDFilters`, for the
    /// log; the node checks that it is open, and its context between segments.
    pub(crate) fn prepare_id_filters(&mut self, go_on: &mut dyn FnMut() -> bool) -> Result<bool> {
        self.check_failed()?;
        for id in self.ids.clone() {
            if !go_on() {
                return Ok(false);
            }
            if let Ok(f) = self.read_filter(id) {
                self.filters.get_or_insert_with(IdFilterCache::default).put(id, f);
                continue;
            }
            let x = self.sealed_index(id)?;
            self.filters.get_or_insert_with(IdFilterCache::default);
            self.remember_filter(id, &x)?;
        }
        Ok(true)
    }

    /// Visits every record whose message ID hashes as `id` does in partition `pid`: the active segment first, then
    /// the newest `window` sealed segments from the newest back. `visit` gets the segment, the offset and the
    /// index it came from, and returns true to stop. A filter that says the ID is not in a segment spares the
    /// lookup in its index. Go's `findIDs`.
    pub(crate) fn find_ids(
        &mut self,
        pid: u32,
        id: &[u8],
        window: usize,
        visit: &mut dyn FnMut(u64, u64, &SegIndex, &SegReader<'_>) -> bool,
    ) -> Result<()> {
        let h = id_hash(pid, id);
        let mut stop = false;
        if let (Some(idx), Some(active)) = (self.idx.as_ref(), self.active.as_ref()) {
            let reader = SegReader {
                dir: &self.dir,
                active: Some(active),
            };
            idx.ids.lookup(h, |off| {
                stop = visit(active.id, off, idx, &reader);
                stop
            });
            if stop {
                return Ok(());
            }
        }
        let mixed = mix_filter_hash(h);
        let ids = self.ids.clone();
        let all_resident = self
            .filters
            .as_mut()
            .is_some_and(|filters| filters.ordered_filters(&ids));
        for k in (ids.len().saturating_sub(window)..ids.len()).rev() {
            if all_resident {
                let filters = self.filters.as_ref().expect("checked above");
                if !filters.ordered.as_ref().expect("checked above")[k].contains(mixed) {
                    continue;
                }
            } else if self.filters.is_some() {
                if self.filters.as_ref().and_then(|f| f.get(ids[k])).is_none() {
                    if let Ok(loaded) = self.read_filter(ids[k]) {
                        self.filters.as_mut().expect("checked above").put(ids[k], loaded);
                    }
                }
                let absent = self
                    .filters
                    .as_ref()
                    .and_then(|f| f.get(ids[k]))
                    .is_some_and(|f| !f.contains(mixed));
                if absent {
                    continue;
                }
            }
            self.id_probes += 1;
            let x = self.sealed_index(ids[k])?;
            if self.filters.as_ref().is_some_and(|f| f.get(ids[k]).is_none()) {
                let _ = self.remember_filter(ids[k], &x);
            }
            let reader = SegReader {
                dir: &self.dir,
                active: self.active.as_ref(),
            };
            x.ids.lookup(h, |off| {
                stop = visit(ids[k], off, &x, &reader);
                stop
            });
            if stop {
                return Ok(());
            }
        }
        Ok(())
    }
}

/// Reads records for a visitor of [`SegLog::find_ids`], which holds the log while it visits. Go's visitor calls
/// `readLocatedRecord` on the log itself; a segment cannot be retired during the visit, so no pin is taken.
pub struct SegReader<'a> {
    dir: &'a Path,
    active: Option<&'a Segment>,
}

impl SegReader<'_> {
    /// Reads forward from `pos` in segment `id` to the record of partition `pid` at offset `off`.
    pub fn read(&self, id: u64, pos: i64, pid: u32, off: u64) -> Result<OwnedRecord> {
        if let Some(active) = self.active.filter(|a| a.id == id) {
            return read_record_in(&active.file, active.end, id, pos, pid, off);
        }
        let file = File::open(join(self.dir, seg_name(id)))?;
        let size = file.metadata()?.len() as i64;
        read_record_in(&file, size, id, pos, pid, off)
    }
}

fn read_record_in(file: &File, size: i64, id: u64, pos: i64, pid: u32, off: u64) -> Result<OwnedRecord> {
    let mut reader = FrameReader::new(file, size, 16 << 10);
    let mut at = pos;
    while at < size {
        let (typ, body, n) = match reader.next(at) {
            Ok(frame) => frame,
            Err(e) => return corrupt(id, at, e),
        };
        if typ == F3_RECORD {
            let rec = match parse_record3(&reader.buf[body]) {
                Ok(rec) => rec,
                Err(e) => return corrupt(id, at, e),
            };
            if rec.partition == pid {
                if rec.offset == off {
                    return Ok(OwnedRecord {
                        partition: rec.partition,
                        offset: rec.offset,
                        time: rec.time,
                        key: rec.key.to_vec(),
                        id: rec.id.to_vec(),
                        value: rec.value.to_vec(),
                    });
                }
                if rec.offset > off {
                    break;
                }
            }
        }
        at += n as i64;
    }
    Err(SegError::NotFound)
}

impl From<ReplayError> for SegError {
    fn from(e: ReplayError) -> SegError {
        match e {
            ReplayError::Frame(e) => SegError::Frame(e),
            ReplayError::Checkpoint(e) => SegError::Checkpoint(e),
            ReplayError::Log(e) | ReplayError::Disagrees(e) => SegError::Log(e),
        }
    }
}
