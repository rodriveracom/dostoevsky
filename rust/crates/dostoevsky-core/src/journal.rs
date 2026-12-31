//! Mirrors `journal.go`, and `frameAt` and `laterFrames` of `repair.go`, which its recovery calls: the legacy
//! store, one file `journal.v1` of JSON frames.
//!
//! A frame is 20 bytes of header and a payload: the signature (`DOST0002`; `DOST0001` from 0.2.x is read too), the
//! payload's length and its CRC-32C, both big-endian, then the CRC-32C of those 16 bytes. The payload is the JSON
//! of an [`Entry`].

use crate::entry::Entry;
use crate::seam;
use crate::sync::{sync_dir, sync_file, sync_journal_data, SyncDirError};
use dostoevsky_format::crc32c;
use dostoevsky_format::recordscan::{RecordScanner, Scanned};
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Component, Path, PathBuf};

#[cfg(test)]
thread_local! {
    /// How many entries this thread has read from a journal by their location. A test of a lookup counts them.
    pub(crate) static READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub const MAX_FRAME: usize = 4 << 20;
pub const FRAME_HEADER: usize = 20;
pub const SIGNATURE: &[u8; 8] = b"DOST0002";
pub const SIGNATURE_V1: &[u8; 8] = b"DOST0001";

/// What `frame_at` found. Go's `Damage` constants.
pub const DAMAGE_NONE: &str = "";
pub const DAMAGE_TORN_TAIL: &str = "torn-tail";
pub const DAMAGE_HEADER: &str = "header";
pub const DAMAGE_LENGTH: &str = "length";
pub const DAMAGE_CHECKSUM: &str = "checksum";
pub const DAMAGE_ENTRY: &str = "entry";

#[derive(Debug)]
pub enum JournalError {
    /// The system refused something.
    Io(io::Error),
    /// A test's point fired.
    Injected(seam::Injected),
    /// Go's `ErrIncompleteBackup`: the directory holds `.journal.tmp` and no `journal.v1`.
    IncompleteBackup(PathBuf),
    /// Another process holds the directory. Go's "lock data directory".
    Locked(io::Error),
    /// Go's `ErrJournalFull`, which is also `ErrLimit`.
    Full,
    /// Go's `ErrLimit`: the entry is larger than a frame may be.
    Limit,
    /// The entry cannot be written as JSON.
    Marshal(String),
    /// An earlier write or sync failed. The journal refuses everything until it is opened again, because what
    /// the file holds is not known. Go's "journal write requires reopen".
    Failed(String),
    /// Retention replaced the journal file and a step after that failed: the directory entry may not be durable,
    /// or the old file could not be released. The journal refuses everything until it is opened again.
    Replaced(String),
    /// What recovery found in the file, with Go's text.
    Corrupt(String),
    /// A payload that recovery verified and that is not an entry. Go's text has the JSON decoder's own words after
    /// the prefix.
    Entry { at: u64, why: String },
    /// The same found by `read`, which gives the reason alone, as Go's `read` returns the decoder's error as it is.
    Decode(String),
    /// A write to a journal that held frames when it was opened and has not been recovered. Where the next frame
    /// goes is known only after `recover`, so a write before it would land on frames already acknowledged. Go has
    /// no such error: its journal is internal and its one caller always recovers first.
    NotRecovered,
    /// A callback of `recover` refused a frame.
    Replay { at: u64, why: String },
}

impl std::fmt::Display for JournalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JournalError::Io(e) => f.write_str(&crate::errors::go_io_text(e)),
            JournalError::Injected(e) => e.fmt(f),
            JournalError::IncompleteBackup(dir) => write!(
                f,
                "incomplete backup directory: {} holds .journal.tmp and no journal.v1",
                dir.display()
            ),
            JournalError::Locked(e) => write!(f, "lock data directory: {}", crate::errors::go_io_text(e)),
            JournalError::Full => f.write_str("size limit exceeded: the journal is at its size cap"),
            JournalError::Limit => f.write_str("size limit exceeded"),
            JournalError::Marshal(why) => f.write_str(why),
            JournalError::Failed(why) => write!(f, "journal write requires reopen: {why}"),
            JournalError::Replaced(why) => f.write_str(why),
            JournalError::Corrupt(what) => f.write_str(what),
            JournalError::Entry { at, why } => write!(f, "frame at {at}: {why}"),
            JournalError::Decode(why) => f.write_str(why),
            JournalError::NotRecovered => {
                f.write_str("journal write before recovery: the journal holds frames and has not been recovered")
            }
            JournalError::Replay { at, why } => write!(f, "replay at {at}: {why}"),
        }
    }
}

impl std::error::Error for JournalError {}

impl From<io::Error> for JournalError {
    fn from(e: io::Error) -> JournalError {
        JournalError::Io(e)
    }
}

impl From<SyncDirError> for JournalError {
    fn from(e: SyncDirError) -> JournalError {
        match e {
            SyncDirError::Injected(e) => JournalError::Injected(e),
            SyncDirError::Io(e) => JournalError::Io(e),
        }
    }
}

pub type Result<T> = std::result::Result<T, JournalError>;

/// Where a frame's payload is: its position in the file and its length.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Location {
    pub at: i64,
    pub size: i64,
}

/// The incomplete tail that recovery cut off. Go's `Truncation`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Truncation {
    pub at: i64,
    pub bytes: i64,
}

mod sys {
    extern "C" {
        pub fn flock(fd: i32, operation: i32) -> i32;
        pub fn access(path: *const std::ffi::c_char, mode: i32) -> i32;
        pub fn getuid() -> u32;
        pub fn geteuid() -> u32;
        pub fn getgid() -> u32;
        pub fn getegid() -> u32;
    }
    pub const LOCK_EX: i32 = 2;
    pub const LOCK_NB: i32 = 4;
    pub const W_OK: i32 = 2;
    pub const EPERM: i32 = 1;
    pub const EACCES: i32 = 13;
}

/// An exclusive advisory lock that does not wait. Go's `syscall.Flock(fd, LOCK_EX|LOCK_NB)`.
pub(crate) fn lock_exclusive(file: &File) -> io::Result<()> {
    // SAFETY: the descriptor is open for as long as `file` is borrowed, and flock takes two integers.
    if unsafe { sys::flock(file.as_raw_fd(), sys::LOCK_EX | sys::LOCK_NB) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Go's `filepath.Clean`, for the command-line tools: `filepath.Join` cleans the path it makes.
pub fn clean_path(path: &Path) -> PathBuf {
    clean(path)
}

/// Go's `filepath.Join(dir, name)`: the two joined and then cleaned, so a `..` in `dir` takes the name before
/// it away in the text and is never given to the system. `link/../store` joined with `journal.v1` is
/// `store/journal.v1`, whatever `link` points at. Every file of a store is reached through this, as in Go.
pub fn join(dir: &Path, name: impl AsRef<Path>) -> PathBuf {
    clean(&dir.join(name))
}

/// The directory to open in order to sync the entries made in `dir`. Files are made at paths from [`join`],
/// which cleans them, so `dir` as spelled can be another directory. The empty path stays empty, and is refused
/// as before. Go's `syncPath`.
pub(crate) fn sync_path(dir: &Path) -> PathBuf {
    if dir.as_os_str().is_empty() {
        PathBuf::new()
    } else {
        clean(dir)
    }
}

/// Go's `os.Remove`: removes a file, or a directory that is empty. The name is unlinked; if that fails it is
/// removed as a directory; and if that fails too the error is the second one, unless the second only says the
/// name is no directory. The error names the operation and the path, as Go's `*PathError` prints it.
pub fn remove(path: &Path) -> std::io::Result<()> {
    const ENOTDIR: i32 = 20;
    let Err(unlinked) = std::fs::remove_file(path) else {
        return Ok(());
    };
    let Err(removed) = std::fs::remove_dir(path) else {
        return Ok(());
    };
    let e = if removed.raw_os_error() == Some(ENOTDIR) {
        unlinked
    } else {
        removed
    };
    Err(crate::errors::named("remove", path, e))
}

/// Go's `filepath.Dir`: the cleaned path without its last name; `.` for a single name, the root for the root.
pub(crate) fn dir_of(path: &Path) -> PathBuf {
    let path = clean(path);
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
        Some(_) => PathBuf::from("."),
        None => path,
    }
}

/// Go's `filepath.Clean`: no `.`, and each `..` taken with the name before it. A `..` with no name before it stays
/// in a relative path and is dropped at the root. A path with nothing left is `.`.
pub(crate) fn clean(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::CurDir => {}
            Component::ParentDir => match out.components().next_back() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                Some(Component::RootDir) => {}
                _ => out.push(".."),
            },
            other => out.push(other),
        }
    }
    if out.as_os_str().is_empty() {
        out.push(".");
    }
    out
}

fn parent_of(p: &Path) -> Option<&Path> {
    p.parent().filter(|parent| !parent.as_os_str().is_empty())
}

/// Whether the failure to sync `dir` can be passed over: this user cannot create entries in it, so no earlier
/// start of this program left one unsynced. Go's `cannotHaveCreated`.
fn cannot_have_created(dir: &Path, err: &io::Error) -> bool {
    // By kind, not by number: `errors::named` keeps the kind of the system's error and drops its number.
    if err.kind() == io::ErrorKind::ReadOnlyFilesystem {
        return true;
    }
    // access(2) answers for the real identity, not the one that opens files.
    // SAFETY: the four calls take no arguments and cannot fail.
    let one_identity = unsafe { sys::getuid() == sys::geteuid() && sys::getgid() == sys::getegid() };
    if !one_identity {
        return false;
    }
    let Ok(path) = std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(dir.as_os_str())) else {
        return false;
    };
    // SAFETY: `path` is a NUL-terminated string that lives across the call.
    let denied = unsafe { sys::access(path.as_ptr(), sys::W_OK) } != 0
        && matches!(
            io::Error::last_os_error().raw_os_error(),
            Some(sys::EACCES | sys::EPERM)
        );
    err.kind() == io::ErrorKind::PermissionDenied && denied
}

/// Creates `dir` and any missing parents, then syncs every directory above `dir` on the same file system, so
/// that a crash of the host cannot lose the entry of a directory that holds acknowledged data. All levels are
/// synced on every call, not only new ones: an earlier start may have stopped, or failed a sync, part of the way.
/// A failed sync is passed over only where this user could not have created the entry. Go's `mkdirDurable`.
pub fn mkdir_durable(dir: &Path) -> Result<()> {
    let abs = clean(&std::path::absolute(dir)?);
    let mut created = 0;
    let mut p = abs.as_path();
    while let Some(parent) = parent_of(p) {
        match std::fs::metadata(p) {
            Ok(_) => break,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        created += 1;
        p = parent;
    }
    crate::goos::mkdir_all(&abs)?;
    let real = std::fs::canonicalize(&abs)?;
    let home = std::fs::metadata(&real)?.dev();
    let mut level = 0;
    let mut p = real.as_path();
    while let Some(parent) = parent_of(p) {
        if std::fs::metadata(parent)?.dev() != home {
            break; // a mount point: nothing above it was created for this directory
        }
        match sync_dir(parent) {
            Ok(()) => {}
            Err(SyncDirError::Io(e)) if level >= created && cannot_have_created(parent, &e) => {}
            Err(e) => return Err(e.into()),
        }
        level += 1;
        p = parent;
    }
    Ok(())
}

/// What `recover` calls for a frame that is a plain record: what the scan found and where the payload is. An
/// error stops the recovery; its text follows "replay at N: ".
pub type OnRecord<'a> = dyn FnMut(Scanned<'_>, Location) -> std::result::Result<(), String> + 'a;
/// What `recover` calls for every other frame.
pub type OnEntry<'a> = dyn FnMut(Entry, Location) -> std::result::Result<(), String> + 'a;

pub struct Journal {
    /// The canonical `journal.v1`.
    path: PathBuf,
    file: File,
    _lock: File,
    owner_pid: u32,
    /// Where the next frame goes: the end of the last frame that verified.
    end: i64,
    /// False for a journal that held bytes when it was opened, until `recover` has succeeded. Until then `end` is
    /// not where the frames end, and nothing may be written.
    recovered: bool,
    failed: Option<String>,
    /// Why the journal stopped after retention replaced its file, if it did.
    replaced: Option<String>,
    /// The file holds at least one frame with the current signature.
    fenced: bool,
    /// True once the file's size and metadata were made durable with a full sync. Until then appends use a full
    /// sync; afterwards a sync of the data.
    synced: bool,
    /// The incomplete tail recovery cut off, if any.
    torn: Truncation,
    /// How much of the file recovery reads at a time. Go's `replayChunk`, which its tests lower.
    replay_chunk: usize,
}

impl Drop for Journal {
    fn drop(&mut self) {
        // A fork can keep these file descriptions alive after the writer closes.
        // Only the process that opened the journal can release its shared locks.
        if std::process::id() == self.owner_pid {
            let _ = self.file.unlock();
            let _ = self._lock.unlock();
        }
    }
}

fn open_private(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .map_err(|e| crate::errors::named("open", path, e))
}

/// Opens the journal of `dir`, creating the directory and the file as needed. One descriptor on `journal.lock`
/// and one on the journal hold advisory locks for as long as the journal is open. Go's `openJournal`.
pub fn open_journal(dir: &Path) -> Result<Journal> {
    mkdir_durable(dir)?;
    let path = join(dir, "journal.v1");
    if matches!(std::fs::metadata(&path), Err(e) if e.kind() == io::ErrorKind::NotFound)
        && std::fs::metadata(join(dir, ".journal.tmp")).is_ok()
    {
        return Err(JournalError::IncompleteBackup(dir.to_path_buf()));
    }
    let lock = open_private(&join(dir, "journal.lock"))?;
    lock_exclusive(&lock).map_err(JournalError::Locked)?;
    let file = open_private(&path)?;
    lock_exclusive(&file).map_err(JournalError::Locked)?;
    let written = sync_path(dir);
    let opened = File::open(&written).map_err(|e| crate::errors::named("open", &written, e))?;
    sync_file(&opened, &written)?;
    // An empty file has nothing to recover and can be written at once.
    let recovered = file.metadata()?.len() == 0;
    Ok(Journal {
        path,
        file,
        _lock: lock,
        owner_pid: std::process::id(),
        end: 0,
        recovered,
        failed: None,
        replaced: None,
        fenced: false,
        synced: false,
        torn: Truncation::default(),
        replay_chunk: 1 << 20,
    })
}

/// Appends the frame of `e` to `dst`, unless the payload is larger than a frame may be or `dst` would pass
/// `limit` bytes. Go's `appendEncodedFrame`. On an error `dst` is as it was.
pub fn append_encoded_frame(dst: &mut Vec<u8>, e: &Entry, limit: usize) -> Result<()> {
    let payload = e.marshal().map_err(|e| JournalError::Marshal(e.0))?;
    if payload.len() > MAX_FRAME || dst.len() + FRAME_HEADER + payload.len() > limit {
        return Err(JournalError::Limit);
    }
    let start = dst.len();
    dst.extend_from_slice(SIGNATURE);
    dst.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    dst.extend_from_slice(&crc32c::checksum(&payload).to_be_bytes());
    let header_crc = crc32c::checksum(&dst[start..start + 16]);
    dst.extend_from_slice(&header_crc.to_be_bytes());
    dst.extend_from_slice(&payload);
    Ok(())
}

/// Go's `encodeFrame`.
pub fn encode_frame(e: &Entry) -> Result<Vec<u8>> {
    let mut frame = Vec::new();
    append_encoded_frame(&mut frame, e, MAX_FRAME + FRAME_HEADER)?;
    Ok(frame)
}

/// Whether 20 bytes are a frame header: a known signature and a header check that matches. Go's `validHeader`.
pub fn valid_header(h: &[u8]) -> bool {
    (&h[..8] == SIGNATURE || &h[..8] == SIGNATURE_V1) && be32(&h[16..]) == crc32c::checksum(&h[..16])
}

fn be32(b: &[u8]) -> u32 {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

/// Go's `ReadAt`: fills the buffer from `at`, or reports how much the file had and that it ended.
fn read_at(file: &File, buf: &mut [u8], at: u64) -> io::Result<usize> {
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

fn read_exact_at(file: &File, buf: &mut [u8], at: u64) -> io::Result<()> {
    if read_at(file, buf, at)? < buf.len() {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

/// Checks the frame that starts at `off`. Returns the frame's whole length and no damage, or zero and the damage
/// found there. Go's `frameAt`.
pub fn frame_at(file: &File, off: i64, size: i64) -> io::Result<(i64, &'static str)> {
    let mut h = [0u8; FRAME_HEADER];
    if size - off < FRAME_HEADER as i64 {
        return Ok((0, DAMAGE_TORN_TAIL));
    }
    read_exact_at(file, &mut h, off as u64)?;
    if !valid_header(&h) {
        return Ok((0, DAMAGE_HEADER));
    }
    let n = be32(&h[8..]) as usize;
    if n > MAX_FRAME || n == 0 {
        return Ok((0, DAMAGE_LENGTH));
    }
    let total = (FRAME_HEADER + n) as i64;
    if off + total > size {
        return Ok((0, DAMAGE_TORN_TAIL));
    }
    let mut payload = vec![0u8; n];
    read_exact_at(file, &mut payload, off as u64 + FRAME_HEADER as u64)?;
    if crc32c::checksum(&payload) != be32(&h[12..]) {
        return Ok((0, DAMAGE_CHECKSUM));
    }
    if Entry::unmarshal(&payload).is_err() {
        return Ok((0, DAMAGE_ENTRY));
    }
    Ok((total, DAMAGE_NONE))
}

/// Counts the frames that verify anywhere from `off` on, by looking for their signature. Go's `laterFrames`.
pub fn later_frames(file: &File, mut off: i64, size: i64) -> io::Result<usize> {
    let mark = &SIGNATURE[..7]; // both versions begin the same
    let mut window = vec![0u8; 64 << 10];
    let mut count = 0;
    while off + mark.len() as i64 <= size {
        let n = read_at(file, &mut window, off as u64)?;
        let Some(i) = window[..n].windows(mark.len()).position(|w| w == mark) else {
            if n < window.len() {
                break;
            }
            off += (n - mark.len() + 1) as i64; // the mark may straddle two windows
            continue;
        };
        off += i as i64;
        let (total, damage) = frame_at(file, off, size)?;
        if damage == DAMAGE_NONE {
            count += 1;
            off += total;
        } else {
            off += 1;
        }
    }
    Ok(count)
}

impl Journal {
    /// The canonical `journal.v1`.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Where the next frame goes: the end of the last frame that verified. Zero until `recover` has run.
    pub fn end(&self) -> i64 {
        self.end
    }

    /// Whether the file holds at least one frame with the current signature.
    pub fn fenced(&self) -> bool {
        self.fenced
    }

    /// The incomplete tail recovery cut off, if any.
    pub fn torn(&self) -> Truncation {
        self.torn
    }

    /// The open file, for the node: a segmented store keeps its format marker at the start of it.
    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    /// The error every write gets from a journal that has stopped, if it has. Go's `j.failed`. A segmented
    /// store's journal file holds its marker and is never recovered; that is not a failure.
    pub(crate) fn check(&self) -> Result<()> {
        match (&self.replaced, &self.failed) {
            (Some(why), _) => Err(JournalError::Replaced(why.clone())),
            (None, Some(why)) => Err(JournalError::Failed(why.clone())),
            (None, None) => Ok(()),
        }
    }

    /// Puts the file retention wrote in this journal's place, and returns the file it replaces. The caller has
    /// renamed the new file onto the journal's path. Go builds a second `journal` on the temporary file, with
    /// `fenced` and `synced` set, and hands it the lock of the first.
    pub(crate) fn replace(&mut self, file: File, end: i64) -> File {
        self.end = end;
        (self.fenced, self.synced, self.recovered) = (true, true, true);
        self.torn = Truncation::default();
        std::mem::replace(&mut self.file, file)
    }

    /// Stops the journal after a replacement whose last steps failed.
    pub(crate) fn stop_replaced(&mut self, why: String) {
        self.replaced = Some(why);
    }

    /// Whether the journal can be written: it was empty when opened, or `recover` has succeeded.
    pub fn recovered(&self) -> bool {
        self.recovered
    }

    /// Sets how much of the file recovery reads at a time, at least one byte.
    pub fn set_replay_chunk(&mut self, bytes: usize) {
        self.replay_chunk = bytes.max(1);
    }

    /// Appends one entry. Go's `append`.
    pub fn append(&mut self, e: &Entry) -> Result<Location> {
        self.append_within(e, 0)
    }

    /// Appends `e` unless that would take the journal past `ceiling` bytes (zero: no ceiling).
    pub fn append_within(&mut self, e: &Entry, ceiling: i64) -> Result<Location> {
        self.check_failed()?;
        let frame = encode_frame(e)?;
        if ceiling > 0 && self.end + frame.len() as i64 > ceiling {
            return Err(JournalError::Full);
        }
        let loc = Location {
            at: self.end + FRAME_HEADER as i64,
            size: (frame.len() - FRAME_HEADER) as i64,
        };
        self.write_frames(&frame)?;
        Ok(loc)
    }

    /// Refuses a write to a journal that has stopped, or that has frames and has not been recovered.
    fn check_failed(&self) -> Result<()> {
        if let Some(why) = &self.replaced {
            return Err(JournalError::Replaced(why.clone()));
        }
        match &self.failed {
            Some(why) => Err(JournalError::Failed(why.clone())),
            None if !self.recovered => Err(JournalError::NotRecovered),
            None => Ok(()),
        }
    }

    /// Writes whole frames at the end and makes them durable. Any failure, a test's point included, leaves the
    /// journal refusing every later call: what the file holds is then not known. Go's `writeFrames`.
    pub fn write_frames(&mut self, frames: &[u8]) -> Result<()> {
        self.check_failed()?;
        let written = (|| -> Result<()> {
            seam::at("journal.write").map_err(JournalError::Injected)?;
            self.file.write_all_at(frames, self.end as u64)?;
            seam::at("journal.sync").map_err(JournalError::Injected)?;
            if self.synced {
                sync_journal_data(&self.file, &self.path)?;
            } else {
                sync_file(&self.file, &self.path)?;
                self.synced = true;
            }
            Ok(())
        })();
        if let Err(e) = written {
            let why = e.to_string();
            self.failed = Some(why.clone());
            return Err(JournalError::Failed(why));
        }
        self.end += frames.len() as i64;
        self.fenced = true;
        Ok(())
    }

    /// Reads the entry whose payload is at `loc`, checking the frame around it. Go's `read`.
    pub fn read(&self, loc: Location) -> Result<Entry> {
        #[cfg(test)]
        READS.with(|reads| reads.set(reads.get() + 1));
        let mut b = vec![0u8; loc.size as usize + FRAME_HEADER];
        read_exact_at(&self.file, &mut b, (loc.at - FRAME_HEADER as i64) as u64)?;
        if !valid_header(&b[..FRAME_HEADER])
            || be32(&b[8..]) as i64 != loc.size
            || be32(&b[12..]) != crc32c::checksum(&b[FRAME_HEADER..])
        {
            return Err(JournalError::Corrupt("journal checksum mismatch".into()));
        }
        Entry::unmarshal(&b[FRAME_HEADER..]).map_err(JournalError::Decode)
    }

    /// Reads the file from the start, frame by frame, and leaves `end` after the last frame that verifies. An
    /// incomplete last frame is cut off and reported in `torn`, unless frames that verify follow it: then nothing
    /// is cut and the journal is refused. Anything else that does not verify is an error and the file is left
    /// alone.
    ///
    /// A frame that is a plain record goes to `record`, when one is given, without being decoded in full; every
    /// other frame is decoded and goes to `apply`. Go's `recover`.
    pub fn recover(&mut self, mut record: Option<&mut OnRecord<'_>>, apply: &mut OnEntry<'_>) -> Result<()> {
        let size = self.file.metadata()?.len() as i64;
        if size == 0 {
            return Ok(());
        }
        let mut buf: Vec<u8> = Vec::new();
        let mut buf_at: i64 = 0;
        let mut scan = RecordScanner::default();
        while self.end < size {
            let at = self.end;
            let h = window(
                &self.file,
                &mut buf,
                &mut buf_at,
                self.replay_chunk,
                size,
                at,
                FRAME_HEADER,
            )?;
            if h.len() < FRAME_HEADER {
                break;
            }
            if !valid_header(h) {
                return Err(JournalError::Corrupt(format!("invalid journal header at {at}")));
            }
            let n = be32(&h[8..]) as usize;
            if n > MAX_FRAME || n == 0 {
                return Err(JournalError::Corrupt(format!("invalid frame length at {at}")));
            }
            let loc = Location {
                at: at + FRAME_HEADER as i64,
                size: n as i64,
            };
            let next = loc.at + n as i64;
            if next > size {
                let later = later_frames(&self.file, at + 1, size)?;
                if later > 0 {
                    return Err(JournalError::Corrupt(format!(
                        "frame at {at} announces more bytes than remain, yet {later} frames that verify follow: not truncating"
                    )));
                }
                break;
            }
            let v2 = &h[..8] == SIGNATURE;
            let want_crc = be32(&h[12..]);
            let frame = window(
                &self.file,
                &mut buf,
                &mut buf_at,
                self.replay_chunk,
                size,
                at,
                FRAME_HEADER + n,
            )
            .map_err(|e| io::Error::new(e.kind(), format!("frame at {at}: {e}")))?;
            if frame.len() < FRAME_HEADER + n {
                return Err(JournalError::Corrupt(format!("frame at {at}: unexpected EOF")));
            }
            let payload = &frame[FRAME_HEADER..];
            if crc32c::checksum(payload) != want_crc {
                return Err(JournalError::Corrupt(format!(
                    "frame at {at}: journal checksum mismatch"
                )));
            }
            let replay = |why| JournalError::Replay { at: at as u64, why };
            let scanned = match record.as_mut() {
                Some(_) => scan.scan(payload),
                None => None,
            };
            match (scanned, record.as_mut()) {
                (Some(found), Some(record)) => record(found, loc).map_err(replay)?,
                _ => {
                    let e = Entry::unmarshal(payload).map_err(|why| JournalError::Entry { at: at as u64, why })?;
                    apply(e, loc).map_err(replay)?;
                }
            }
            if v2 {
                self.fenced = true;
            }
            self.end = next;
        }
        if self.end != size {
            self.torn = Truncation {
                at: self.end,
                bytes: size - self.end,
            };
            self.file
                .set_len(self.end as u64)
                .map_err(|e| crate::errors::named("truncate", &self.path, e))?;
        }
        sync_file(&self.file, &self.path)?;
        self.synced = true;
        self.recovered = true;
        Ok(())
    }

    /// Closes the journal and gives up its locks. Go's `close`; the descriptors close when the value is dropped.
    pub fn close(self) {}
}

/// The `need` bytes at `at`, or as many as the file has, read through a buffer of at least `chunk` bytes.
fn window<'a>(
    file: &File,
    buf: &'a mut Vec<u8>,
    buf_at: &mut i64,
    chunk: usize,
    size: i64,
    at: i64,
    need: usize,
) -> io::Result<&'a [u8]> {
    if at >= *buf_at && at + need as i64 <= *buf_at + buf.len() as i64 {
        let from = (at - *buf_at) as usize;
        return Ok(&buf[from..from + need]);
    }
    let want = (chunk.max(need) as i64).min(size - at) as usize;
    buf.resize(want, 0);
    *buf_at = at;
    match read_at(file, buf, at as u64) {
        // The file was `size` bytes when recovery began, so there are bytes here unless it shrank meanwhile. Go's
        // ReadAt reports the end of the file then, and recovery stops with that error instead of cutting the
        // journal at this place.
        Ok(0) => {
            buf.clear();
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF"));
        }
        Ok(n) => buf.truncate(n),
        Err(e) => {
            buf.clear();
            return Err(e);
        }
    }
    let have = need.min(buf.len());
    Ok(&buf[..have])
}

#[cfg(test)]
mod tests {
    #[test]
    fn paths_are_cleaned_as_go_cleans_them() {
        // Each pair is a path and what Go's `filepath.Clean` answers for it.
        for (path, want) in [
            ("", "."),
            (".", "."),
            ("./", "."),
            ("a/..", "."),
            ("..", ".."),
            ("../copy", "../copy"),
            ("../../copy/", "../../copy"),
            ("./../copy", "../copy"),
            ("a/../../copy", "../copy"),
            ("../a/../copy", "../copy"),
            ("a//b/./../copy", "a/copy"),
            ("/", "/"),
            ("/..", "/"),
            ("/../copy", "/copy"),
            ("/a/b/../../../copy", "/copy"),
        ] {
            let got = super::clean(std::path::Path::new(path));
            // Compared as text: two paths can be equal as `Path`s and still differ.
            assert_eq!(got.as_os_str(), want, "{path:?}");
        }
    }

    use super::window;

    #[test]
    fn owner_close_releases_locks_with_duplicated_descriptors() {
        let dir = std::env::temp_dir().join(format!("dostoevsky-journal-locks-{}", std::process::id()));
        let journal = super::open_journal(&dir).unwrap();
        // Like fork, duplication keeps the same open file descriptions alive.
        let inherited_lock = journal._lock.try_clone().unwrap();
        let inherited_file = journal.file.try_clone().unwrap();
        assert!(matches!(super::open_journal(&dir), Err(super::JournalError::Locked(_))));

        journal.close();
        let reopened = super::open_journal(&dir);
        drop((inherited_lock, inherited_file));
        let _ = std::fs::remove_dir_all(&dir);
        reopened.unwrap().close();
    }

    #[test]
    fn a_file_that_ends_before_its_size_is_an_error_not_a_torn_tail() {
        let _turn = crate::seam::test_turn();
        let path = std::env::temp_dir().join(format!("dostoevsky-journal-window-{}", std::process::id()));
        std::fs::write(&path, [7u8; 10]).unwrap();
        let file = std::fs::File::open(&path).unwrap();
        let (mut buf, mut buf_at) = (Vec::new(), 0);
        // The file was 100 bytes when recovery measured it and is 10 now.
        // Bytes that are there are returned, fewer than asked for: a torn tail, which recovery cuts.
        let some = window(&file, &mut buf, &mut buf_at, 64, 100, 4, 20).unwrap().to_vec();
        assert_eq!(some, [7u8; 6]);
        // No bytes at all where the size said there were some: Go's ReadAt reports the end of the file, and
        // recovery returns that instead of cutting the journal there.
        let none = window(&file, &mut buf, &mut buf_at, 64, 100, 50, 20).unwrap_err();
        assert_eq!(
            (none.kind(), none.to_string().as_str()),
            (std::io::ErrorKind::UnexpectedEof, "EOF")
        );
        let at_the_end = window(&file, &mut buf, &mut buf_at, 64, 100, 10, 20).unwrap_err();
        assert_eq!(at_the_end.to_string(), "EOF");
        let _ = std::fs::remove_file(&path);
    }
}
