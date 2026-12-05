//! Mirrors `repair.go`.
//!
//! Opening never guesses about damage: a frame that does not verify stops recovery. `inspect_journal` and
//! `repair_journal` are the explicit way on from there, for an operator, with the application stopped.

use crate::errors::{Error, Kind, Result};
use crate::journal::join;
use crate::journal::{frame_at, later_frames, open_journal, sync_path, Journal, DAMAGE_ENTRY, DAMAGE_NONE};
use crate::node::{from_io, from_journal, path_error};
use crate::seam;
use crate::segmented_node::SEGMENT_MARKER;
use crate::sync::sync_file;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

/// What a workflow store's journal file begins with. Go's `workflowMagic`.
const WORKFLOW_MAGIC: &[u8] = b"DOST-WORKFLOW-02\n";

/// Go's `ErrSegmentedJournal`: the legacy inspection or repair was given a segmented store.
pub fn segmented_journal() -> Error {
    Error::new(
        Kind::SegmentedJournal,
        "use VerifySegments to inspect a segmented store",
    )
}

/// Go's `errWorkflowStore`, which matches `ErrSegmentedJournal` and says what applies.
fn workflow_store() -> Error {
    Error::new(
        Kind::SegmentedJournal,
        "this is a workflow store: only the workflow package opens it, and there is no separate inspection tool",
    )
}

/// Go's `ErrLaterFrames`: frames that verify follow the damage, so truncating would discard writes that were very
/// likely acknowledged.
pub fn later_frames_follow() -> Error {
    Error::new(Kind::LaterFrames, "frames that verify follow the damage")
}

/// Go's `ErrNotRepairable`: damage that truncation is not the answer to.
pub fn not_repairable() -> Error {
    Error::new(Kind::NotRepairable, "this damage is not repaired by truncating")
}

/// A journal at the level of its frames. It is not replayed. Go's `JournalReport`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournalReport {
    /// Bytes in the journal.
    pub size: i64,
    /// Bytes before the first frame that does not verify.
    pub good_bytes: i64,
    /// Frames in those bytes.
    pub frames: i64,
    /// One of the `DAMAGE_` constants of the journal.
    pub damage: &'static str,
    /// Frames that verify, found after the damage.
    pub later_frames: i64,
    /// Set by `repair_journal`: the file that holds the bytes it removed.
    pub quarantine: Option<PathBuf>,
}

/// Go's `RepairOptions`.
#[derive(Debug, Clone, Copy, Default)]
pub struct RepairOptions {
    /// Allows truncating although frames that verify follow the damage.
    pub discard_later_frames: bool,
}

/// Takes the locks opening takes, so it fails while a node has the directory open. It creates nothing in a
/// directory that holds no journal. Go's `openForRepair`.
pub(crate) fn open_for_repair(dir: &Path) -> Result<Journal> {
    let journal = join(dir, "journal.v1");
    if let Err(e) = std::fs::metadata(&journal) {
        let why = path_error("stat", &journal, &e);
        return Err(Error::other(format!("no journal to inspect: {}", why.message())));
    }
    let j = open_journal(dir).map_err(from_journal)?;
    let mut marker = [0u8; SEGMENT_MARKER.len()];
    let mut held = 0;
    while held < marker.len() {
        match j.file().read_at(&mut marker[held..], held as u64) {
            Ok(0) => break,
            Ok(n) => held += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(from_io(e)),
        }
    }
    if marker.starts_with(WORKFLOW_MAGIC) {
        return Err(workflow_store());
    }
    if marker == SEGMENT_MARKER.as_bytes() {
        return Err(segmented_journal());
    }
    Ok(j)
}

/// Go's `inspect`. An error comes with what had been found before it.
pub(crate) fn inspect(file: &File) -> (JournalReport, Result<()>) {
    let mut r = JournalReport::default();
    match file.metadata() {
        Ok(info) => r.size = info.len() as i64,
        Err(e) => return (r, Err(from_io(e))),
    }
    while r.good_bytes < r.size {
        match frame_at(file, r.good_bytes, r.size) {
            Err(e) => return (r, Err(from_io(e))),
            Ok((_, damage)) if damage != DAMAGE_NONE => {
                r.damage = damage;
                break;
            }
            Ok((total, _)) => {
                r.good_bytes += total;
                r.frames += 1;
            }
        }
    }
    if r.damage != DAMAGE_NONE {
        // Also behind a torn tail: a wrong length looks like one.
        match later_frames(file, r.good_bytes + 1, r.size) {
            Ok(count) => r.later_frames = count as i64,
            Err(e) => return (r, Err(from_io(e))),
        }
    }
    (r, Ok(()))
}

/// Reports on the journal in `dir` without changing the journal. The directory must not be open. Like opening,
/// it takes the directory's lock, so it needs write permission there: it creates `journal.lock` if that is
/// missing and syncs the directory. Go's `InspectJournal`.
pub fn inspect_journal(dir: &Path) -> (JournalReport, Result<()>) {
    match open_for_repair(dir) {
        Ok(j) => inspect(j.file()),
        Err(e) => (JournalReport::default(), Err(e)),
    }
}

/// Truncates the journal in `dir` after its last frame that verifies, having first copied everything it removes
/// to a new file beside the journal and synced it. Records and checkpoints in the removed bytes are gone from the
/// journal, including, possibly, acknowledged ones: the damaged frame itself may have been acknowledged. It does
/// nothing to a sound journal, and refuses damage that is not a truncation's to repair, and frames that follow
/// the damage unless told to discard them. The report comes with the error. Go's `RepairJournal`.
pub fn repair_journal(dir: &Path, o: RepairOptions) -> (JournalReport, Result<()>) {
    let j = match open_for_repair(dir) {
        Ok(j) => j,
        Err(e) => return (JournalReport::default(), Err(e)),
    };
    let (mut r, inspected) = inspect(j.file());
    if inspected.is_err() || r.damage == DAMAGE_NONE {
        return (r, inspected);
    }
    if r.damage == DAMAGE_ENTRY {
        return (r, Err(not_repairable()));
    }
    if r.later_frames > 0 && !o.discard_later_frames {
        return (r, Err(later_frames_follow()));
    }
    let name = join(dir, format!("journal.v1.damaged-{}", seam::now_nanos()));
    if let Err(e) = copy_durably(dir, &name, j.file(), r.good_bytes, r.size - r.good_bytes) {
        let why = format!("journal left unchanged, the copy of the removed bytes failed: {e}");
        return (r, Err(Error::other(why)));
    }
    r.quarantine = Some(name.clone());
    let journal = join(dir, "journal.v1");
    let cut = j
        .file()
        .set_len(r.good_bytes as u64)
        .map_err(|e| crate::errors::named("truncate", &journal, e))
        .and_then(|()| sync_file(j.file(), &journal));
    if let Err(e) = cut {
        // The copy is complete and synced; whether the cut is durable is not known.
        let why = format!(
            "truncating at {} after copying the removed bytes to {}: {e}",
            r.good_bytes,
            name.display()
        );
        return (r, Err(Error::other(why)));
    }
    (r, Ok(()))
}

/// Writes `size` bytes of `src` from `at` to a new file in `dir`, and syncs the file and the directory. Go's
/// `copyDurably`.
pub(crate) fn copy_durably(dir: &Path, name: &Path, src: &File, mut at: i64, size: i64) -> std::io::Result<()> {
    let mut out = OpenOptions::new().write(true).create_new(true).mode(0o600).open(name)?;
    let end = at + size;
    let mut buf = vec![0u8; 32 << 10];
    while at < end {
        let want = buf.len().min((end - at) as usize);
        let n = src.read_at(&mut buf[..want], at as u64)?;
        if n == 0 {
            break; // the source ends early: Go's `io.Copy` copies what there is
        }
        out.write_all(&buf[..n])?;
        at += n as i64;
    }
    // Go closes the copy whatever the sync gave, and reports a close that fails.
    crate::sync::closing(sync_file(&out, name), out, name, false)?;
    let written = sync_path(dir);
    let opened = File::open(&written).map_err(|e| crate::errors::named("open", &written, e))?;
    sync_file(&opened, &written)
}
