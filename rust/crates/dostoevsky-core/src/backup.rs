//! Mirrors `backup.go`: a snapshot of an open node in a new directory, and the check of a segmented store's
//! physical log.

use crate::entry::{self, Entry, RetentionSeed};
use crate::errors::{Error, Kind, Result};
use crate::journal::join;
use crate::journal::{append_encoded_frame, clean, MAX_FRAME};
use crate::node::{closed, from_io, from_journal, from_seg, invalid, slice_of, Context, Inner, Node, Record};
use crate::seam;
use crate::seglayer::{corrupt_log, scan_segment_core, SegLog};
use crate::segmented_node::check_segment_range;
use crate::sync::sync_dir;
use dostoevsky_format::frame3::{nanos_to_time, Record3};
use dostoevsky_format::gojson::to_string_like_go;
use std::collections::BTreeMap;
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

/// Go's `ErrBackupNotDurable`: the backup is complete and readable, but its directory entry may not survive a
/// crash. It can be verified and used; repeat it or sync the parent directory before relying on it.
fn not_durable(why: impl std::fmt::Display) -> Error {
    Error::new(
        Kind::BackupNotDurable,
        format!("backup complete but its directory entry may not be durable: {why}"),
    )
}

fn point(name: &str) -> Result<()> {
    seam::at(name).map_err(|e| Error::other(e.to_string()))
}

fn sync(dir: &Path) -> Result<()> {
    sync_dir(dir).map_err(|e| Error::other(e.to_string()))
}

/// The hidden sibling a snapshot is built in. Unless it is renamed into place, dropping it removes it.
struct Stage {
    path: PathBuf,
    renamed: bool,
}

impl Stage {
    /// Go's `os.MkdirTemp(parent, "." + name + ".backup-")`: a new directory for this user alone, whose name ends
    /// in a number nothing else has.
    fn create(parent: &Path, name: &std::ffi::OsStr) -> std::io::Result<Stage> {
        let clock = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        let mut number = (clock ^ (u64::from(std::process::id()) << 32)) as u32 ^ (clock >> 32) as u32;
        for _ in 0..10_000 {
            let mut hidden = std::ffi::OsString::from(".");
            hidden.push(name);
            hidden.push(format!(".backup-{number}"));
            let path = join(parent, hidden);
            match DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Ok(Stage { path, renamed: false }),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => number = number.wrapping_add(1),
                // Go's `os.MkdirTemp`: when the directory cannot be made because something is missing, and that
                // something is the parent, the error is the one for the parent.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Err(match std::fs::metadata(parent) {
                        Err(missing) if missing.kind() == std::io::ErrorKind::NotFound => {
                            crate::errors::named("stat", parent, missing)
                        }
                        _ => crate::errors::named("mkdir", &path, e),
                    });
                }
                Err(e) => return Err(crate::errors::named("mkdir", &path, e)),
            }
        }
        Err(std::io::Error::from(std::io::ErrorKind::AlreadyExists))
    }
}

impl Drop for Stage {
    fn drop(&mut self) {
        if !self.renamed {
            let _ = crate::goos::remove_all(&self.path);
        }
    }
}

/// What a scan of the retained records hands each record to.
pub(crate) type Visit<'a> = dyn FnMut(&Record3<'_>) -> Result<()> + 'a;

/// Whether something is at `dir`; a link counts, wherever it points. Go's `os.Lstat` and its two outcomes.
fn present(dir: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(dir) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(from_io(e)),
    }
}

/// Builds a snapshot in a hidden sibling of `dir` and renames it into place. Go's `publishSnapshot`.
pub(crate) fn publish_snapshot(dir: &Path, write: impl FnOnce(&Path) -> Result<()>) -> Result<()> {
    let dir = clean(dir);
    let parent = crate::journal::dir_of(&dir);
    if present(&dir)? {
        return Err(Error::new(
            Kind::Exists,
            "backup destination exists: file already exists",
        ));
    }
    let name = dir.file_name().unwrap_or(dir.as_os_str());
    let mut stage = Stage::create(&parent, name).map_err(from_io)?;
    point("backup.write")?;
    write(&stage.path)?;
    sync(&stage.path)?;
    if present(&dir)? {
        return Err(Error::new(
            Kind::Exists,
            "backup destination appeared during the copy: file already exists",
        ));
    }
    point("backup.rename")?;
    std::fs::rename(&stage.path, &dir).map_err(|e| from_io(crate::errors::renamed(&stage.path, &dir, e)))?;
    stage.renamed = true;
    point("backup.syncparent")
        .and_then(|()| sync(&parent))
        .map_err(|e| not_durable(e.message()))
}

impl Node {
    /// Writes a consistent journal snapshot into a new directory. The node remains locked during the copy. The
    /// whole backup is built in a hidden sibling of `dir` (`.<name>.backup-<number>`): `journal.v1` is written
    /// and synced, the sibling is synced, `dir` is checked not to exist, the sibling is renamed to `dir` and the
    /// parent is synced. A crash leaves at most the hidden sibling, never a visible partial or empty `dir`; a
    /// failed backup removes its sibling. If only the final parent sync fails the backup is complete and the
    /// error is the not-durable one.
    ///
    /// `dir` must be a new path that stays under the caller's control until this returns: the existence check and
    /// the rename are two steps, so an empty directory created at exactly that path in between would be replaced.
    /// Go's `Backup`.
    pub fn backup(&self, ctx: &Context, dir: &Path) -> Result<()> {
        let n = self.write_lock();
        if n.closed {
            return Err(closed());
        }
        n.journal().check().map_err(from_journal)?;
        ctx.err()?;
        publish_snapshot(dir, |stage| n.write_backup(ctx, stage))
    }

    /// Reads the physical log and checks frame checksums and the continuity of the retained offsets. It holds
    /// the node's lock for reading, for a consistent view, and can delay writers for as long as the scan takes.
    /// Go's `VerifySegments`.
    pub fn verify_segments(&self, ctx: &Context) -> Result<()> {
        let n = self.read_lock();
        if n.closed {
            return Err(closed());
        }
        let Some(log) = n.seg() else {
            return Err(invalid());
        };
        check_segment_range(log.dir()).map_err(from_seg)?;
        Inner::scan_retained(&log, ctx, None)
    }
}

impl Inner {
    /// Go's `writeBackup`.
    fn write_backup(&self, ctx: &Context, stage: &Path) -> Result<()> {
        let journal = join(stage, "journal.v1");
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&journal)
            .map_err(|e| from_io(crate::errors::named("open", &journal, e)))?;
        if let Some(log) = self.seg() {
            self.export_segments(&log, ctx, &file)?;
        } else {
            let j = self.journal();
            let mut buf = vec![0u8; 128 * 1024];
            let (mut offset, end) = (0i64, j.end());
            let mut out = &file;
            while offset < end {
                ctx.err()?;
                let size = buf.len().min((end - offset) as usize);
                // A journal shorter than its end is Go's `io.ErrUnexpectedEOF`.
                j.file()
                    .read_exact_at(&mut buf[..size], offset as u64)
                    .map_err(from_io)?;
                out.write_all(&buf[..size]).map_err(from_io)?;
                offset += size as i64;
            }
        }
        // Go closes the journal whatever the sync gave, and reports a close that fails.
        crate::sync::closing(crate::sync::sync_file(&file, &journal), file, &journal, false).map_err(from_io)
    }

    /// Writes a segmented store as a legacy journal, so that the backup can be restored by either generation of
    /// the engine. Go's `exportSegments`.
    fn export_segments(&self, log: &SegLog, ctx: &Context, file: &File) -> Result<()> {
        log.check_failed().map_err(from_seg)?;
        let mut w = BufWriter::with_capacity(128 << 10, file);
        let mut buf = Vec::new();
        let mut emit = |e: &Entry| -> Result<()> {
            buf.clear();
            append_encoded_frame(&mut buf, e, MAX_FRAME + 20).map_err(from_journal)?;
            w.write_all(&buf).map_err(from_io)
        };
        emit(&Entry {
            config: Some(self.cfg.clone()),
            ..Default::default()
        })?;
        let state = log.state();
        // By topic and number, as Go's `partitionsInOrder` has them.
        let mut named: Vec<_> = state
            .parts()
            .filter_map(|(pid, ps)| Some((state.partition(pid)?.clone(), ps)))
            .collect();
        named.sort_by(|a, b| a.0.cmp(&b.0));
        for (p, ps) in &named {
            let seed = |groups| Entry {
                seed: Some(RetentionSeed {
                    topic: to_string_like_go(&p.topic),
                    number: p.number,
                    base: ps.base,
                    groups,
                }),
                ..Default::default()
            };
            emit(&seed(None))?;
            for (group, pos) in &ps.groups {
                let position = entry::Position {
                    next: pos.next,
                    state: slice_of(pos.state.clone()),
                };
                emit(&seed(Some(vec![(to_string_like_go(group), position)])))?;
            }
        }
        Self::scan_retained(
            log,
            ctx,
            Some(&mut |r: &Record3<'_>| {
                let p = state.partition(r.partition).expect("checked by the scan");
                let mut value = dostoevsky_format::gobind::Slice::default();
                value.set(r.value.to_vec());
                emit(&Entry {
                    record: Some(Record {
                        topic: to_string_like_go(&p.topic),
                        number: p.number,
                        key: to_string_like_go(r.key),
                        value,
                        id: to_string_like_go(r.id),
                        offset: r.offset as i64,
                        time: nanos_to_time(r.time),
                        zone: 0,
                    }),
                    ..Default::default()
                })
            }),
        )?;
        w.flush().map_err(from_io)
    }

    /// Reads every segment from its start and checks that each partition's retained records follow one another
    /// from its floor to its end, handing each to `visit`. Go's `scanRetained`.
    pub(crate) fn scan_retained(log: &SegLog, ctx: &Context, mut visit: Option<&mut Visit<'_>>) -> Result<()> {
        let state = log.state();
        let mut next: BTreeMap<u32, i64> = state.parts().map(|(pid, ps)| (pid, ps.base)).collect();
        let active = log.active().expect("an open store has an active segment").id();
        for id in log.ids().iter().copied().chain([active]) {
            // The scan reports what its visitor refused as text; the error itself is kept here.
            let mut refused: Option<Error> = None;
            let scanned = scan_segment_core(
                log.dir(),
                id,
                false,
                Some(&mut |r: &Record3<'_>, _, _| {
                    let step = (|| {
                        ctx.err()?;
                        let Some(ps) = state.part(r.partition) else {
                            return Err(from_seg(corrupt_log("")));
                        };
                        if (r.offset as i64) < ps.base {
                            return Ok(());
                        }
                        let at = next.entry(r.partition).or_default();
                        if r.offset as i64 != *at {
                            return Err(from_seg(corrupt_log("")));
                        }
                        *at += 1;
                        match visit.as_mut() {
                            Some(visit) => visit(r),
                            None => Ok(()),
                        }
                    })();
                    step.map_err(|e| {
                        let text = e.message().to_string();
                        refused = Some(e);
                        text
                    })
                }),
                None,
            );
            if let Some(e) = refused {
                return Err(e);
            }
            // Go closes each segment it has scanned and refuses the backup when that close fails.
            let (segment, _) = scanned.map_err(from_seg)?;
            segment.close_checked().map_err(from_io)?;
        }
        for (pid, ps) in state.parts() {
            if next.get(&pid).copied().unwrap_or(0) != ps.next {
                return Err(from_seg(corrupt_log("")));
            }
        }
        ctx.err()
    }
}
