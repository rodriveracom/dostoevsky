//! Mirrors `sync_linux.go`, `sync_other.go` and `syncDir` of `backup.go`: the three ways the engine makes bytes
//! durable.

use crate::errors::named;
use crate::seam;
use std::fs::File;
use std::io;
use std::path::Path;

/// Why a directory could not be synced: a test's point, or the system.
#[derive(Debug)]
pub enum SyncDirError {
    Injected(seam::Injected),
    Io(io::Error),
}

impl std::fmt::Display for SyncDirError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncDirError::Injected(e) => e.fmt(f),
            SyncDirError::Io(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for SyncDirError {}

/// A full sync: the file's data, its size and its metadata. Go's `syncFile`, which is `File.Sync`: its error names
/// the operation and the path the file was opened by, `sync store/journal.v1: input/output error`.
pub fn sync_file(file: &File, path: &Path) -> io::Result<()> {
    step("sync", path, file.sync_all())
}

/// What a step on a file gave, with a failure named as Go's `os` package names it: the operation, the path the
/// file was opened by, and the system's reason.
fn step(operation: &str, path: &Path, gave: io::Result<()>) -> io::Result<()> {
    gave.map_err(|e| named(operation, path, e))
}

/// A sync of the file's data, for a journal whose size and metadata an earlier full sync has already made
/// durable. Go's `syncJournalData`: `fdatasync` on Linux, repeated when a signal interrupts it, and a full sync
/// where the system does not have it; a full sync everywhere else. The error of `fdatasync` is the system's alone,
/// as Go returns it from the system call; a full sync's names the operation and the path.
pub fn sync_journal_data(file: &File, path: &Path) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        const ENOSYS: i32 = 38;
        const EOPNOTSUPP: i32 = 95;
        // The standard library's `sync_data` is fdatasync and repeats it after EINTR.
        match file.sync_data() {
            Err(e) if matches!(e.raw_os_error(), Some(ENOSYS | EOPNOTSUPP)) => sync_file(file, path),
            other => other,
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        sync_file(file, path)
    }
}

/// Closes a file and reports whether the system accepted the close, which dropping a `File` does not. Go's
/// `File.Close`, whose error names the operation and the path: `close store/segments/RANGE.tmp: input/output
/// error`. The descriptor is gone either way.
pub fn close_file(file: File, path: &Path) -> io::Result<()> {
    use std::os::fd::IntoRawFd;
    extern "C" {
        fn close(fd: i32) -> i32;
    }
    // SAFETY: the descriptor was the file's own and nothing else holds it; it is closed once, here.
    let gave = match unsafe { close(file.into_raw_fd()) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    };
    step("close", path, gave)
}

/// What Go does with a file it has written: closes it whatever the writing gave. `done` is what the steps before
/// gave. Where Go keeps the first error (`if err == nil { err = closeErr }`) `join` is false; where it joins the
/// two (`errors.Join`) it is true, and both are reported, one to a line.
pub fn closing(done: io::Result<()>, file: File, path: &Path, join: bool) -> io::Result<()> {
    after(done, close_file(file, path), join)
}

/// The one result of the steps before a close and of the close.
fn after(done: io::Result<()>, closed: io::Result<()>, join: bool) -> io::Result<()> {
    match (done, closed) {
        (Ok(()), closed) => closed,
        (Err(e), Ok(())) => Err(e),
        (Err(e), Err(_)) if !join => Err(e),
        (Err(e), Err(c)) => Err(io::Error::new(
            e.kind(),
            format!("{}\n{c}", crate::errors::go_io_text(&e)),
        )),
    }
}

/// Syncs a directory, so that the entries in it survive a crash of the host. Go's `syncDir`; the point `dirsync`
/// comes first.
pub fn sync_dir(path: &Path) -> Result<(), SyncDirError> {
    seam::at("dirsync").map_err(SyncDirError::Injected)?;
    // Go joins the error of the sync and the error of the directory's close.
    File::open(path)
        .map_err(|e| named("open", path, e))
        .and_then(|d| closing(sync_file(&d, path), d, path, true))
        .map_err(SyncDirError::Io)
}

#[cfg(test)]
mod naming {
    use super::*;

    /// The system's error for a failed transfer, as a failing call would give it.
    fn eio() -> io::Result<()> {
        Err(io::Error::from_raw_os_error(5))
    }

    #[test]
    fn a_failed_step_names_the_operation_and_the_path() {
        let path = Path::new("store/segments/RANGE.tmp");
        for (operation, want) in [
            ("sync", "sync store/segments/RANGE.tmp: input/output error"),
            ("close", "close store/segments/RANGE.tmp: input/output error"),
        ] {
            let failed = step(operation, path, eio()).unwrap_err();
            assert_eq!(failed.to_string(), want);
            // The kind of the system's error is kept under the name.
            assert_eq!(failed.kind(), eio().unwrap_err().kind());
            assert!(step(operation, path, Ok(())).is_ok());
        }
    }

    #[test]
    fn a_close_is_reported_after_what_came_before_it() {
        let earlier = || Err(io::Error::other("earlier"));
        let closed = || step("close", Path::new("p"), eio());
        for join in [false, true] {
            assert!(after(Ok(()), Ok(()), join).is_ok());
            // Nothing failed before: the close's error is the result.
            let alone = after(Ok(()), closed(), join).unwrap_err();
            assert_eq!(alone.to_string(), "close p: input/output error");
            // The close went well: what failed before is the result.
            assert_eq!(after(earlier(), Ok(()), join).unwrap_err().to_string(), "earlier");
        }
        // Go's `if err == nil { err = closeErr }` keeps the first.
        assert_eq!(after(earlier(), closed(), false).unwrap_err().to_string(), "earlier");
        // Go's `errors.Join` reports both, one to a line.
        let both = after(earlier(), closed(), true).unwrap_err();
        assert_eq!(both.to_string(), "earlier\nclose p: input/output error");
    }

    /// The calls themselves, on a file this test made, opened and owns.
    #[test]
    fn an_open_file_is_synced_and_closed() {
        let path = std::env::temp_dir().join(format!("dostoevsky-sync-naming-{}", std::process::id()));
        let file = File::options().write(true).create_new(true).open(&path).unwrap();
        sync_file(&file, &path).unwrap();
        sync_journal_data(&file, &path).unwrap();
        closing(Ok(()), file, &path, false).unwrap();
        let again = File::open(&path).unwrap();
        let kept = closing(Err(io::Error::other("earlier")), again, &path, true).unwrap_err();
        assert_eq!(kept.to_string(), "earlier");
        close_file(File::open(&path).unwrap(), &path).unwrap();
        std::fs::remove_file(&path).unwrap();
    }
}
