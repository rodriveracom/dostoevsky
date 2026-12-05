//! What the engine uses of Go's `os` package where Rust's standard library does something else: `os.MkdirAll`,
//! `os.ReadDir` and `os.RemoveAll`.
//!
//! The standard library's `create_dir_all` asks the system to make a directory that is there and reads the
//! refusal; Go looks first, and asks for nothing when the directory is there. The standard library's `ReadDir`
//! panics when it is dropped and the system reports that the close failed; Go does nothing with what that close
//! gave. Its `remove_dir_all` lists with the same `ReadDir`. Nothing outside this module and the tests lets the
//! standard library list a directory, make one with its parents, or remove one with what it holds:
//! `tests/directories.rs` reads the sources for that.

use crate::errors::named;
use std::ffi::OsString;
use std::io;
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;

const ENOTDIR: i32 = 20;
const EINVAL: i32 = 22;
/// The system's `d_type` of a name whose kind the file system does not say, and of a regular file.
const DT_UNKNOWN: u8 = 0;
const DT_REG: u8 = 8;

/// Go's `os.MkdirAll(path, 0700)`: makes the directory and any parents that are missing. A directory that is
/// there is found by looking, and the system is not asked to make it. A path that is something else is refused
/// as no directory. An error names the operation and the path, as Go's `*PathError` prints it.
pub fn mkdir_all(path: &Path) -> io::Result<()> {
    mkdir_all_with(path, &mut |p: &Path| std::fs::DirBuilder::new().mode(0o700).create(p))
}

/// [`mkdir_all`] with the call that makes one directory given, so that a test can count the calls and fail them.
fn mkdir_all_with(path: &Path, mkdir: &mut dyn FnMut(&Path) -> io::Result<()>) -> io::Result<()> {
    match std::fs::metadata(path) {
        Ok(found) if found.is_dir() => return Ok(()),
        Ok(_) => return Err(named("mkdir", path, io::Error::from_raw_os_error(ENOTDIR))),
        Err(_) => {}
    }
    // Go goes up while there is a parent that is not the root.
    let above = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty() && p.parent().is_some());
    if let Some(parent) = above {
        mkdir_all_with(parent, mkdir)?;
    }
    let Err(e) = mkdir(path) else {
        return Ok(());
    };
    // Another may have made it meanwhile.
    match std::fs::symlink_metadata(path) {
        Ok(found) if found.is_dir() => Ok(()),
        _ => Err(named("mkdir", path, e)),
    }
}

/// A name in a directory, and what the directory says the name is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub name: OsString,
    kind: u8,
}

impl Listed {
    /// Whether the name is a regular file. `dir` is the directory that was listed; the system is asked about the
    /// name only where the directory did not say. Go's `entry.Type().IsRegular()`.
    pub fn is_regular(&self, dir: &Path) -> io::Result<bool> {
        if self.kind != DT_UNKNOWN {
            return Ok(self.kind == DT_REG);
        }
        Ok(std::fs::symlink_metadata(dir.join(&self.name))?.file_type().is_file())
    }
}

/// Why a directory could not be listed: it could not be opened, or reading it failed.
#[derive(Debug)]
pub enum ListError {
    Open(io::Error),
    Read(io::Error),
}

impl From<ListError> for io::Error {
    fn from(e: ListError) -> io::Error {
        match e {
            ListError::Open(e) | ListError::Read(e) => e,
        }
    }
}

/// Go's `os.ReadDir`: every name in the directory but `.` and `..`, sorted by name. The directory is closed
/// afterwards, and nothing is done with what the close gave, as in Go: a close that fails is not an error of the
/// listing, and does not end the process.
pub fn read_dir(path: &Path) -> Result<Vec<Listed>, ListError> {
    let mut listed = sys::list(path)?;
    listed.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(listed)
}

/// Go's `os.RemoveAll`: removes `path` and whatever it holds. A path that is not there is no error.
///
/// As in Go, the name is first removed as a file or as an empty directory. If that fails, the directory above it
/// is opened, and everything after goes down from that descriptor: each name is unlinked relative to the open
/// directory that holds it, and a directory is entered by opening it relative to its parent, as a directory and
/// without following a link. Something that puts a link where a directory was, while this runs, has the link
/// refused or removed; what the link leads to is never entered. Everything that can be removed is, and the error
/// is the first one met, named as Go names it: `unlinkat PATH: reason`.
pub fn remove_all(path: &Path) -> io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_os_str().as_bytes();
    if bytes.is_empty() {
        return Ok(());
    }
    // Go refuses a path whose last element is `.`.
    if bytes == b"." || bytes.ends_with(b"/.") {
        return Err(named("RemoveAll", path, io::Error::from_raw_os_error(EINVAL)));
    }
    let Err(first) = crate::journal::remove(path) else {
        return Ok(());
    };
    if first.kind() == io::ErrorKind::NotFound {
        return Ok(());
    }
    sys::remove_tree(path, first)
}

/// The system's calls, where the layout of a directory entry and the numbers of the flags are known.
#[cfg(any(
    all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")),
    all(target_os = "macos", target_pointer_width = "64")
))]
mod sys {
    use super::{named, ListError, Listed};
    use std::ffi::{c_char, c_int, c_void, CStr, CString, OsStr, OsString};
    use std::io;
    use std::os::fd::AsRawFd;
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    use std::path::{Path, PathBuf};

    /// Where `d_type` lies in the system's `struct dirent`; `d_name` follows it. On Linux the entry begins with
    /// the inode number and the offset, eight bytes each, and the record's length in two. On macOS it begins
    /// with the inode number and the seek offset, eight bytes each, and the record's and the name's lengths in
    /// two each.
    #[cfg(target_os = "linux")]
    const TYPE_AT: usize = 18;
    #[cfg(target_os = "macos")]
    const TYPE_AT: usize = 20;
    const NAME_AT: usize = TYPE_AT + 1;

    /// The flags a directory is opened with to go down into it: for reading, closed across an exec, only if it
    /// is a directory, and not through a link. Go's `openDirAt`. The numbers are the system's, and Linux gives
    /// the last two differently on its two architectures here.
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    const OPEN_DIRECTORY: c_int = 0o2000000 | 0o200000 | 0o400000;
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    const OPEN_DIRECTORY: c_int = 0o2000000 | 0o40000 | 0o100000;
    #[cfg(target_os = "macos")]
    const OPEN_DIRECTORY: c_int = 0x0100_0000 | 0x0010_0000 | 0x0100;
    /// `AT_REMOVEDIR`: unlink a directory.
    #[cfg(target_os = "linux")]
    const REMOVE_DIRECTORY: c_int = 0x200;
    #[cfg(target_os = "macos")]
    const REMOVE_DIRECTORY: c_int = 0x80;
    /// What an open without following gives for a link.
    #[cfg(target_os = "linux")]
    const ELOOP: i32 = 40;
    #[cfg(target_os = "macos")]
    const ELOOP: i32 = 62;
    const EPERM: i32 = 1;
    const EINTR: i32 = 4;
    const EACCES: i32 = 13;
    const EISDIR: i32 = 21;

    extern "C" {
        #[cfg_attr(all(target_os = "macos", target_arch = "x86_64"), link_name = "opendir$INODE64")]
        fn opendir(path: *const c_char) -> *mut c_void;
        #[cfg_attr(all(target_os = "macos", target_arch = "x86_64"), link_name = "fdopendir$INODE64")]
        fn fdopendir(fd: c_int) -> *mut c_void;
        #[cfg_attr(all(target_os = "macos", target_arch = "x86_64"), link_name = "readdir$INODE64")]
        fn readdir(dir: *mut c_void) -> *const u8;
        fn closedir(dir: *mut c_void) -> c_int;
        fn openat(dir: c_int, path: *const c_char, flags: c_int, ...) -> c_int;
        fn unlinkat(dir: c_int, path: *const c_char, flags: c_int) -> c_int;
        fn close(fd: c_int) -> c_int;
        #[cfg_attr(target_os = "linux", link_name = "__errno_location")]
        #[cfg_attr(target_os = "macos", link_name = "__error")]
        fn errno_location() -> *mut c_int;
    }

    /// Closes a stream that was opened here, once.
    pub(super) fn close_stream(dir: *mut c_void) -> c_int {
        // SAFETY: `dir` is a stream `opendir` or `fdopendir` gave, which nothing else holds and which is not
        // used again.
        unsafe { closedir(dir) }
    }

    pub(super) fn list(path: &Path) -> Result<Vec<Listed>, ListError> {
        list_closing(path, close_stream)
    }

    /// Lists `path`, and closes the stream with `close`, which a test replaces to make the close fail.
    pub(super) fn list_closing(
        path: &Path,
        close: impl FnOnce(*mut c_void) -> c_int,
    ) -> Result<Vec<Listed>, ListError> {
        let name = CString::new(path.as_os_str().as_bytes())
            .map_err(|e| ListError::Open(io::Error::new(io::ErrorKind::InvalidInput, e)))?;
        // SAFETY: `name` is a NUL-terminated string that lives across the call.
        let dir = unsafe { opendir(name.as_ptr()) };
        if dir.is_null() {
            return Err(ListError::Open(io::Error::last_os_error()));
        }
        let read = read_stream(dir);
        // Go's `os.ReadDir` closes the directory and does nothing with what the close gave.
        let _ = close(dir);
        let listed = read.map_err(ListError::Read)?;
        Ok(listed
            .into_iter()
            .map(|(name, kind)| Listed {
                name: OsString::from_vec(name),
                kind,
            })
            .collect())
    }

    /// Every name the open stream `dir` still has to give, but `.` and `..`, each with its `d_type`.
    fn read_stream(dir: *mut c_void) -> io::Result<Vec<(Vec<u8>, u8)>> {
        let mut read = Vec::new();
        loop {
            // SAFETY: `dir` is an open stream, used by this thread alone, and the error number is this
            // thread's own. It is cleared first, because the end of the directory leaves it as it was.
            let entry = unsafe {
                *errno_location() = 0;
                readdir(dir)
            };
            if entry.is_null() {
                // SAFETY: as above; nothing has run since `readdir` returned.
                let code = unsafe { *errno_location() };
                if code != 0 {
                    return Err(io::Error::from_raw_os_error(code));
                }
                return Ok(read);
            }
            // SAFETY: `entry` is the system's `struct dirent`, which stays as it is until the next call on the
            // stream; its type is one byte at `TYPE_AT` and its name a NUL-terminated string after it. The
            // name is copied before that call.
            let (kind, name) = unsafe {
                let name = CStr::from_ptr(entry.add(NAME_AT).cast::<c_char>());
                (*entry.add(TYPE_AT), name.to_bytes().to_vec())
            };
            if name != b"." && name != b".." {
                read.push((name, kind));
            }
        }
    }

    /// A call that a signal interrupted is made again, as Go's `ignoringEINTR` does.
    fn again_if_interrupted(mut call: impl FnMut() -> c_int) -> io::Result<c_int> {
        loop {
            let gave = call();
            if gave >= 0 {
                return Ok(gave);
            }
            let e = io::Error::last_os_error();
            if e.raw_os_error() != Some(EINTR) {
                return Err(e);
            }
        }
    }

    /// Unlinks `name` in the open directory `parent`: a file or a link with no flags, a directory with
    /// [`REMOVE_DIRECTORY`].
    fn unlink_at(parent: c_int, name: &CStr, flags: c_int) -> io::Result<()> {
        // SAFETY: `parent` is an open descriptor and `name` a NUL-terminated string that lives across the call.
        again_if_interrupted(|| unsafe { unlinkat(parent, name.as_ptr(), flags) }).map(|_| ())
    }

    /// Opens the directory `name` in the open directory `parent`, and only a directory, and not through a link.
    /// The descriptor is the caller's to close.
    pub(super) fn open_dir_at(parent: c_int, name: &CStr) -> io::Result<c_int> {
        // SAFETY: `parent` is an open descriptor and `name` a NUL-terminated string that lives across the call.
        // With these flags the call takes no further argument.
        again_if_interrupted(|| unsafe { openat(parent, name.as_ptr(), OPEN_DIRECTORY) })
    }

    /// Closes a descriptor that [`open_dir_at`] gave and that no stream was made over.
    pub(super) fn close_descriptor(fd: c_int) {
        // SAFETY: the descriptor is the caller's own and is not used again.
        let _ = unsafe { close(fd) };
    }

    /// What could not be removed: the operation in Go's name for it, the path from the directory the removal
    /// began in, and the system's reason.
    struct Failed {
        operation: &'static str,
        path: PathBuf,
        reason: io::Error,
    }

    /// Go's `removeAll` after its first `Remove` has failed with `first`: opens the directory above `path` and
    /// removes the last name of `path` from there.
    pub(super) fn remove_tree(path: &Path, first: io::Error) -> io::Result<()> {
        let above = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        let Some(base) = path.file_name().and_then(|name| CString::new(name.as_bytes()).ok()) else {
            return Err(first);
        };
        let parent = match std::fs::File::open(above) {
            Ok(parent) => parent,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(named("open", above, e)),
        };
        // The directory above is closed when `parent` is dropped, and nothing is done with what that close
        // gives, as Go does nothing with it.
        remove_all_from(parent.as_raw_fd(), &base)
            .map_err(|failed| named(failed.operation, &above.join(failed.path), failed.reason))
    }

    /// Go's `removeAllFrom`: removes `base`, a name in the open directory `parent`, and what it holds.
    fn remove_all_from(parent: c_int, base: &CStr) -> Result<(), Failed> {
        let here = || PathBuf::from(OsStr::from_bytes(base.to_bytes()));
        let failed = |operation: &'static str, reason: io::Error| Failed {
            operation,
            path: here(),
            reason,
        };
        // A file or a link goes at once. A link is unlinked, never followed.
        let unlinked = match unlink_at(parent, base, 0) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => e,
        };
        // A directory is refused as one, or, where this user may not write its parent, as not permitted: then
        // what it holds is removed first. Anything else is the error.
        if !matches!(unlinked.raw_os_error(), Some(EISDIR | EPERM | EACCES)) {
            return Err(failed("unlinkat", unlinked));
        }
        #[cfg(test)]
        super::tests::before_a_directory_is_opened(base.to_bytes());
        let mut within = None;
        match open_dir_at(parent, base) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            // No directory, or a link where one was: the error is the unlink's.
            Err(e) if matches!(e.raw_os_error(), Some(super::ENOTDIR | ELOOP)) => {
                return Err(failed("unlinkat", unlinked));
            }
            Err(e) => within = Some(failed("openfdat", e)),
            Ok(fd) => {
                // SAFETY: `fd` is the open directory, which the stream takes: it is closed with the stream.
                let dir = unsafe { fdopendir(fd) };
                if dir.is_null() {
                    let e = io::Error::last_os_error();
                    close_descriptor(fd);
                    return Err(failed("readdirnames", e));
                }
                // Every name is read before any is removed, and each is then removed relative to this open
                // directory, whatever becomes of its path meanwhile.
                let names = read_stream(dir);
                if let Ok(names) = &names {
                    for (name, _) in names {
                        let Ok(name) = CString::new(name.as_slice()) else {
                            continue;
                        };
                        if let Err(mut inner) = remove_all_from(fd, &name) {
                            inner.path = here().join(&inner.path);
                            within = within.or(Some(inner));
                        }
                    }
                }
                // As for a listing, nothing is done with what the close gives.
                let _ = close_stream(dir);
                match names {
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                    Err(e) => return Err(failed("readdirnames", e)),
                    Ok(_) => {}
                }
            }
        }
        match unlink_at(parent, base, REMOVE_DIRECTORY) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(within.unwrap_or_else(|| failed("unlinkat", e))),
        }
    }
}

/// Elsewhere the standard library lists and removes, and a close that fails is its own to deal with.
#[cfg(not(any(
    all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")),
    all(target_os = "macos", target_pointer_width = "64")
)))]
mod sys {
    use super::{ListError, Listed, DT_REG, DT_UNKNOWN};
    use std::io;
    use std::path::Path;

    /// A kind that is neither unknown nor a regular file.
    const OTHER: u8 = 255;

    pub(super) fn list(path: &Path) -> Result<Vec<Listed>, ListError> {
        let mut listed = Vec::new();
        for entry in std::fs::read_dir(path).map_err(ListError::Open)? {
            let entry = entry.map_err(ListError::Read)?;
            let kind = match entry.file_type() {
                Ok(kind) if kind.is_file() => DT_REG,
                Ok(_) => OTHER,
                Err(_) => DT_UNKNOWN,
            };
            listed.push(Listed {
                name: entry.file_name(),
                kind,
            });
        }
        Ok(listed)
    }

    pub(super) fn remove_tree(path: &Path, _first: io::Error) -> io::Result<()> {
        match std::fs::remove_dir_all(path) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::ffi::OsStrExt;
    use std::path::PathBuf;

    /// Makes a directory that was not there, so that what is removed at the end is this test's own.
    fn own_scratch(stem: &str) -> PathBuf {
        for number in 0.. {
            let dir = std::env::temp_dir().join(format!("dostoevsky-goos-{stem}-{}-{number}", std::process::id()));
            match std::fs::create_dir(&dir) {
                Ok(()) => return dir,
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                Err(e) => panic!("{}: {e}", dir.display()),
            }
        }
        unreachable!()
    }

    /// What a test does just before a directory is opened to be emptied, given the directory's name.
    type Hook = Box<dyn FnMut(&[u8])>;

    thread_local! {
        static BEFORE_OPEN: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
    }

    /// Called by the removal of a tree between the unlink that found a directory and the open of that directory:
    /// the moment at which something else may put a link in the directory's place.
    pub(super) fn before_a_directory_is_opened(name: &[u8]) {
        BEFORE_OPEN.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook(name);
            }
        });
    }

    /// A mkdir that fails as the gate's injected one does, and counts how often it was asked.
    fn failing(asked: &mut Vec<PathBuf>) -> impl FnMut(&Path) -> io::Result<()> + '_ {
        move |p: &Path| {
            asked.push(p.to_path_buf());
            Err(io::Error::from_raw_os_error(5))
        }
    }

    /// Go's `MkdirAll` returns for a directory that is there without a `mkdir`. Here every `mkdir` fails, as the
    /// gate's injected one does: a directory that is there, by any spelling, is still no failure, and the system
    /// is not asked; one that is missing is asked for and fails.
    #[test]
    fn a_directory_that_is_there_is_not_made_again() {
        let top = own_scratch("there");
        std::fs::create_dir_all(top.join("store/segments")).unwrap();
        let mut asked = Vec::new();
        for there in ["store", "store/segments", "store/segments/", "store/./segments", "."] {
            mkdir_all_with(&top.join(there), &mut failing(&mut asked)).unwrap();
        }
        assert_eq!(
            asked,
            Vec::<PathBuf>::new(),
            "the system was asked to make a directory that is there"
        );
        // A link to a directory is one, as for Go's `Stat`.
        std::os::unix::fs::symlink("store", top.join("link")).unwrap();
        mkdir_all_with(&top.join("link"), &mut failing(&mut asked)).unwrap();
        assert_eq!(asked, Vec::<PathBuf>::new());
        // A missing one is asked for, once, and the failure names the operation and the path.
        let missing = top.join("store/new");
        let said = mkdir_all_with(&missing, &mut failing(&mut asked))
            .unwrap_err()
            .to_string();
        assert_eq!(said, format!("mkdir {}: input/output error", missing.display()));
        assert_eq!(asked, [missing]);
        std::fs::remove_dir_all(&top).unwrap();
    }

    #[test]
    fn missing_directories_are_made_from_the_top_down_for_this_user_alone() {
        use std::os::unix::fs::PermissionsExt;
        let top = own_scratch("made");
        let mut asked = Vec::new();
        let deep = top.join("a/b/c");
        mkdir_all_with(&deep, &mut |p: &Path| {
            asked.push(p.to_path_buf());
            std::fs::create_dir(p)
        })
        .unwrap();
        assert_eq!(asked, [top.join("a"), top.join("a/b"), top.join("a/b/c")]);
        mkdir_all(&top.join("x/y")).unwrap();
        for made in ["x", "x/y"] {
            let mode = std::fs::metadata(top.join(made)).unwrap().permissions().mode();
            assert_eq!(mode & 0o077, 0, "{made}: {mode:o}");
        }
        mkdir_all(&top.join("x/y")).unwrap();
        std::fs::remove_dir_all(&top).unwrap();
    }

    /// Go's two other answers: a path that is a file is no directory, and nothing is asked of the system; a
    /// `mkdir` that fails for a directory another has made meanwhile is no failure.
    #[test]
    fn a_file_is_no_directory_and_a_directory_made_meanwhile_is_one() {
        let top = own_scratch("file");
        let plain = top.join("plain");
        std::fs::write(&plain, b"x").unwrap();
        let mut asked = Vec::new();
        let said = mkdir_all_with(&plain, &mut failing(&mut asked)).unwrap_err();
        assert_eq!(said.to_string(), format!("mkdir {}: not a directory", plain.display()));
        assert_eq!(asked, Vec::<PathBuf>::new());
        assert_eq!(
            mkdir_all(&plain).unwrap_err().to_string(),
            format!("mkdir {}: not a directory", plain.display())
        );
        let raced = top.join("raced");
        mkdir_all_with(&raced, &mut |p: &Path| {
            std::fs::create_dir(p).unwrap();
            Err(io::Error::from_raw_os_error(17))
        })
        .unwrap();
        // A link that leads nowhere is in the way, and is no directory.
        std::os::unix::fs::symlink("nowhere", top.join("dangling")).unwrap();
        let said = mkdir_all(&top.join("dangling")).unwrap_err().to_string();
        assert_eq!(said, format!("mkdir {}: file exists", top.join("dangling").display()));
        std::fs::remove_dir_all(&top).unwrap();
    }

    /// What the standard library lists in the same directory, sorted, with whether each is a regular file.
    fn by_the_standard_library(dir: &Path) -> Vec<(OsString, bool)> {
        let mut all: Vec<(OsString, bool)> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap())
            .map(|e| (e.file_name(), e.file_type().unwrap().is_file()))
            .collect();
        all.sort();
        all
    }

    fn by_this_module(dir: &Path) -> Vec<(OsString, bool)> {
        let listed = read_dir(dir).map_err(io::Error::from).unwrap();
        listed
            .iter()
            .map(|e| (e.name.clone(), e.is_regular(dir).unwrap()))
            .collect()
    }

    /// The names and the kinds are read out of the system's own structure: they must be what the standard
    /// library reads, for names of every length that fits, and for files, directories and links.
    #[test]
    fn a_listing_is_the_standard_library_s_sorted() {
        let top = own_scratch("list");
        assert!(by_this_module(&top).is_empty());
        for length in [1, 2, 3, 7, 8, 9, 15, 16, 17, 63, 64, 100, 200, 255] {
            std::fs::write(top.join("n".repeat(length)), b"").unwrap();
        }
        for name in [
            "seg-0000000000000001.log",
            "RANGE",
            "RANGE.tmp",
            ".hidden",
            "é",
            "a b",
            "Z",
            "a",
        ] {
            std::fs::write(top.join(name), b"x").unwrap();
        }
        std::fs::create_dir(top.join("directory")).unwrap();
        std::fs::write(top.join("directory/inside"), b"x").unwrap();
        std::os::unix::fs::symlink("RANGE", top.join("link-to-a-file")).unwrap();
        std::os::unix::fs::symlink("nowhere", top.join("link-to-nothing")).unwrap();
        // A name that is not UTF-8, where the file system takes one.
        let _ = std::fs::write(top.join(std::ffi::OsStr::from_bytes(b"seg-\xff.tmp")), b"");
        let listed = by_this_module(&top);
        assert_eq!(listed, by_the_standard_library(&top));
        assert!(listed.len() >= 25, "{}", listed.len());
        let names: Vec<&[u8]> = listed.iter().map(|(name, _)| name.as_bytes()).collect();
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted, "sorted by the bytes of the name, as Go sorts");
        let regular = |name: &str| listed.iter().find(|(n, _)| n == name).unwrap().1;
        assert!(regular("RANGE") && !regular("directory") && !regular("link-to-a-file"));
        std::fs::remove_dir_all(&top).unwrap();
    }

    #[test]
    fn a_listing_that_cannot_be_opened_says_so() {
        let top = own_scratch("unopened");
        let Err(ListError::Open(missing)) = read_dir(&top.join("none")) else {
            panic!("a directory that is not there was listed");
        };
        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
        std::fs::write(top.join("plain"), b"x").unwrap();
        let Err(ListError::Open(plain)) = read_dir(&top.join("plain")) else {
            panic!("a file was listed");
        };
        assert_eq!(plain.raw_os_error(), Some(ENOTDIR));
        std::fs::remove_dir_all(&top).unwrap();
    }

    /// Go lists a directory whose close fails, and goes on. The stream is closed, and the close is then
    /// reported as failed, as the gate's injected close is: the listing is whole and nothing panics.
    #[cfg(any(
        all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")),
        all(target_os = "macos", target_pointer_width = "64")
    ))]
    #[test]
    fn a_close_that_fails_is_not_an_error_of_the_listing() {
        let top = own_scratch("close");
        for name in ["seg-0000000000000001.log", "RANGE"] {
            std::fs::write(top.join(name), b"x").unwrap();
        }
        let mut closed = 0;
        let listed = sys::list_closing(&top, |dir| {
            closed += 1;
            sys::close_stream(dir);
            -1
        });
        let listed = listed.map_err(io::Error::from).unwrap();
        assert_eq!(closed, 1);
        let mut names: Vec<OsString> = listed.into_iter().map(|e| e.name).collect();
        names.sort();
        assert_eq!(names, ["RANGE", "seg-0000000000000001.log"]);
        std::fs::remove_dir_all(&top).unwrap();
    }

    #[test]
    fn a_tree_is_removed_and_a_link_in_it_is_not_followed() {
        let top = own_scratch("remove");
        let kept = top.join("kept");
        std::fs::create_dir(&kept).unwrap();
        std::fs::write(kept.join("file"), b"mine").unwrap();
        let tree = top.join("tree");
        std::fs::create_dir_all(tree.join("a/b/c")).unwrap();
        std::fs::create_dir(tree.join("empty")).unwrap();
        for file in ["one", "a/two", "a/b/three", "a/b/c/four"] {
            std::fs::write(tree.join(file), b"x").unwrap();
        }
        std::os::unix::fs::symlink(&kept, tree.join("a/link-to-a-directory")).unwrap();
        std::os::unix::fs::symlink(kept.join("file"), tree.join("link-to-a-file")).unwrap();
        // More names in one directory than Go reads at a time.
        std::fs::create_dir(tree.join("many")).unwrap();
        for number in 0..1100 {
            std::fs::write(tree.join(format!("many/{number}")), b"").unwrap();
        }
        remove_all(&tree).unwrap();
        assert!(!tree.exists());
        assert_eq!(std::fs::read(kept.join("file")).unwrap(), b"mine");
        // A path that ends in a dot is refused, as Go refuses it, and nothing is removed.
        let dot = kept.join(".");
        let said = remove_all(&dot).unwrap_err().to_string();
        assert_eq!(said, format!("RemoveAll {}: invalid argument", dot.display()));
        assert_eq!(std::fs::read(kept.join("file")).unwrap(), b"mine");
        // Gone already, a single file, a link to a directory: each as Go's `RemoveAll` has it.
        remove_all(&tree).unwrap();
        remove_all(&top.join("none/inner")).unwrap();
        std::fs::write(top.join("single"), b"x").unwrap();
        remove_all(&top.join("single")).unwrap();
        assert!(!top.join("single").exists());
        std::os::unix::fs::symlink(&kept, top.join("link")).unwrap();
        remove_all(&top.join("link")).unwrap();
        assert!(std::fs::symlink_metadata(top.join("link")).is_err());
        assert_eq!(std::fs::read(kept.join("file")).unwrap(), b"mine");
        std::fs::remove_dir_all(&top).unwrap();
    }

    /// The flags a directory is entered with: a directory opens, a file is refused as no directory, and a link
    /// to a directory is refused where an open that followed it would succeed.
    #[cfg(any(
        all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")),
        all(target_os = "macos", target_pointer_width = "64")
    ))]
    #[test]
    fn a_directory_is_entered_as_one_and_not_through_a_link() {
        use std::os::fd::AsRawFd;
        let top = own_scratch("enter");
        std::fs::create_dir(top.join("directory")).unwrap();
        std::fs::write(top.join("file"), b"x").unwrap();
        std::os::unix::fs::symlink("directory", top.join("link")).unwrap();
        let parent = std::fs::File::open(&top).unwrap();
        let enter = |name: &str| sys::open_dir_at(parent.as_raw_fd(), &std::ffi::CString::new(name).unwrap());
        sys::close_descriptor(enter("directory").unwrap());
        assert_eq!(enter("file").unwrap_err().raw_os_error(), Some(ENOTDIR));
        // Too many links on Linux (40) and on macOS (62), or no directory.
        let link = enter("link").map(sys::close_descriptor).unwrap_err();
        assert!(matches!(link.raw_os_error(), Some(ENOTDIR | 40 | 62)), "{link}");
        assert_eq!(enter("none").unwrap_err().kind(), io::ErrorKind::NotFound);
        std::fs::remove_dir_all(&top).unwrap();
    }

    /// While a tree is removed, a directory in it is moved away and a link to a directory outside the tree is
    /// put in its place, at the one moment that matters: after the directory was found to be one and before it is
    /// opened. The link is not entered: what it leads to is whole, the removal reports the directory, and a
    /// second removal takes the link and leaves what it leads to.
    #[cfg(any(
        all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")),
        all(target_os = "macos", target_pointer_width = "64")
    ))]
    #[test]
    fn a_link_put_where_a_directory_was_is_not_entered() {
        let top = own_scratch("swap");
        let kept = top.join("kept");
        std::fs::create_dir(&kept).unwrap();
        std::fs::write(kept.join("file"), b"mine").unwrap();
        let tree = top.join("tree");
        std::fs::create_dir_all(tree.join("victim")).unwrap();
        std::fs::write(tree.join("victim/inside"), b"x").unwrap();
        let (victim, aside, outside) = (tree.join("victim"), top.join("aside"), kept.clone());
        let swap: Hook = Box::new(move |name: &[u8]| {
            if name == b"victim" {
                std::fs::rename(&victim, &aside).unwrap();
                std::os::unix::fs::symlink(&outside, &victim).unwrap();
            }
        });
        BEFORE_OPEN.with(|slot| *slot.borrow_mut() = Some(swap));
        let gave = remove_all(&tree);
        BEFORE_OPEN.with(|slot| *slot.borrow_mut() = None);
        let said = gave.unwrap_err().to_string();
        let want = format!("unlinkat {}: ", tree.join("victim").display());
        assert!(said.starts_with(&want), "{said}");
        assert_eq!(std::fs::read(kept.join("file")).unwrap(), b"mine");
        let left = std::fs::symlink_metadata(tree.join("victim")).unwrap();
        assert!(left.file_type().is_symlink());
        assert_eq!(std::fs::read(top.join("aside/inside")).unwrap(), b"x");
        remove_all(&tree).unwrap();
        assert!(std::fs::symlink_metadata(&tree).is_err());
        assert_eq!(std::fs::read(kept.join("file")).unwrap(), b"mine");
        std::fs::remove_dir_all(&top).unwrap();
    }
}
