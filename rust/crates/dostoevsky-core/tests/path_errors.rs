//! An error of the operating system names the operation and the path, as Go's `*fs.PathError` does.

use dostoevsky_core::node::{Config, Context, Node};
use dostoevsky_format::gobind::Slice;
use std::path::PathBuf;

fn config() -> Config {
    let mut nodes = Slice::default();
    nodes.set(vec!["a".to_string()]);
    Config {
        node: "a".into(),
        nodes,
        topics: Some([("events".to_string(), 1)].into_iter().collect()),
    }
}

/// Makes a directory that was not there, so that what is removed at the end is this test's own.
fn own_scratch() -> PathBuf {
    for number in 0.. {
        let dir = std::env::temp_dir().join(format!("dostoevsky-paths-{}-{number}", std::process::id()));
        match std::fs::create_dir(&dir) {
            Ok(()) => return dir,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => panic!("{}: {e}", dir.display()),
        }
    }
    unreachable!()
}

#[test]
fn errors_of_the_operating_system_name_the_operation_and_the_path() {
    let top = own_scratch();
    let ctx = Context::background();

    // A journal that is a directory cannot be opened.
    let blocked = top.join("blocked");
    std::fs::create_dir_all(blocked.join("journal.v1")).unwrap();
    let said = match Node::open(&blocked, &config()) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("a journal that is a directory was opened"),
    };
    let want = format!("open {}: is a directory", blocked.join("journal.v1").display());
    assert!(said.ends_with(&want), "{said}");

    // A destination whose parent is missing: the error is the one for the parent.
    let n = Node::open(&top.join("store"), &config()).unwrap();
    for copy in [true, false] {
        let dest = top.join("missing").join("inner");
        let got = if copy {
            n.backup(&ctx, &dest)
        } else {
            n.migrate_segmented(&ctx, &dest)
        };
        let said = match got {
            Err(e) => e.to_string(),
            Ok(_) => panic!("a destination with no parent was written"),
        };
        let want = format!("stat {}: no such file or directory", top.join("missing").display());
        assert!(said.ends_with(&want), "{said}");
    }

    // A directory another node holds: the system's reason, in Go's words, with no number after it.
    let said = match Node::open(&top.join("store"), &config()) {
        Err(e) => e.to_string(),
        Ok(_) => panic!("a directory was opened twice"),
    };
    assert_eq!(said, "lock data directory: resource temporarily unavailable");
    n.close().unwrap();
    std::fs::remove_dir_all(&top).unwrap();
}

/// Go's `os.Remove` removes a file or an empty directory, and its error is the one that says most.
#[test]
fn remove_is_go_s() {
    use dostoevsky_core::journal::remove;
    let top = own_scratch();
    std::fs::write(top.join("file"), b"x").unwrap();
    std::fs::create_dir(top.join("empty")).unwrap();
    std::fs::create_dir(top.join("full")).unwrap();
    std::fs::write(top.join("full/kept"), b"x").unwrap();
    assert!(remove(&top.join("file")).is_ok() && !top.join("file").exists());
    assert!(remove(&top.join("empty")).is_ok() && !top.join("empty").exists());
    let full = remove(&top.join("full")).unwrap_err();
    assert_eq!(
        full.to_string(),
        format!("remove {}: directory not empty", top.join("full").display())
    );
    let missing = remove(&top.join("none")).unwrap_err();
    assert_eq!(missing.kind(), std::io::ErrorKind::NotFound);
    assert_eq!(
        missing.to_string(),
        format!("remove {}: no such file or directory", top.join("none").display())
    );
    // Under a file, the name is no directory for either call: the first error is the one kept.
    std::fs::write(top.join("plain"), b"x").unwrap();
    let under = remove(&top.join("plain/inside")).unwrap_err();
    assert_eq!(
        under.to_string(),
        format!("remove {}: not a directory", top.join("plain/inside").display())
    );
    std::fs::remove_dir_all(&top).unwrap();
}

/// A store's directory that is a file: Go's `os.MkdirAll` looks before it makes, finds something that is no
/// directory, and says so with the operation and the path. The system is not asked to make it, and its answer
/// to that, that the file exists, is not what is reported.
#[test]
fn a_file_where_a_directory_must_be_is_no_directory() {
    let top = own_scratch();
    let plain = top.join("plain");
    std::fs::write(&plain, b"x").unwrap();
    let said = dostoevsky_core::journal::mkdir_durable(&plain).unwrap_err().to_string();
    let want = format!("mkdir {}: not a directory", plain.display());
    assert!(said.ends_with(&want), "{said}");
    assert_eq!(std::fs::read(&plain).unwrap(), b"x");
    // A directory that is there, and one made new under it.
    dostoevsky_core::journal::mkdir_durable(&top).unwrap();
    dostoevsky_core::journal::mkdir_durable(&top.join("new/inner")).unwrap();
    assert!(top.join("new/inner").is_dir());
    std::fs::remove_dir_all(&top).unwrap();
}

/// Writing `RANGE` names the step that failed and its path.
#[test]
fn a_range_that_cannot_be_staged_names_its_staging_file() {
    let top = own_scratch();
    let store = top.join("store");
    let n = Node::open_segmented(&store, &config()).unwrap();
    std::fs::create_dir(store.join("segments/RANGE.tmp")).unwrap();
    // Megabytes until a write starts a second segment, which publishes RANGE again.
    let ctx = Context::background();
    let mut said = String::new();
    for _ in 0..12 {
        let message = dostoevsky_core::node::Message {
            key: String::new(),
            value: Some(vec![b'v'; 1 << 20]),
            id: String::new(),
        };
        if let Err(e) = n.publish(&ctx, "events", message) {
            said = e.to_string();
            break;
        }
    }
    let _ = n.close();
    assert_eq!(
        said,
        format!("open {}: is a directory", store.join("segments/RANGE.tmp").display())
    );
    std::fs::remove_dir_all(&top).unwrap();
}
