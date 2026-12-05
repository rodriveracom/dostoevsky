//! Replays `rust/testdata/workflowlog-go.txt`: the witness's bytes, and directories with what Go's workflow log
//! does to each. Rust must give the same outcomes and leave the same bytes.

use super::*;
use crate::node::Message;
use std::collections::BTreeMap;
use std::path::PathBuf;

type Tree = BTreeMap<String, Vec<u8>>;

fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    sha256::hex(bytes)
}

fn field(f: &str) -> Vec<u8> {
    unhex(
        f.strip_prefix('-')
            .and_then(|f| f.strip_suffix('-'))
            .expect("a hex field"),
    )
}

fn tree_of(text: &str) -> Tree {
    if text == "." {
        return Tree::new();
    }
    text.split(';')
        .map(|file| {
            let (name, bytes) = file.split_once(':').expect("a file");
            (name.to_string(), unhex(bytes))
        })
        .collect()
}

/// Makes a directory that was not there, so that what is removed at the end is this test's own.
fn own_scratch(stem: &str) -> PathBuf {
    for number in 0.. {
        let dir = std::env::temp_dir().join(format!("dostoevsky-{stem}-{}-{number}", std::process::id()));
        match std::fs::create_dir(&dir) {
            Ok(()) => return dir,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => panic!("{}: {e}", dir.display()),
        }
    }
    unreachable!()
}

fn lay(dir: &Path, tree: &Tree) {
    for (name, bytes) in tree {
        let path = dir.join(name);
        // A name that ends with "/" is a directory with nothing in it.
        if name.ends_with('/') {
            std::fs::create_dir_all(path).unwrap();
            continue;
        }
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
}

fn take(top: &Path, dir: &Path, into: &mut Tree) {
    let mut empty = true;
    for entry in std::fs::read_dir(dir).unwrap() {
        empty = false;
        let path = entry.unwrap().path();
        if path.is_dir() {
            take(top, &path, into);
        } else {
            let name = path.strip_prefix(top).unwrap().to_str().unwrap().to_string();
            into.insert(name, std::fs::read(&path).unwrap());
        }
    }
    if empty && dir != top {
        let name = dir.strip_prefix(top).unwrap().to_str().unwrap();
        into.insert(format!("{name}/"), Vec::new());
    }
}

fn boundary(f: &[&str]) -> Boundary {
    Boundary {
        generation: unhex(f[0]).try_into().unwrap(),
        segment: f[1].parse().unwrap(),
        end: f[2].parse().unwrap(),
        digest: unhex(f[3]).try_into().unwrap(),
    }
}

fn message(value: &[u8], id: &[u8]) -> Publication {
    Publication {
        topic: "transitions".into(),
        message: Message {
            key: String::new(),
            value: Some(value.to_vec()),
            id: String::from_utf8(id.to_vec()).unwrap(),
        },
    }
}

/// The number of passes the point `dirsync` makes for the directories above `dir` when a store in `dir` is opened:
/// one for each ancestor on `dir`'s own device. It depends on where the temporary directory is, so the rows count
/// from it; the engine is asked, as the writer of the rows asks Go's.
fn syncs_above(dir: &Path) -> i64 {
    for n in 0..4096 {
        seam::arm("dirsync", false, n).unwrap();
        let made = crate::journal::mkdir_durable(dir);
        let fired = seam::disarm();
        if made.is_ok() && !fired {
            assert!(n > 0, "{} has no directory above it on its device", dir.display());
            return n;
        }
        assert!(fired, "{:?}", made.err().map(|e| e.to_string()));
    }
    panic!("the directories above {} have no end", dir.display());
}

/// Does `steps` to a log on `dir` and gives what each step gave, in the words of the vector file. `above` is
/// `syncs_above(dir)`.
fn run(dir: &Path, above: i64, steps: &str) -> Vec<String> {
    let shown = dir.to_str().unwrap();
    let said = |e: &crate::errors::Error| format!("e{}", hex(e.to_string().replace(shown, "<dir>").as_bytes()));
    let (cancelled, cancel) = Context::with_cancel();
    cancel.cancel();
    let background = Context::background();
    let p = Partition::new("transitions", 0);
    let mut l: Option<WorkflowLog> = None;
    let mut outcomes = Vec::new();
    for step in steps.split(',') {
        let (verb, arg) = step.split_once('=').unwrap_or((step, ""));
        let free = verb.starts_with("open") || verb.starts_with("arm") || verb == "disarm";
        if !free && l.is_none() {
            outcomes.push("-".to_string());
            continue;
        }
        let got = match verb {
            "open" | "openfail" | "openread" => {
                // Go's variable is given the new log before the old one goes: the old one stays open.
                let mut count = 0;
                let opened = match verb {
                    "open" => WorkflowLog::open(dir),
                    "openfail" => WorkflowLog::open_replaying(
                        dir,
                        Some(&mut |_: &WorkflowLog| Err(crate::errors::Error::other("replay refused"))),
                    ),
                    _ => WorkflowLog::open_replaying(
                        dir,
                        Some(&mut |l: &WorkflowLog| {
                            let limits = Limits {
                                records: 100,
                                bytes: 1 << 20,
                            };
                            let page = l.read_batch(&background, &p, 0, limits, false)?;
                            count = page.records.len();
                            Ok(())
                        }),
                    ),
                };
                match opened {
                    Ok(log) => {
                        l = Some(log);
                        if verb == "openread" {
                            format!("ok{count}")
                        } else {
                            "ok".to_string()
                        }
                    }
                    Err(e) => {
                        l = None;
                        said(&e)
                    }
                }
            }
            "pub" | "pub0" | "pubmany" | "pubmost" | "cpub" => {
                let items: Vec<Publication> = match verb {
                    "pub0" => Vec::new(),
                    "pubmany" => (0..1025).map(|_| message(b"v", b"")).collect(),
                    "pubmost" => (0..1024).map(|_| message(b"v", b"")).collect(),
                    "cpub" => vec![message(b"v", b"")],
                    _ => arg
                        .split('+')
                        .map(|one| {
                            let (value, id) = one.split_once('.').unwrap_or((one, ""));
                            message(&unhex(value), &unhex(id))
                        })
                        .collect(),
                };
                let ctx = if verb == "cpub" { &cancelled } else { &background };
                match l.as_ref().unwrap().publish_batch(ctx, &items) {
                    Ok(records) => {
                        let offsets: Vec<String> = records.iter().map(|r| r.offset.to_string()).collect();
                        format!("ok{}", offsets.join("."))
                    }
                    Err(e) => said(&e),
                }
            }
            "read" | "readwait" | "cread" => {
                let (mut off, mut limits) = (
                    0,
                    Limits {
                        records: 100,
                        bytes: 1 << 20,
                    },
                );
                if !arg.is_empty() {
                    let n: Vec<i64> = arg.split('.').map(|n| n.parse().unwrap()).collect();
                    (off, limits.records, limits.bytes) = (n[0], n[1], n[2]);
                }
                let ctx = if verb == "cread" { &cancelled } else { &background };
                match l.as_ref().unwrap().read_batch(ctx, &p, off, limits, verb == "readwait") {
                    Ok(page) => {
                        let values: Vec<String> = page
                            .records
                            .iter()
                            .map(|r| hex(r.value.get().unwrap_or_default()))
                            .collect();
                        format!("r{}/{}", values.join("."), page.next)
                    }
                    Err(e) => said(&e),
                }
            }
            "roll" => {
                l.as_ref().unwrap().n.write_lock().roll_bytes = 1;
                "ok".to_string()
            }
            "persist" => {
                let written = arg == "writefail";
                let log = l.as_ref().unwrap();
                log.seal.lock().unwrap().persist = Box::new(move |dir, b| {
                    if written {
                        publish_witness(dir, b)?;
                        return Err(SegError::Callback("uncertain witness write".into()));
                    }
                    Err(SegError::Callback("witness unavailable".into()))
                });
                "ok".to_string()
            }
            "armabove" => {
                let skip = if arg == "last" { above - 1 } else { 0 };
                match seam::arm("dirsync", false, skip) {
                    Ok(()) => "ok".to_string(),
                    Err(e) => format!("e{}", hex(e.as_bytes())),
                }
            }
            "arm" | "armopen" => {
                let (point, skip) = arg.rsplit_once('.').unwrap();
                let mut skip: i64 = skip.parse().unwrap();
                if verb == "armopen" && point == "dirsync" {
                    skip += above;
                }
                match seam::arm(point, false, skip) {
                    Ok(()) => "ok".to_string(),
                    Err(e) => format!("e{}", hex(e.as_bytes())),
                }
            }
            "disarm" => seam::disarm().to_string(),
            "close" => match l.as_ref().unwrap().close() {
                Ok(()) => "ok".to_string(),
                Err(e) => said(&e),
            },
            other => panic!("{other}"),
        };
        outcomes.push(got);
    }
    outcomes
}

#[test]
fn the_witness_and_the_log_are_go_s() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/workflowlog-go.txt");
    let text = std::fs::read_to_string(path).unwrap();
    let _turn = seam::test_turn();
    let top = own_scratch("workflowlog");
    let (mut encoded, mut decoded, mut refused, mut logs, mut steps_run, mut wrong) = (0, 0, 0, 0, 0, 0);
    let mut depths = std::collections::BTreeSet::new();
    for (row, line) in text.lines().filter(|l| !l.starts_with('#')).enumerate() {
        let f: Vec<&str> = line.split(' ').collect();
        match f[0] {
            "E" => {
                encoded += 1;
                assert_eq!(boundary(&f[1..5]).encode(), field(f[5]), "row {row}");
            }
            "D" => {
                let got = Boundary::decode(&field(f[1]));
                if f[2] == "corrupt" {
                    refused += 1;
                    let e = got.expect_err("a witness Go refuses");
                    assert_eq!(e.to_string(), corrupt_log("").to_string(), "row {row}");
                } else {
                    decoded += 1;
                    assert_eq!(got.unwrap(), boundary(&f[2..6]), "row {row}");
                }
            }
            "W" => {
                logs += 1;
                let dir = top.join(format!("row-{row}"));
                std::fs::create_dir(&dir).unwrap();
                lay(&dir, &tree_of(f[2]));
                let above = syncs_above(&dir);
                depths.insert(above);
                seam::fix(1_700_000_000_000_000_000, 1000, f[1].parse().unwrap());
                let outcomes = run(&dir, above, f[3]);
                seam::disarm();
                seam::restore();
                let mut after = Tree::new();
                take(&dir, &dir, &mut after);
                let want: Vec<&str> = f[4].split(',').collect();
                steps_run += want.len();
                let want_after = tree_of(f[5]);
                if outcomes != want || after != want_after {
                    wrong += 1;
                    if wrong <= 12 {
                        eprintln!("row {row}: {}", f[3]);
                        for (step, (got, want)) in f[3].split(',').zip(outcomes.iter().zip(&want)) {
                            if got != want {
                                let words = |o: &str| match o.strip_prefix('e') {
                                    Some(h) if h.len() % 2 == 0 && !h.is_empty() => {
                                        String::from_utf8_lossy(&unhex(h)).into_owned()
                                    }
                                    _ => o.to_string(),
                                };
                                eprintln!("  {step}\n    rust {}\n    go   {}", words(got), words(want));
                            }
                        }
                        for name in after.keys().chain(want_after.keys()) {
                            if after.get(name) != want_after.get(name) {
                                eprintln!(
                                    "  {name}: rust {:?} bytes, go {:?} bytes",
                                    after.get(name).map(Vec::len),
                                    want_after.get(name).map(Vec::len)
                                );
                            }
                        }
                    }
                }
                std::fs::remove_dir_all(&dir).unwrap();
            }
            other => panic!("row {row}: {other}"),
        }
    }
    std::fs::remove_dir_all(&top).unwrap();
    assert_eq!(wrong, 0, "rows on which Rust and Go part");
    println!("directories synced above each store here: {depths:?}");
    println!(
        "{encoded} witnesses written, {decoded} read, {refused} refused; {logs} logs, {steps_run} steps, \
         each with Go's outcome and Go's bytes"
    );
    assert!(encoded >= 24 && decoded >= 24 && refused >= 600 && logs >= 1100);
}
