//! Nothing but `goos` and the tests lets the standard library list a directory, make one with its parents, or
//! remove one with what it holds.
//!
//! The standard library's listing panics when the close of the directory fails, where Go goes on, and its
//! `create_dir_all` asks the system to make a directory that is there, where Go does not ask. The gate found both
//! by failing those calls; here the sources of every crate are read for the calls themselves.

use std::path::{Path, PathBuf};

/// The calls that are `goos`'s to make: `read_dir`, `remove_all` and `mkdir_all` there stand for them.
const CALLS: [&str; 4] = [
    "fs::read_dir(",
    "remove_dir_all(",
    "create_dir_all(",
    ".recursive(true)",
];

fn sources(dir: &Path, into: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, into);
        } else if path.extension().is_some_and(|e| e == "rs") {
            into.push(path);
        }
    }
}

/// The lines of a source that are not its tests' and not comments, with their numbers. A file of tests has a name
/// that ends in `_tests.rs`; a module of tests inside a file begins `#[cfg(test)]` and `mod`, and runs to the end
/// of the file.
fn lines_that_run(path: &Path, text: &str) -> Vec<(usize, String)> {
    if path.to_str().unwrap().ends_with("_tests.rs") {
        return Vec::new();
    }
    let lines: Vec<&str> = text.lines().collect();
    let mut kept = Vec::new();
    for (at, line) in lines.iter().enumerate() {
        let next = lines.get(at + 1).map_or("", |l| l.trim_start());
        if line.trim() == "#[cfg(test)]" && next.starts_with("mod ") && next.ends_with('{') {
            break;
        }
        if !line.trim_start().starts_with("//") {
            kept.push((at + 1, line.to_string()));
        }
    }
    kept
}

#[test]
fn the_standard_library_lists_makes_and_removes_directories_only_in_goos() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().to_path_buf();
    let mut files = Vec::new();
    for entry in std::fs::read_dir(&crates).unwrap() {
        let src = entry.unwrap().path().join("src");
        if src.is_dir() {
            sources(&src, &mut files);
        }
    }
    files.sort();
    assert!(
        files.len() > 40,
        "only {} sources were found under {}",
        files.len(),
        crates.display()
    );
    let own = crates.join("dostoevsky-core/src/goos.rs");
    let mut found = Vec::new();
    for file in files.iter().filter(|file| **file != own) {
        let text = std::fs::read_to_string(file).unwrap();
        for (number, line) in lines_that_run(file, &text) {
            if CALLS.iter().any(|call| line.contains(call)) {
                let name = file.strip_prefix(&crates).unwrap().display();
                found.push(format!("{name}:{number}: {}", line.trim()));
            }
        }
    }
    assert!(found.is_empty(), "calls that are goos's to make:\n{}", found.join("\n"));
    assert!(files.contains(&own), "{} was not found", own.display());
}

/// The reading itself: a test module is left out from its first line, a file of tests whole, and a comment.
#[test]
fn the_reading_leaves_out_tests_and_comments() {
    let text = "fn a() {}\n    // a comment\n#[cfg(test)]\nlet _x = 1;\n#[cfg(test)]\nmod tests {\nfn b() {}\n}\n";
    let kept: Vec<usize> = lines_that_run(Path::new("src/a.rs"), text)
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(kept, [1, 3, 4]);
    assert!(lines_that_run(Path::new("src/a_tests.rs"), text).is_empty());
}
