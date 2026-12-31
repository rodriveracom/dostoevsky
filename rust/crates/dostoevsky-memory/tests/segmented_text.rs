//! Non-ASCII text across the readers: the segmented indexes fold ASCII only, and the
//! readers of the `mem search` index fold case.
use dostoevsky_core::node::Context;
use dostoevsky_format::sha256;
use dostoevsky_memory::index::{reindex, segments::SegmentWriter, LivePage, LiveReader};
use dostoevsky_memory::{open, PreparedPut};

fn put(key: &str, text: &str) -> PreparedPut {
    let digest = sha256::hex(&sha256::digest(text.as_bytes()));
    PreparedPut::from_bytes(&format!("{key}/r/{digest}"), &digest, text.as_bytes(), 1, "n.md").unwrap()
}

fn keys(page: LivePage) -> Vec<String> {
    page.results.into_iter().map(|hit| hit.key).collect()
}

const DOCS: [(&str, &str); 3] = [
    ("p/s/upper", "ÉCOLE"),
    ("p/s/asked", "¿Qué pasa"),
    ("p/s/cjk", "東京、大阪"),
];

fn store(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("dost-segtext-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn a_reopened_segmented_index_answers_as_its_terms_were_written() {
    let dir = store("segmented");
    let c = Context::background();
    let check = |w: &SegmentWriter| {
        for (query, found) in [
            ("ÉCOLE", vec!["p/s/upper"]),
            ("école", vec![]),
            ("¿Qué", vec!["p/s/asked"]),
            ("Qué", vec![]),
            ("東京、大阪", vec!["p/s/cjk"]), // CJK punctuation does not split here
            ("東京", vec![]),
        ] {
            assert_eq!(keys(w.search(&c, &[query], "", 9).unwrap()), found, "{query}");
            let mut current = w.current_index();
            current.refresh(&c).unwrap();
            assert_eq!(
                keys(current.search(&c, &[query], "", 9).unwrap()),
                found,
                "current {query}"
            );
        }
    };
    let w = SegmentWriter::open(&dir, &c).unwrap();
    w.publish_batch(&c, DOCS.iter().map(|&(k, t)| put(k, t)).collect())
        .unwrap();
    check(&w);
    w.flush().unwrap();
    drop(w);
    check(&SegmentWriter::open(&dir, &c).unwrap());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_live_reader_folds_as_the_search_index_it_reads() {
    let dir = store("live");
    let node = open(&dir).unwrap();
    for (key, text) in DOCS {
        put(key, text).publish(&node).unwrap();
    }
    reindex(&node, &dir).unwrap();
    // One more after the index, so that the reader's own scan of the tail is covered too.
    put("p/s/tail", "École «Qué» （東京）").publish(&node).unwrap();
    let reader = LiveReader::open(&node, &dir).unwrap();
    let c = Context::background();
    for (query, found) in [
        ("école", ["p/s/tail", "p/s/upper"]),
        ("¿QUÉ?", ["p/s/asked", "p/s/tail"]),
        ("東京", ["p/s/cjk", "p/s/tail"]),
    ] {
        assert_eq!(keys(reader.search(&c, &[query], "", 9).unwrap()), found, "{query}");
    }
    drop(reader);
    drop(node);
    std::fs::remove_dir_all(dir).unwrap();
}
