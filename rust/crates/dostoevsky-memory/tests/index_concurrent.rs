#[path = "../../../tests/support/temp_dir.rs"]
mod temp_dir;
use dostoevsky_format::sha256;
use dostoevsky_memory::index::{IndexReader, RankMode, SearchOptions};
use dostoevsky_memory::{open, PreparedPut};
use temp_dir::TempDir;

#[test]
fn concurrent_readers_in_one_process_can_both_write_the_index() {
    let dir = TempDir::new("two-readers");
    let store = dir.0.join("store");
    let node = open(&store).unwrap();
    let add = |i: usize| {
        let body = format!("alpha note{i} {}", "word ".repeat(300));
        let digest = sha256::hex(&sha256::digest(body.as_bytes()));
        let id = format!("p/s/k{i}/a/{digest}");
        PreparedPut::from_bytes(&id, &digest, body.as_bytes(), 1, "doc.md")
            .unwrap()
            .publish(&node)
            .unwrap();
    };
    for i in 0..500 {
        add(i);
    }
    let opts = SearchOptions {
        rank: RankMode::Bm25,
        live_only: false,
    };
    let mut a = IndexReader::new(&store);
    let mut b = IndexReader::new(&store);
    for round in 0..20 {
        add(500 + round);
        std::thread::scope(|s| {
            let handles = [&mut a, &mut b].map(|r| {
                let node = &node;
                s.spawn(move || r.search_with_options(node, &["alpha"], None, "", 5, opts).unwrap())
            });
            for h in handles {
                let result = h.join().unwrap();
                assert_eq!(result.total, 501 + round);
                assert!(result.warnings.is_empty(), "round {round}: {:?}", result.warnings);
            }
        });
    }
    node.close().unwrap();
}
