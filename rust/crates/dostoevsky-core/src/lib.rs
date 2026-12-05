//! The store.
//!
//! Phase 1 mirrors the Go engine module by module. Each module below names the Go file it mirrors and the
//! row of the port in which it is filled in. See `rust/PORT-NOTES.md` for the full map.

//!
//! # The segment layer is the node's
//!
//! Everything in the segment layer that creates, extends, truncates, renames or removes a file is internal to
//! this crate, and is called only by the node, which holds the directory's lock for as long as it is open. Code
//! outside the crate can read what a log holds and cannot change it. What is public compiles:
//!
//! ```
//! fn sealed(log: &dostoevsky_core::seglayer::SegLog) -> &[u64] {
//!     log.ids()
//! }
//! ```
//!
//! and none of these do. Each is one call from outside the crate, and its first line names the private item it
//! calls. `scripts/rust_private_calls.py` requires that the compiler refuses each example once, for that item
//! being private. The first block is such a call through a public name, which compiles.
//!
//! ```
//! fn first(log: &dostoevsky_core::seglayer::SegLog) -> Option<u64> {
//!     log.active().map(|a| a.id())
//! }
//! ```
//!
//! Opening a log, which removes leftovers and may cut a torn tail; scanning a segment; creating one:
//!
//! ```compile_fail
//! // private: open_seg_log
//! let _ = dostoevsky_core::seglayer::open_seg_log(std::path::Path::new("segments"));
//! ```
//!
//! ```compile_fail
//! // private: scan_segment_core
//! let _ = dostoevsky_core::seglayer::scan_segment_core(std::path::Path::new("segments"), 1, true, None, None);
//! ```
//!
//! ```compile_fail
//! // private: scan_segment
//! let _ = dostoevsky_core::seglayer::scan_segment(std::path::Path::new("segments"), 1, None);
//! ```
//!
//! ```compile_fail
//! // private: create_segment
//! let cp = dostoevsky_format::checkpoint3::Checkpoint3::default();
//! let _ = dostoevsky_core::seglayer::create_segment(std::path::Path::new("segments"), 1, &cp);
//! ```
//!
//! Starting a log, appending to it, rolling it, and forgetting a segment:
//!
//! ```compile_fail
//! // private: start
//! fn start(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     let _ = log.start(&dostoevsky_format::checkpoint3::Checkpoint3::default());
//! }
//! ```
//!
//! ```compile_fail
//! // private: append
//! fn append(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     let _ = log.append(&[]);
//! }
//! ```
//!
//! ```compile_fail
//! // private: roll
//! fn roll(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     let _ = log.roll(&dostoevsky_format::checkpoint3::Checkpoint3::default());
//! }
//! ```
//!
//! ```compile_fail
//! // private: retire
//! fn retire(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     log.retire(1);
//! }
//! ```
//!
//! ```compile_fail
//! // private: unpin
//! fn unpin(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     log.unpin(1);
//! }
//! ```
//!
//! The range file, an abandoned first initialisation, and the retirement of a segment:
//!
//! ```compile_fail
//! // private: write_segment_range
//! fn range(log: &dostoevsky_core::seglayer::SegLog) {
//!     let _ = dostoevsky_core::segmented_node::write_segment_range(log, 1);
//! }
//! ```
//!
//! ```compile_fail
//! // private: ensure_segment_range
//! fn range(log: &dostoevsky_core::seglayer::SegLog) {
//!     let _ = dostoevsky_core::segmented_node::ensure_segment_range(log, 1);
//! }
//! ```
//!
//! ```compile_fail
//! // private: clear_abandoned_init
//! fn clear(journal: &std::fs::File, dir: &std::path::Path) {
//!     let _ = dostoevsky_core::segmented_node::clear_abandoned_init(journal, dir, &dir.join("segments"));
//! }
//! ```
//!
//! ```compile_fail
//! // private: retire_segment
//! fn retire(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     let _ = dostoevsky_core::segmented_node::retire_segment(log, 1);
//! }
//! ```
//!
//! What reads a sealed segment may rebuild its index or its filter and write the file that holds it, and may
//! remove the files of a segment that was retired while a reader held it:
//!
//! ```compile_fail
//! // private: sealed_index
//! fn index(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     let _ = log.sealed_index(1);
//! }
//! ```
//!
//! ```compile_fail
//! // private: locate
//! fn locate(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     let _ = log.locate(0, 0);
//! }
//! ```
//!
//! ```compile_fail
//! // private: read_record
//! fn read(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     let _ = log.read_record(0, 0);
//! }
//! ```
//!
//! ```compile_fail
//! // private: read_located_record
//! fn read(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     let _ = log.read_located_record(1, 0, 0, 0);
//! }
//! ```
//!
//! ```compile_fail
//! // private: find_ids
//! fn find(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     let _ = log.find_ids(0, b"id", 1, &mut |_, _, _, _| false);
//! }
//! ```
//!
//! ```compile_fail
//! // private: prepare_id_filters
//! fn filters(log: &mut dostoevsky_core::seglayer::SegLog) {
//!     let _ = log.prepare_id_filters(&mut || true);
//! }
//! ```
//!
//! ```compile_fail
//! // private: remember_filter
//! fn filter(log: &mut dostoevsky_core::seglayer::SegLog, x: &dostoevsky_format::segindex::SegIndex) {
//!     let _ = log.remember_filter(1, x);
//! }
//! ```
//!
//! A segment's open file, through which it could be written:
//!
//! ```compile_fail
//! // private: file
//! fn file(log: &dostoevsky_core::seglayer::SegLog) {
//!     let _ = log.active().map(|a| a.file());
//! }
//! ```

pub mod entry;
pub mod errors;
pub mod goos;
pub mod seam;

pub mod admission;
pub mod backup;
pub mod batch;
pub mod cap;
pub mod id_index;
pub mod journal;
pub mod location_index;
pub mod logstate;
pub mod migration;
pub mod node;
pub mod notify;
pub mod peers;
pub mod publish_batch;
pub mod publish_queue;
pub mod repair;
pub mod replay;
pub mod retention;
pub mod seglayer;
pub mod segmented_node;
pub mod sketch;
pub mod stream;
pub mod sync;
pub mod upgrade;
pub mod workflow_log;

#[cfg(test)]
mod seglayer_tests;
#[cfg(test)]
mod seglayer_vector_tests;
#[cfg(test)]
mod sync_path_tests;
