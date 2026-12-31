//! A store below a directory that this user may pass through but not list or write, as a host that keeps each
//! tenant's directory under a `0711` parent sets it up.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;

use dostoevsky_core::journal::mkdir_durable;

#[test]
fn a_parent_that_can_only_be_passed_through_does_not_stop_a_store_opening() {
    let top = std::env::temp_dir().join(format!("dost-traverse-{}", std::process::id()));
    let parent = top.join("parent");
    let store = parent.join("mine").join("store");
    fs::create_dir_all(&store).unwrap();
    let mode = |m| fs::set_permissions(&parent, fs::Permissions::from_mode(m)).unwrap();
    mode(0o111);
    let made = mkdir_durable(&store);
    mode(0o700);
    fs::remove_dir_all(&top).unwrap();
    // The superuser is not refused and passes either way.
    made.unwrap();
}
