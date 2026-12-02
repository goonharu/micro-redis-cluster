//! Tests of the `mrc-node` binary itself: flags and startup errors
//! (Mini 2 D4d, Mini 2 D4g, D2.3).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::process::Command;

fn mrc_node() -> Command {
    Command::new(env!("CARGO_BIN_EXE_mrc-node"))
}

#[test]
fn version_matches_the_package_version() {
    // Mini 2 BUG-007: `--version` once printed the wrong version.
    let out = mrc_node().arg("--version").output().unwrap();
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        format!("mrc-node {}", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn port_is_required_d2_3() {
    let out = mrc_node().output().unwrap();
    assert!(!out.status.success(), "must refuse to start without --port");
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("--port"), "names the missing flag: {text}");
}

#[test]
fn a_port_in_use_gives_a_clear_message() {
    // Mini 2 BUG-008: this once printed a Rust debug struct (`Os { code: 48, … }`).
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let out = mrc_node().args(["--port", &port]).output().unwrap();
    assert!(!out.status.success(), "must exit with an error");
    let text = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
    assert!(
        text.contains(&format!("cannot listen on 127.0.0.1:{port}")),
        "{text}"
    );
    assert!(text.contains("already in use"), "{text}");
    assert!(text.contains("--port"), "names the flag to fix it: {text}");
    assert!(!text.contains("Os {"), "no debug struct: {text}");
}
