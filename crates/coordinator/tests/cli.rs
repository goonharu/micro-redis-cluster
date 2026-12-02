//! Tests of the `mrc-coordinator` binary itself: flags and startup errors.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::process::{Command, Output};

const NODE: &str = "127.0.0.1:7001";

/// Run the coordinator with flags it must refuse; return everything it said.
fn refused(args: &[&str]) -> String {
    let Output {
        status,
        stdout,
        stderr,
    } = Command::new(env!("CARGO_BIN_EXE_mrc-coordinator"))
        .args(args)
        .output()
        .unwrap();
    assert!(!status.success(), "must refuse {args:?}");
    String::from_utf8_lossy(&stdout).into_owned() + &String::from_utf8_lossy(&stderr)
}

#[test]
fn port_and_at_least_one_node_are_required_g14_g18() {
    assert!(refused(&["--node", NODE]).contains("--port"));
    assert!(refused(&["--port", "7070"]).contains("--node"));
}

#[test]
fn duplicate_members_are_refused_g14() {
    let text = refused(&["--port", "7070", "--node", NODE, "--node", NODE]);
    assert!(text.contains(NODE) && text.contains("twice"), "{text}");
}

#[test]
fn a_member_must_be_host_port() {
    let text = refused(&["--port", "7070", "--node", "nonsense"]);
    assert!(text.contains("expected host:port"), "{text}");
}

#[test]
fn vnodes_must_be_within_bounds_g6() {
    for bad in ["0", "65537", "-1", "x", "4294967297"] {
        let text = refused(&["--port", "7070", "--node", NODE, "--vnodes", bad]);
        assert!(text.contains("--vnodes") || text.contains("'-1'"), "{text}");
    }
}

#[test]
fn a_port_in_use_gives_a_clear_message() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let text = refused(&["--port", &port, "--node", NODE]);
    assert!(
        text.contains(&format!("cannot listen on 127.0.0.1:{port}")),
        "{text}"
    );
    assert!(text.contains("coordinator{addr="), "{text}");
}
