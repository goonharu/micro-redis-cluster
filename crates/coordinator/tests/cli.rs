//! Tests of the `mrc-coordinator` binary itself: flags and startup errors.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::{Command, Output};
use std::thread;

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

#[test]
fn a_node_with_another_ring_makes_it_exit_1_m3_g2() {
    // A node that answers the first ring with epoch 3, as one from another
    // cluster would.
    let node = TcpListener::bind("127.0.0.1:0").unwrap();
    let id = node.local_addr().unwrap().to_string();
    let request = format!(
        "*5\r\n$11\r\nMRC.SETRING\r\n${len}\r\n{id}\r\n$1\r\n1\r\n$3\r\n100\r\n${len}\r\n{id}\r\n",
        len = id.len()
    );
    let answering = thread::spawn(move || {
        let (mut conn, _) = node.accept().unwrap();
        let mut got = vec![0; request.len()];
        conn.read_exact(&mut got).unwrap();
        assert_eq!(String::from_utf8_lossy(&got), request);
        conn.write_all(b":3\r\n").unwrap();
    });
    let text = refused(&["--port", "0", "--node", &id]);
    answering.join().unwrap();
    assert!(text.contains("cannot start"), "{text}");
    assert!(text.contains("epoch 3, not 1"), "{text}");
}
