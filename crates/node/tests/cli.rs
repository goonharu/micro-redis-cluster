//! Tests of the `mrc-node` binary itself: flags and startup errors
//! (Mini 2 D4d, Mini 2 D4g, D2.3).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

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

#[test]
fn a_wildcard_bind_needs_advertise_g9() {
    for bind in ["0.0.0.0", "::"] {
        let out = mrc_node()
            .args(["--port", "7001", "--bind", bind])
            .output()
            .unwrap();
        assert!(!out.status.success(), "must refuse to start on {bind}");
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(text.contains("--advertise"), "names the flag: {text}");
    }
}

#[test]
fn a_bad_advertise_value_is_refused() {
    let out = mrc_node()
        .args(["--port", "7001", "--advertise", "nonsense"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("expected host:port"), "{text}");
}

#[test]
fn the_advertised_address_and_pid_are_reported_g9_g16() {
    let mut node = Running(
        mrc_node()
            .args(["--port", "0"])
            .args(["--advertise", "node.example:7001"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    BufReader::new(node.0.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert!(line.contains("node{addr=node.example:7001}"), "{line}");
    assert!(line.contains("listening"), "{line}");

    let mut c = TcpStream::connect(listening_addr(&line)).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c.write_all(b"*1\r\n$8\r\nMRC.INFO\r\n").unwrap();
    let text = format!(
        "role:node\r\naddr:node.example:7001\r\nid:\r\nepoch:0\r\npid:{}\r\nkeys:0\r\n",
        node.0.id()
    );
    let expected = format!("${}\r\n{text}\r\n", text.len());
    let mut got = vec![0; expected.len()];
    c.read_exact(&mut got).unwrap();
    assert_eq!(String::from_utf8_lossy(&got), expected);
}

/// The address in the "listening" log line. Tests start nodes on port 0 and
/// read the real port here: a port found free beforehand can be taken by
/// someone else before the node binds it.
fn listening_addr(line: &str) -> SocketAddr {
    let (_, addr) = line.rsplit_once("addr=").unwrap();
    addr.trim().parse().unwrap()
}

/// Kills the process when the test ends, pass or fail.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn every_log_line_has_a_utc_time_and_the_role_and_address_d6a() {
    let mut node = Running(
        mrc_node()
            .args(["--port", "0"])
            // Names only the accept loop, so the tag must survive the filter.
            .env("RUST_LOG", "mrc_common::server=debug")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = node.0.stdout.take().unwrap();
    let (tx, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let wait_for = |text: &str| loop {
        let line = lines.recv_timeout(Duration::from_secs(10)).expect(text);
        assert!(line.contains("node{addr=127.0.0.1:0}"), "{line:?}");
        assert!(!line.contains('\u{1b}'), "color codes in a file: {line:?}");
        let (time, _) = line.split_once(' ').unwrap();
        assert!(time.contains('T') && time.ends_with('Z'), "{line:?}");
        if line.contains(text) {
            break line;
        }
    };
    let addr = listening_addr(&wait_for("listening"));
    drop(TcpStream::connect(addr).unwrap());
    // Logged by the connection's own task.
    wait_for("connection closed");
}
