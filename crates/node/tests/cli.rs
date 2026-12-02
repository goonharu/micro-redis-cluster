//! Tests of the `mrc-node` binary itself: flags and startup errors
//! (Mini 2 D4d, Mini 2 D4g, D2.3).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{BufRead, BufReader};
use std::net::TcpStream;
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
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = free.local_addr().unwrap();
    drop(free);
    let mut node = Running(
        mrc_node()
            .args(["--port", &addr.port().to_string()])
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
        assert!(line.contains(&format!("node{{addr={addr}}}")), "{line:?}");
        assert!(!line.contains('\u{1b}'), "color codes in a file: {line:?}");
        let (time, _) = line.split_once(' ').unwrap();
        assert!(time.contains('T') && time.ends_with('Z'), "{line:?}");
        if line.contains(text) {
            break;
        }
    };
    wait_for("listening");
    drop(TcpStream::connect(addr).unwrap());
    // Logged by the connection's own task.
    wait_for("connection closed");
}
