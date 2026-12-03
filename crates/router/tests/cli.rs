//! Tests of the `mrc-router` binary itself: flags and startup.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use mrc_common::ring_info::RingInfo;
use mrc_common::server::ServerConfig;
use tokio::net::TcpListener;

/// Refuses connections at once: no test can be given this port, and nothing
/// listens on it. (A port that is bound but not listening is not refused on
/// macOS; connecting to it times out after about 8s.)
const REFUSING: &str = "127.0.0.1:1";

fn mrc_router() -> Command {
    Command::new(env!("CARGO_BIN_EXE_mrc-router"))
}

/// Run the router with flags it must refuse; return everything it said.
fn refused(args: &[&str]) -> String {
    let Output {
        status,
        stdout,
        stderr,
    } = mrc_router().args(args).output().unwrap();
    assert!(!status.success(), "must refuse {args:?}");
    String::from_utf8_lossy(&stdout).into_owned() + &String::from_utf8_lossy(&stderr)
}

/// Start a node and a coordinator over it in this process. The coordinator
/// publishes its ring once the node has installed it (D8).
async fn start_coordinator() -> String {
    let node = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node_id = node.local_addr().unwrap().to_string();
    let ring = RingInfo::new(1, 100, vec![node_id.as_str().into()]).unwrap();
    tokio::spawn(async move {
        mrc_node::server::run(node, &node_id, ServerConfig::default()).await;
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let id = addr.clone();
    tokio::spawn(async move {
        mrc_coordinator::server::run(listener, &id, ring, ServerConfig::default())
            .await
            .unwrap();
    });
    addr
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
fn port_and_coordinator_are_required_g18() {
    assert!(refused(&["--coordinator", "127.0.0.1:7070"]).contains("--port"));
    assert!(refused(&["--port", "6379"]).contains("--coordinator"));
}

#[test]
fn a_wildcard_bind_needs_advertise_g9() {
    let text = refused(&[
        "--port",
        "6379",
        "--bind",
        "0.0.0.0",
        "--coordinator",
        "127.0.0.1:7070",
    ]);
    assert!(text.contains("--advertise"), "{text}");
}

#[test]
fn without_a_coordinator_it_retries_10s_then_exits_1_q1() {
    let start = Instant::now();
    let out = mrc_router()
        .args(["--port", "0", "--coordinator", REFUSING])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(start.elapsed() > Duration::from_secs(9), "gave up early");
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains(REFUSING), "{text}");
    assert!(!text.contains("listening"), "bound without a ring: {text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn it_installs_the_ring_then_listens_and_answers_q1_g9() {
    let coordinator = start_coordinator().await;
    let mut router = Running(
        mrc_router()
            .args(["--port", "0", "--coordinator", &coordinator])
            .args(["--advertise", "router.example:6379"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut lines = BufReader::new(router.0.stdout.take().unwrap()).lines();
    let mut next = || lines.next().unwrap().unwrap();
    let installed = next();
    assert!(
        installed.contains("router{addr=router.example:6379}"),
        "{installed}"
    );
    assert!(installed.contains("ring installed"), "{installed}");
    let listening = next();
    assert!(listening.contains("listening"), "{listening}");

    let (_, addr) = listening.rsplit_once("addr=").unwrap();
    let mut c = TcpStream::connect(addr.trim().parse::<SocketAddr>().unwrap()).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c.write_all(b"*1\r\n$8\r\nMRC.INFO\r\n").unwrap();
    let text = format!(
        "role:router\r\naddr:router.example:6379\r\nepoch:1\r\npid:{}\r\n",
        router.0.id()
    );
    let expected = format!("${}\r\n{text}\r\n", text.len());
    let mut got = vec![0; expected.len()];
    c.read_exact(&mut got).unwrap();
    assert_eq!(String::from_utf8_lossy(&got), expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_port_in_use_gives_a_clear_message() {
    let coordinator = start_coordinator().await;
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let text = refused(&["--port", &port, "--coordinator", &coordinator]);
    assert!(
        text.contains(&format!("cannot listen on 127.0.0.1:{port}")),
        "{text}"
    );
}
