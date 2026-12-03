//! Routing to real nodes in this process, and to fake ones that misbehave.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use mrc_common::client::Client;
use mrc_common::command;
use mrc_common::info::NodeInfo;
use mrc_common::resp::Frame;
use mrc_common::ring::Ring;
use mrc_common::ring_info::RingInfo;
use mrc_node::server::{self, ServerConfig};
use mrc_router::routing::{NODE_UNAVAILABLE, Router};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::timeout;

const VNODES: u32 = 100;
/// Refuses connections at once: no test can be given this port, and nothing
/// listens on it. (A port that is bound but not listening is not refused on
/// macOS; connecting to it times out after about 8s.)
const REFUSING: &str = "127.0.0.1:1";
const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

async fn within<T>(future: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(10), future)
        .await
        .expect("timed out")
}

fn args(parts: &[&str]) -> Vec<Bytes> {
    parts
        .iter()
        .map(|part| Bytes::copy_from_slice(part.as_bytes()))
        .collect()
}

fn err(text: &'static str) -> Frame {
    Frame::Error(text.into())
}

fn ok() -> Frame {
    Frame::Simple("OK".into())
}

fn bulk(text: &str) -> Frame {
    Frame::Bulk(Bytes::copy_from_slice(text.as_bytes()))
}

/// Start a real node on an OS-picked port.
async fn start_node() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let id = addr.clone();
    tokio::spawn(async move { server::run(listener, &id, ServerConfig::default()).await });
    addr
}

async fn start_nodes(count: usize) -> Vec<String> {
    let mut addrs = Vec::new();
    for _ in 0..count {
        addrs.push(start_node().await);
    }
    addrs
}

fn router(addrs: &[String]) -> Router {
    let members = addrs.iter().map(|addr| addr.as_str().into()).collect();
    Router::new("127.0.0.1:1", &RingInfo::new(1, VNODES, members).unwrap())
}

/// Give every reachable node of `addrs` the ring of all of them, at epoch 1,
/// as the coordinator would (D8), so each owns its keys; then a router.
async fn cluster(addrs: &[String]) -> Router {
    let mut sorted = addrs.to_vec();
    sorted.sort();
    for addr in addrs.iter().filter(|addr| *addr != REFUSING) {
        let mut push: Vec<String> = ["MRC.SETRING", addr, "1", "100"].map(String::from).to_vec();
        push.extend(sorted.iter().cloned());
        let mut c = Client::connect(addr.as_str()).await.unwrap();
        assert_eq!(within(c.command(push)).await.unwrap(), Frame::Integer(1));
    }
    router(addrs)
}

fn ring(addrs: &[String]) -> Ring {
    Ring::new(addrs.iter().map(String::as_str), VNODES)
}

/// A key owned by `addr`.
fn key_on(addrs: &[String], addr: &str) -> String {
    let ring = ring(addrs);
    (0..)
        .map(|i| format!("k{i}"))
        .find(|key| ring.owner(key.as_bytes()).is_some_and(|id| **id == *addr))
        .unwrap()
}

async fn run(router: &Router, parts: &[&str]) -> Frame {
    let command = command::parse(&args(parts)).unwrap();
    within(router.execute(command)).await
}

#[tokio::test]
async fn every_data_command_is_routed() {
    let router = cluster(&start_nodes(3).await).await;
    assert_eq!(router.epoch(), 1);
    for i in 0..20 {
        let (s, l) = (format!("s{i}"), format!("l{i}"));
        assert_eq!(run(&router, &["GET", &s]).await, Frame::NullBulk);
        assert_eq!(run(&router, &["SET", &s, "v"]).await, ok());
        assert_eq!(run(&router, &["GET", &s]).await, bulk("v"));
        assert_eq!(
            run(&router, &["RPUSH", &l, "b", "c"]).await,
            Frame::Integer(2)
        );
        assert_eq!(run(&router, &["LPUSH", &l, "a"]).await, Frame::Integer(3));
        assert_eq!(run(&router, &["LLEN", &l]).await, Frame::Integer(3));
        assert_eq!(
            run(&router, &["LRANGE", &l, "0", "-1"]).await,
            Frame::Array(vec![bulk("a"), bulk("b"), bulk("c")])
        );
        assert_eq!(run(&router, &["EXISTS", &s]).await, Frame::Integer(1));
    }
}

#[tokio::test]
async fn a_key_lives_on_its_owner_and_nowhere_else() {
    let addrs = start_nodes(3).await;
    let (router, ring) = (cluster(&addrs).await, ring(&addrs));
    let mut owned: HashMap<String, i64> = HashMap::new();
    for i in 0..100 {
        let key = format!("k{i}");
        assert_eq!(run(&router, &["SET", &key, "v"]).await, ok());
        let owner = ring.owner(key.as_bytes()).unwrap().to_string();
        *owned.entry(owner).or_default() += 1;
    }
    assert_eq!(owned.len(), 3, "the keys should reach every node");
    // A non-owner refuses to say (D9), so count what each node holds.
    for addr in &addrs {
        let mut node = Client::connect(addr.as_str()).await.unwrap();
        let info = within(node.command(args(&["MRC.INFO"]))).await.unwrap();
        let held = NodeInfo::from_frame(&info).unwrap().keys;
        assert_eq!(held, owned[addr], "{addr}");
    }
}

#[tokio::test]
async fn exists_is_split_and_summed_and_counts_repeats_s7() {
    let addrs = start_nodes(3).await;
    let router = cluster(&addrs).await;
    let [a, b, c] = [0, 1, 2].map(|i| key_on(&addrs, &addrs[i]));
    assert_eq!(
        run(&router, &["EXISTS", &a, &b, &c]).await,
        Frame::Integer(0)
    );
    run(&router, &["SET", &a, "v"]).await;
    run(&router, &["RPUSH", &c, "x"]).await;
    for (keys, expected) in [
        (vec![&a, &b, &c], 2),
        (vec![&a, &c, &a, &b, &a, &c], 5),
        (vec![&b, &b], 0),
        (vec![&c], 1),
    ] {
        let mut parts = vec!["EXISTS"];
        parts.extend(keys.iter().map(|key| key.as_str()));
        assert_eq!(run(&router, &parts).await, Frame::Integer(expected));
    }
}

#[tokio::test]
async fn a_nodes_own_errors_reach_the_client() {
    let router = cluster(&start_nodes(3).await).await;
    run(&router, &["SET", "s", "v"]).await;
    assert_eq!(run(&router, &["RPUSH", "s", "x"]).await, err(WRONGTYPE));
    assert_eq!(run(&router, &["LLEN", "s"]).await, err(WRONGTYPE));
    assert_eq!(run(&router, &["GET", "s"]).await, bulk("v"));
}

#[tokio::test]
async fn only_an_unreachable_nodes_keys_wait_d11a() {
    // M1 answered these at once with the G11 error. Since M3 a command that
    // never reached its node is retried within its 20s budget (D11a, D11c);
    // the budget's end is tested in the router's unit tests. What still
    // holds: the other node's keys are unaffected.
    let dead = REFUSING.to_string();
    let live = start_node().await;
    let addrs = [live.clone(), dead.clone()];
    let router = Arc::new(cluster(&addrs).await);
    let (good, bad) = (key_on(&addrs, &live), key_on(&addrs, &dead));

    let waiting: Vec<_> = [
        vec!["SET", &bad, "v"],
        vec!["RPUSH", &bad, "v"],
        vec!["EXISTS", &good, &bad],
        vec!["EXISTS", &bad, &good],
    ]
    .into_iter()
    .map(|parts| {
        let command = command::parse(&args(&parts)).unwrap();
        let router = Arc::clone(&router);
        tokio::spawn(async move { router.execute(command).await })
    })
    .collect();

    assert_eq!(run(&router, &["SET", &good, "v"]).await, ok());
    assert_eq!(run(&router, &["GET", &good]).await, bulk("v"));
    assert_eq!(run(&router, &["EXISTS", &good]).await, Frame::Integer(1));
    for task in &waiting {
        assert!(
            !task.is_finished(),
            "answered although its node is unreachable"
        );
    }
    for task in waiting {
        task.abort();
    }
}

#[tokio::test]
async fn a_malformed_exists_reply_is_not_summed() {
    for (raw, expected) in [
        (&b"+OK\r\n"[..], err(NODE_UNAVAILABLE)),
        (b"$1\r\n1\r\n", err(NODE_UNAVAILABLE)),
        (b":-1\r\n", err(NODE_UNAVAILABLE)),
        // More than was asked about.
        (b":3\r\n", err(NODE_UNAVAILABLE)),
        (b"-ERR its own error\r\n", err("ERR its own error")),
        (b":2\r\n", Frame::Integer(2)),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let router = router(&[addr]);
        let request = b"*3\r\n$6\r\nEXISTS\r\n$1\r\na\r\n$1\r\nb\r\n";
        let serve = async {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut got = vec![0; request.len()];
            conn.read_exact(&mut got).await.unwrap();
            assert_eq!(got, request);
            conn.write_all(raw).await.unwrap();
            conn
        };
        let (reply, _conn) =
            within(async { tokio::join!(run(&router, &["EXISTS", "a", "b"]), serve) }).await;
        assert_eq!(reply, expected, "{raw:?}");
    }
}
