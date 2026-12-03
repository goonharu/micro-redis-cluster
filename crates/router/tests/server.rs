//! A router over real TCP, in front of real nodes in this process.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::ring::Ring;
use mrc_common::ring_info::RingInfo;
use mrc_router::routing::{NODE_UNAVAILABLE, Router};
use mrc_router::server::{self, ServerConfig};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(10);
/// Refuses connections at once: no test can be given this port, and nothing
/// listens on it. (A port that is bound but not listening is not refused on
/// macOS; connecting to it times out after about 8s.)
const REFUSING: &str = "127.0.0.1:1";

async fn start_node() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let id = addr.clone();
    tokio::spawn(async move {
        mrc_node::server::run(listener, &id, ServerConfig::default()).await;
    });
    addr
}

/// Start a router over `nodes`, with ring epoch 5. Every reachable node gets
/// that ring first, as the coordinator would give it (D8).
async fn start_router(nodes: &[String]) -> SocketAddr {
    let real: Vec<String> = nodes
        .iter()
        .filter(|node| *node != REFUSING)
        .cloned()
        .collect();
    start_router_over(nodes, &real).await
}

/// The same, giving the ring only to the real nodes among `nodes`.
async fn start_router_over(nodes: &[String], real: &[String]) -> SocketAddr {
    let members: Vec<_> = nodes.iter().map(|addr| addr.as_str().into()).collect();
    let info = RingInfo::new(5, 100, members).unwrap();
    for node in real {
        let mut push = vec!["MRC.SETRING", node, "5", "100"];
        push.extend(info.members().iter().map(|id| &**id));
        let mut c = Client::connect(node.as_str()).await.unwrap();
        assert_eq!(ask(&mut c, &push).await, Frame::Integer(5));
    }
    let router = Router::new("127.0.0.1:1", &info);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        server::run(listener, &addr.to_string(), router, ServerConfig::default()).await;
    });
    addr
}

async fn ask(client: &mut Client, parts: &[&str]) -> Frame {
    let args: Vec<Bytes> = parts
        .iter()
        .map(|part| Bytes::copy_from_slice(part.as_bytes()))
        .collect();
    let reply = timeout(LIMIT, client.command(args)).await;
    reply.expect("timed out").unwrap()
}

fn err(text: &str) -> Frame {
    Frame::Error(Bytes::copy_from_slice(text.as_bytes()))
}

#[tokio::test]
async fn data_commands_work_through_any_router() {
    let nodes = [start_node().await, start_node().await, start_node().await];
    let mut one = Client::connect(start_router(&nodes).await).await.unwrap();
    let mut two = Client::connect(start_router(&nodes).await).await.unwrap();
    for i in 0..50 {
        let key = format!("k{i}");
        assert_eq!(
            ask(&mut one, &["RPUSH", &key, "a"]).await,
            Frame::Integer(1)
        );
        assert_eq!(
            ask(&mut two, &["RPUSH", &key, "b"]).await,
            Frame::Integer(2)
        );
        assert_eq!(
            ask(&mut one, &["LRANGE", &key, "0", "-1"]).await,
            Frame::Array(vec![Frame::Bulk("a".into()), Frame::Bulk("b".into())])
        );
    }
}

#[tokio::test]
async fn ping_select_and_errors_are_answered_by_the_router() {
    // The only node is unreachable, so nothing here can have come from it.
    let node = REFUSING.to_string();
    let mut c = Client::connect(start_router(&[node]).await).await.unwrap();
    assert_eq!(ask(&mut c, &["PING"]).await, Frame::Simple("PONG".into()));
    assert_eq!(
        ask(&mut c, &["SELECT", "0"]).await,
        Frame::Simple("OK".into())
    );
    for (parts, text) in [
        (
            &["SELECT", "1"][..],
            "ERR SELECT is not allowed in cluster mode",
        ),
        (&["GET"], "ERR wrong number of arguments for 'get' command"),
        (
            &["LRANGE", "k", "x", "0"],
            "ERR value is not an integer or out of range",
        ),
        (&["FOO"], "ERR unknown command 'FOO'"),
        (&["MRC.RING"], "ERR unknown command 'MRC.RING'"),
        (&["MRC.STATUS"], "ERR unknown command 'MRC.STATUS'"),
        (&["mrc.foo"], "ERR unknown command 'mrc.foo'"),
    ] {
        assert_eq!(ask(&mut c, parts).await, err(text));
    }
}

#[tokio::test]
async fn mrc_info_describes_the_router_itself_d6d() {
    let addr = start_router(&[start_node().await]).await;
    let mut c = Client::connect(addr).await.unwrap();
    let pid = std::process::id();
    let text = format!("role:router\r\naddr:{addr}\r\nepoch:5\r\npid:{pid}\r\n");
    assert_eq!(ask(&mut c, &["MRC.INFO"]).await, Frame::Bulk(text.into()));
}

/// A broken node: it answers every command with a malformed refusal, which
/// the router never retries (G11 at once). It keeps its connections open.
async fn start_broken_node() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((conn, _)) = listener.accept().await {
            tokio::spawn(async move {
                let (read, mut write) = conn.into_split();
                let mut lines = BufReader::new(read).lines();
                // A command is `*<n>` then `$<len>` and the bytes per
                // argument, two lines each; the arguments here have no CRLF.
                while let Ok(Some(header)) = lines.next_line().await {
                    let Some(count) = header
                        .strip_prefix('*')
                        .and_then(|n| n.parse::<usize>().ok())
                    else {
                        return;
                    };
                    for _ in 0..count * 2 {
                        if !matches!(lines.next_line().await, Ok(Some(_))) {
                            return;
                        }
                    }
                    if write.write_all(b"-MRCMOVED x\r\n").await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test]
async fn an_error_on_one_key_leaves_the_client_connected_g11() {
    // M1 used an unreachable node here; since M3 that command is retried for
    // up to 20s (D11a, D11c), so a node whose reply is never retried stands
    // in for it.
    let dead = start_broken_node().await;
    let live = start_node().await;
    let nodes = [live.clone(), dead.clone()];
    let ring = Ring::new(nodes.iter().map(String::as_str), 100);
    let key_on = |addr: &str| {
        (0..)
            .map(|i| format!("k{i}"))
            .find(|key| ring.owner(key.as_bytes()).is_some_and(|id| **id == *addr))
            .unwrap()
    };
    let (good, bad) = (key_on(&live), key_on(&dead));

    let router = start_router_over(&nodes, std::slice::from_ref(&live)).await;
    let mut c = Client::connect(router).await.unwrap();
    for _ in 0..3 {
        assert_eq!(
            ask(&mut c, &["SET", &bad, "v"]).await,
            err(NODE_UNAVAILABLE)
        );
        assert_eq!(
            ask(&mut c, &["SET", &good, "v"]).await,
            Frame::Simple("OK".into())
        );
    }
}

#[tokio::test]
async fn a_protocol_error_is_answered_then_closed() {
    let mut c = TcpStream::connect(start_router(&[start_node().await]).await)
        .await
        .unwrap();
    c.write_all(b"PING\r\n").await.unwrap();
    let mut text = String::new();
    let read = timeout(LIMIT, c.read_to_string(&mut text)).await;
    read.expect("timed out").unwrap();
    assert_eq!(text, "-ERR Protocol error: expected '*', got 'P'\r\n");
}
