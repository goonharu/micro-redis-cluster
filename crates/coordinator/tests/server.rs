//! The coordinator over real TCP, driven with the internal client.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::net::SocketAddr;
use std::time::Duration;

use common::{FakeNode, ack};
use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::ring_info::RingInfo;
use mrc_coordinator::server::{self, ServerConfig};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

/// Start a coordinator over two fake nodes that acknowledge its first ring,
/// and wait until the ring is published. Returns its address and the ring.
async fn start() -> (SocketAddr, RingInfo) {
    let nodes = [FakeNode::start(ack()).await, FakeNode::start(ack()).await];
    let members = nodes.iter().map(|node| node.id().into()).collect();
    let ring = RingInfo::new(1, 100, members).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let served = ring.clone();
    tokio::spawn(async move {
        server::run(listener, &addr.to_string(), served, ServerConfig::default())
            .await
            .unwrap();
    });
    let mut c = Client::connect(addr).await.unwrap();
    timeout(Duration::from_secs(5), async {
        while matches!(c.command(["MRC.RING"]).await.unwrap(), Frame::Error(_)) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the ring was never published");
    (addr, ring)
}

async fn ask(client: &mut Client, args: &[&'static str]) -> Frame {
    timeout(Duration::from_secs(5), client.command(args.to_vec()))
        .await
        .expect("timed out")
        .unwrap()
}

#[tokio::test]
async fn mrc_ring_returns_the_ring_q1() {
    let (addr, ring) = start().await;
    let mut c = Client::connect(addr).await.unwrap();
    let reply = ask(&mut c, &["MRC.RING"]).await;
    let members = ring
        .members()
        .iter()
        .map(|id| Frame::Bulk(id.as_bytes().to_vec().into()))
        .collect();
    assert_eq!(
        reply,
        Frame::Array(vec![
            Frame::Integer(1),
            Frame::Integer(100),
            Frame::Array(members),
        ])
    );
    assert_eq!(RingInfo::from_frame(&reply), Ok(ring));
}

#[tokio::test]
async fn mrc_info_describes_the_coordinator_d6d() {
    let (addr, _) = start().await;
    let mut c = Client::connect(addr).await.unwrap();
    let pid = std::process::id();
    let text = format!("role:coordinator\r\naddr:{addr}\r\nepoch:1\r\npid:{pid}\r\n");
    assert_eq!(ask(&mut c, &["MRC.INFO"]).await, Frame::Bulk(text.into()));
}

#[tokio::test]
async fn ping_works_and_client_commands_are_unknown_g15() {
    let (addr, _) = start().await;
    let mut c = Client::connect(addr).await.unwrap();
    assert_eq!(ask(&mut c, &["PING"]).await, Frame::Simple("PONG".into()));
    for (args, error) in [
        (
            &["GET", "k"][..],
            "ERR unknown command 'GET', with args beginning with: 'k' ",
        ),
        (
            &["SELECT", "0"],
            "ERR unknown command 'SELECT', with args beginning with: '0' ",
        ),
        (&["MRC.FOO"], "ERR unknown command 'MRC.FOO'"),
        (
            &["MRC.RING", "x"],
            "ERR wrong number of arguments for 'mrc.ring' command",
        ),
    ] {
        assert_eq!(ask(&mut c, args).await, Frame::Error(error.into()));
    }
    // The connection is still fine.
    assert_eq!(ask(&mut c, &["PING"]).await, Frame::Simple("PONG".into()));
}
