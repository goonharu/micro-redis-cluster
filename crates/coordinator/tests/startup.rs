//! The coordinator's startup (D8, M3-G2): the first ring is pushed to every
//! node, and published only once all of them have installed it.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::{FakeNode, Script, ack, always};
use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::ring_info::RingInfo;
use mrc_common::server::OVER_CAP;
use mrc_coordinator::server::{self, NOT_READY, ServerConfig};
use mrc_coordinator::startup::StartupError;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

const LIMIT: Duration = Duration::from_secs(10);

fn ring_of(nodes: &[&FakeNode]) -> RingInfo {
    let members = nodes.iter().map(|node| node.id().into()).collect();
    RingInfo::new(1, 100, members).unwrap()
}

/// Start a coordinator for `ring`; the handle ends only if it gives up.
async fn start(ring: RingInfo) -> (SocketAddr, JoinHandle<Result<(), StartupError>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let running = tokio::spawn(async move {
        server::run(listener, &addr.to_string(), ring, ServerConfig::default()).await
    });
    (addr, running)
}

/// The coordinator's answer to `args`.
async fn ask(addr: SocketAddr, args: &[&'static str]) -> Frame {
    let mut c = Client::connect(addr).await.unwrap();
    timeout(LIMIT, c.command(args.to_vec()))
        .await
        .expect("timed out")
        .unwrap()
}

fn epoch_line(info: &Frame) -> String {
    let Frame::Bulk(text) = info else {
        panic!("not an MRC.INFO reply: {info:?}");
    };
    let text = String::from_utf8_lossy(text).into_owned();
    text.lines()
        .find(|line| line.starts_with("epoch:"))
        .unwrap()
        .to_owned()
}

/// Wait until `MRC.RING` answers with a ring.
async fn wait_published(addr: SocketAddr) -> Frame {
    timeout(LIMIT, async {
        loop {
            let reply = ask(addr, &["MRC.RING"]).await;
            if !matches!(reply, Frame::Error(_)) {
                return reply;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the ring was never published")
}

/// Wait for the coordinator to give up, and say why.
async fn gives_up(running: JoinHandle<Result<(), StartupError>>) -> String {
    let result = timeout(LIMIT, running).await.expect("it did not give up");
    result
        .unwrap()
        .expect_err("it must not succeed")
        .to_string()
}

#[tokio::test]
async fn the_ring_is_published_only_once_every_node_has_it_d8() {
    let quick = FakeNode::start(ack()).await;
    let slow = FakeNode::start_with(0, 0, ack()).await;
    let ring = ring_of(&[&quick, &slow]);
    let (addr, _running) = start(ring.clone()).await;

    // Wait until the slow node has the push in hand, then look.
    timeout(LIMIT, async {
        while slow.pushes().is_empty() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    for command in ["MRC.RING", "MRC.STATUS"] {
        assert_eq!(ask(addr, &[command]).await, Frame::Error(NOT_READY.into()));
    }
    assert_eq!(epoch_line(&ask(addr, &["MRC.INFO"]).await), "epoch:0");

    slow.release();
    let published = wait_published(addr).await;
    assert_eq!(RingInfo::from_frame(&published), Ok(ring.clone()));
    assert_eq!(epoch_line(&ask(addr, &["MRC.INFO"]).await), "epoch:1");

    // Each node was told the whole ring, under its own ID, exactly once.
    for node in [&quick, &slow] {
        let pushes = node.pushes();
        assert_eq!(pushes.len(), 1);
        assert_eq!(**pushes[0].id(), *node.id());
        assert_eq!(pushes[0].ring(), &ring);
    }
}

#[tokio::test]
async fn a_node_that_drops_connections_is_tried_again_d12e() {
    let flaky = FakeNode::start_with(3, usize::MAX >> 4, ack()).await;
    let (addr, _running) = start(ring_of(&[&flaky])).await;
    wait_published(addr).await;
    // The dropped connections never got to say anything.
    assert_eq!(flaky.pushes().len(), 1);
}

#[tokio::test]
async fn a_node_turning_connections_away_at_its_cap_is_tried_again_m3_g11() {
    let script: Script = Arc::new(|n, push| {
        if n < 2 {
            Frame::Error(OVER_CAP.into())
        } else {
            Frame::Integer(push.ring().epoch())
        }
    });
    let busy = FakeNode::start(script).await;
    let (addr, _running) = start(ring_of(&[&busy])).await;
    wait_published(addr).await;
    assert_eq!(busy.pushes().len(), 3);
}

#[tokio::test]
async fn a_node_with_another_ring_stops_the_startup_m3_g2() {
    let good = FakeNode::start(ack()).await;
    let old = FakeNode::start(always(Frame::Integer(3))).await;
    let (addr, running) = start(ring_of(&[&good, &old])).await;
    let why = gives_up(running).await;
    assert!(why.contains(&old.id()) && why.contains("epoch 3"), "{why}");
    // It stopped serving, too.
    assert!(Client::connect(addr).await.is_err());
}

#[tokio::test]
async fn an_error_reply_stops_the_startup_m3_g2() {
    let text = "ERR mrc id is 127.0.0.1:9, not someone else";
    let other = FakeNode::start(always(Frame::Error(text.into()))).await;
    let (_, running) = start(ring_of(&[&other])).await;
    let why = gives_up(running).await;
    assert!(
        why.contains("refused the first ring") && why.contains(text),
        "{why}"
    );
}

#[tokio::test]
async fn a_malformed_reply_stops_the_startup_m3_g2() {
    let odd = FakeNode::start(always(Frame::Simple("OK".into()))).await;
    let (_, running) = start(ring_of(&[&odd])).await;
    let why = gives_up(running).await;
    assert!(why.contains("malformed"), "{why}");
}
