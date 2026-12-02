//! The delaying proxy itself (D7c).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, Instant};

use mrc_testkit::proxy::Direction::{Replies, Requests};
use mrc_testkit::proxy::Proxy;
use mrc_testkit::within;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A proxy in front of a server that the test plays by hand.
async fn setup() -> (Proxy, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = Proxy::start(listener.local_addr().unwrap()).await;
    (proxy, listener)
}

/// Connect through the proxy; both ends of the connection.
async fn connect(proxy: &Proxy, server: &TcpListener) -> (TcpStream, TcpStream) {
    let (client, accepted) =
        within(async { tokio::join!(TcpStream::connect(proxy.addr()), server.accept()) }).await;
    (client.unwrap(), accepted.unwrap().0)
}

async fn expect(stream: &mut TcpStream, expected: &str) {
    let mut buf = vec![0; expected.len()];
    within(stream.read_exact(&mut buf)).await.unwrap();
    assert_eq!(String::from_utf8_lossy(&buf), expected);
}

/// Whatever was sent through the proxy before this has not come out of it.
fn assert_nothing_arrived(stream: &TcpStream) {
    let err = stream.try_read(&mut [0; 16]).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::WouldBlock);
}

#[tokio::test]
async fn traffic_and_closes_pass_both_ways() {
    let (proxy, server) = setup().await;
    let (mut a, mut b) = connect(&proxy, &server).await;
    a.write_all(b"ping").await.unwrap();
    expect(&mut b, "ping").await;
    b.write_all(b"pong").await.unwrap();
    expect(&mut a, "pong").await;
    drop(b);
    assert_eq!(within(a.read(&mut [0; 16])).await.unwrap(), 0);

    let (a, mut b) = connect(&proxy, &server).await;
    drop(a);
    assert_eq!(within(b.read(&mut [0; 16])).await.unwrap(), 0);
}

#[tokio::test]
async fn held_traffic_waits_for_release() {
    let (proxy, server) = setup().await;
    let (mut a, mut b) = connect(&proxy, &server).await;
    proxy.hold(Replies);
    b.write_all(b"late").await.unwrap();
    proxy.wait_held(Replies).await;
    assert_nothing_arrived(&a);
    // The other direction still flows.
    a.write_all(b"now").await.unwrap();
    expect(&mut b, "now").await;

    proxy.release(Replies);
    expect(&mut a, "late").await;
    // Nothing more is held.
    b.write_all(b"next").await.unwrap();
    expect(&mut a, "next").await;
}

#[tokio::test]
async fn hold_next_stalls_one_connection_only() {
    let (proxy, server) = setup().await;
    let (mut a1, mut b1) = connect(&proxy, &server).await;
    let (mut a2, mut b2) = connect(&proxy, &server).await;
    proxy.hold_next(Requests);
    a1.write_all(b"held").await.unwrap();
    proxy.wait_held(Requests).await;
    a2.write_all(b"free").await.unwrap();
    expect(&mut b2, "free").await;
    assert_nothing_arrived(&b1);
    proxy.release(Requests);
    expect(&mut b1, "held").await;
}

#[tokio::test]
async fn delayed_traffic_arrives_late() {
    let (proxy, server) = setup().await;
    let (mut a, mut b) = connect(&proxy, &server).await;
    let delay = Duration::from_millis(100);
    proxy.delay(Requests, delay);
    let start = Instant::now();
    a.write_all(b"slow").await.unwrap();
    expect(&mut b, "slow").await;
    assert!(start.elapsed() >= delay);
}
