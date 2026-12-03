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

// --- M3-G12: holds chosen by the first command, and cut() ---

const RING: &str = "*1\r\n$8\r\nMRC.RING\r\n";
const PING: &str = "*1\r\n$4\r\nPING\r\n";

/// The caller's side has been closed: reading gives EOF or an error.
async fn expect_closed(stream: &mut TcpStream) {
    let read = within(stream.read(&mut [0; 16])).await;
    assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
}

#[tokio::test]
async fn a_command_hold_stalls_only_connections_that_begin_with_it() {
    let (proxy, server) = setup().await;
    proxy.hold_command(Requests, "mrc.ring");
    let (mut a1, mut b1) = connect(&proxy, &server).await;
    let (mut a2, mut b2) = connect(&proxy, &server).await;
    a1.write_all(RING.as_bytes()).await.unwrap();
    proxy.wait_held(Requests).await;
    // Another connection, beginning with something else, flows.
    a2.write_all(PING.as_bytes()).await.unwrap();
    expect(&mut b2, PING).await;
    a2.write_all(RING.as_bytes()).await.unwrap();
    expect(&mut b2, RING).await;
    assert_nothing_arrived(&b1);

    proxy.release(Requests);
    expect(&mut b1, RING).await;
    // The rule is gone with the release.
    let (mut a3, mut b3) = connect(&proxy, &server).await;
    a3.write_all(RING.as_bytes()).await.unwrap();
    expect(&mut b3, RING).await;
}

#[tokio::test]
async fn a_command_hold_on_replies_holds_that_connections_replies() {
    let (proxy, server) = setup().await;
    proxy.hold_command(Replies, "PING");
    let (mut a1, mut b1) = connect(&proxy, &server).await;
    let (mut a2, mut b2) = connect(&proxy, &server).await;
    a1.write_all(PING.as_bytes()).await.unwrap();
    expect(&mut b1, PING).await;
    a2.write_all(RING.as_bytes()).await.unwrap();
    expect(&mut b2, RING).await;
    b1.write_all(b"+PONG\r\n").await.unwrap();
    proxy.wait_held(Replies).await;
    b2.write_all(b"*0\r\n").await.unwrap();
    expect(&mut a2, "*0\r\n").await;
    assert_nothing_arrived(&a1);
    proxy.release(Replies);
    expect(&mut a1, "+PONG\r\n").await;
}

#[tokio::test]
async fn a_cut_closes_the_callers_side_and_the_held_request_arrives_later() {
    let (proxy, server) = setup().await;
    let (mut a, mut b) = connect(&proxy, &server).await;
    proxy.hold(Requests);
    a.write_all(b"late copy").await.unwrap();
    proxy.wait_held(Requests).await;
    proxy.cut();
    // The caller sees its connection break at once...
    expect_closed(&mut a).await;
    assert_nothing_arrived(&b);
    // ...and the target gets the request only when the test says so, then
    // the end of the connection. Its reply goes nowhere.
    proxy.release(Requests);
    expect(&mut b, "late copy").await;
    let _ = b.write_all(b"+OK\r\n").await;
    assert_eq!(within(b.read(&mut [0; 16])).await.unwrap(), 0);

    // A connection opened after the cut is not cut.
    let (mut a, mut b) = connect(&proxy, &server).await;
    a.write_all(b"fresh").await.unwrap();
    expect(&mut b, "fresh").await;
    b.write_all(b"reply").await.unwrap();
    expect(&mut a, "reply").await;
}

#[tokio::test]
async fn a_cut_with_nothing_held_closes_both_sides() {
    let (proxy, server) = setup().await;
    let (mut a, mut b) = connect(&proxy, &server).await;
    a.write_all(b"sent").await.unwrap();
    expect(&mut b, "sent").await;
    proxy.cut();
    expect_closed(&mut a).await;
    assert_eq!(within(b.read(&mut [0; 16])).await.unwrap(), 0);
}

#[tokio::test]
async fn a_cut_drops_a_held_reply() {
    let (proxy, server) = setup().await;
    let (mut a, mut b) = connect(&proxy, &server).await;
    proxy.hold(Replies);
    b.write_all(b"lost").await.unwrap();
    proxy.wait_held(Replies).await;
    proxy.cut();
    expect_closed(&mut a).await;
    proxy.release(Replies);
    // The target is not blocked: it can still write, and sees the end.
    let _ = b.write_all(b"more").await;
    assert_eq!(within(b.read(&mut [0; 16])).await.unwrap(), 0);
}

#[tokio::test]
async fn hold_no_more_lets_new_traffic_pass_and_keeps_what_is_held() {
    let (proxy, server) = setup().await;
    proxy.hold_command(Requests, "mrc.ring");
    let (mut a1, mut b1) = connect(&proxy, &server).await;
    a1.write_all(RING.as_bytes()).await.unwrap();
    proxy.wait_held(Requests).await;
    proxy.hold_no_more(Requests);
    // A new connection with the same first command passes now.
    let (mut a2, mut b2) = connect(&proxy, &server).await;
    a2.write_all(RING.as_bytes()).await.unwrap();
    expect(&mut b2, RING).await;
    assert_nothing_arrived(&b1);
    proxy.release(Requests);
    expect(&mut b1, RING).await;
}

// --- M4-G2: hold the reply to a named command anywhere on a connection ---

const SETRING: &str = "*2\r\n$11\r\nMRC.SETRING\r\n$1\r\n2\r\n";

#[tokio::test]
async fn a_reply_hold_waits_for_that_command_only_anywhere_on_a_connection() {
    let (proxy, server) = setup().await;
    proxy.hold_reply_to("mrc.setring");
    let (mut a1, mut b1) = connect(&proxy, &server).await;
    let (mut a2, mut b2) = connect(&proxy, &server).await;
    // Not the first command: the reply before it passes.
    a1.write_all(PING.as_bytes()).await.unwrap();
    expect(&mut b1, PING).await;
    b1.write_all(b"+PONG\r\n").await.unwrap();
    expect(&mut a1, "+PONG\r\n").await;
    a1.write_all(SETRING.as_bytes()).await.unwrap();
    expect(&mut b1, SETRING).await;
    b1.write_all(b":2\r\n").await.unwrap();
    proxy.wait_held(Replies).await;

    // Another connection's commands flow, whole even when a reply comes in
    // two pieces.
    for _ in 0..3 {
        a2.write_all(PING.as_bytes()).await.unwrap();
        expect(&mut b2, PING).await;
        b2.write_all(b"+PO").await.unwrap();
        b2.write_all(b"NG\r\n").await.unwrap();
        expect(&mut a2, "+PONG\r\n").await;
    }
    assert_nothing_arrived(&a1);

    proxy.release(Replies);
    expect(&mut a1, ":2\r\n").await;
    // The rule is gone with the release.
    a2.write_all(SETRING.as_bytes()).await.unwrap();
    expect(&mut b2, SETRING).await;
    b2.write_all(b":2\r\n").await.unwrap();
    expect(&mut a2, ":2\r\n").await;
}

// --- M4-G8: a target the proxy cannot reach yet is retried ---

/// An address with nothing listening on it (yet).
async fn free_addr() -> std::net::SocketAddr {
    let spare = TcpListener::bind("127.0.0.1:0").await.unwrap();
    spare.local_addr().unwrap()
}

/// Wait until the proxy has failed to reach its target at least once.
async fn a_connect_failed(proxy: &Proxy) {
    within(async {
        while proxy.connect_failures() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
}

#[tokio::test]
async fn a_target_not_reachable_yet_is_retried_while_the_caller_waits() {
    let target = free_addr().await;
    let proxy = Proxy::start(target).await;
    let mut a = within(TcpStream::connect(proxy.addr())).await.unwrap();
    a.write_all(PING.as_bytes()).await.unwrap();
    a_connect_failed(&proxy).await;
    // The caller is still connected, waiting, as on a slow network.
    assert_nothing_arrived(&a);

    let server = TcpListener::bind(target).await.unwrap();
    let (mut b, _) = within(server.accept()).await.unwrap();
    expect(&mut b, PING).await;
    b.write_all(b"+PONG\r\n").await.unwrap();
    expect(&mut a, "+PONG\r\n").await;
}

#[tokio::test]
async fn stop_closes_a_caller_waiting_for_its_target() {
    let proxy = Proxy::start(free_addr().await).await;
    let mut a = within(TcpStream::connect(proxy.addr())).await.unwrap();
    a_connect_failed(&proxy).await;
    proxy.stop();
    expect_closed(&mut a).await;
}

#[tokio::test]
async fn stop_closes_open_and_new_connections() {
    let (proxy, server) = setup().await;
    let (mut a, _b) = connect(&proxy, &server).await;
    proxy.stop();
    let mut buf = [0; 1];
    assert_eq!(within(a.read(&mut buf)).await.unwrap(), 0);
    let mut late = TcpStream::connect(proxy.addr()).await.unwrap();
    let _ = late.write_all(RING.as_bytes()).await;
    assert!(matches!(within(late.read(&mut buf)).await, Ok(0) | Err(_)));
}
