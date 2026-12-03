//! The fake coordinator (M3-G12).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::ring_info::RingInfo;
use mrc_testkit::coordinator::FakeCoordinator;
use mrc_testkit::{ask, within};

fn ring(epoch: i64, members: &[&str]) -> RingInfo {
    RingInfo::new(epoch, 100, members.iter().map(|m| (*m).into()).collect()).unwrap()
}

#[tokio::test]
async fn it_answers_mrc_ring_with_what_the_test_sets() {
    let first = ring(1, &["127.0.0.1:7001"]);
    let coordinator = FakeCoordinator::start(&first).await;
    let mut c = within(Client::connect(coordinator.addr())).await.unwrap();
    assert_eq!(
        RingInfo::from_frame(&ask(&mut c, &["MRC.RING"]).await),
        Ok(first)
    );

    let second = ring(4, &["127.0.0.1:7001", "127.0.0.1:7002"]);
    coordinator.publish(&second);
    assert_eq!(
        RingInfo::from_frame(&ask(&mut c, &["mrc.ring"]).await),
        Ok(second)
    );

    let odd = Frame::Simple("OK".into());
    coordinator.set_reply(odd.clone());
    assert_eq!(ask(&mut c, &["MRC.RING"]).await, odd);
    assert_eq!(coordinator.fetches(), 3);
}

#[tokio::test]
async fn it_follows_the_session_rules_and_counts_only_ring_fetches() {
    let coordinator = FakeCoordinator::start(&ring(1, &["127.0.0.1:7001"])).await;
    let mut c = within(Client::connect(coordinator.addr())).await.unwrap();
    assert_eq!(ask(&mut c, &["PING"]).await, Frame::Simple("PONG".into()));
    assert_eq!(
        ask(&mut c, &["MRC.INFO"]).await,
        Frame::Error("ERR fake coordinator: only MRC.RING".into())
    );
    assert!(matches!(ask(&mut c, &["GET", "k"]).await, Frame::Error(_)));
    assert_eq!(coordinator.fetches(), 0);
}
