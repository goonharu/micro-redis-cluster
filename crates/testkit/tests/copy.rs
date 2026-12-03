//! The coordinator's copy step (steps 2-3) against real nodes prepared by
//! hand (M3 step 17): every frozen key reaches its owner under the next ring
//! with its whole value, and copying again is safe (I2).
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::cell::Cell;
use std::collections::BTreeMap;

use mrc_common::client::Client;
use mrc_common::migration::Split;
use mrc_common::resp::Frame;
use mrc_common::ring::NodeId;
use mrc_common::ring_info::RingInfo;
use mrc_common::ring_push::{PREPARE, RingPush, SETRING};
use mrc_common::server::ServerConfig;
use mrc_coordinator::copy::copy_source;
use mrc_coordinator::link::Links;
use mrc_testkit::{ask, bulk, ok, within};
use tokio::net::TcpListener;

/// Start a fresh node; its address is its ID.
async fn node() -> NodeId {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let id = listener.local_addr().unwrap().to_string();
    let name = id.clone();
    tokio::spawn(async move {
        mrc_node::server::run(listener, &name, ServerConfig::default()).await;
    });
    id.as_str().into()
}

async fn client(node: &NodeId) -> Client {
    within(Client::connect(&**node)).await.unwrap()
}

fn ring(epoch: i64, members: &[&NodeId]) -> RingInfo {
    RingInfo::new(epoch, 100, members.iter().map(|m| (*m).clone()).collect()).unwrap()
}

/// Send a ring push and return the reply.
async fn push(command: &'static str, node: &NodeId, ring: &RingInfo) -> Frame {
    let args = RingPush::new(node.clone(), ring.clone())
        .unwrap()
        .to_args(command);
    within(client(node).await.command(args)).await.unwrap()
}

/// The keys written, and what each holds: a string `v<i>`, or for every
/// third key a list `[a<i>, b<i>]`.
fn value(i: usize) -> Vec<String> {
    if i.is_multiple_of(3) {
        vec![format!("a{i}"), format!("b{i}")]
    } else {
        vec![format!("v{i}")]
    }
}

/// One connection per node, reused, as a router would (thousands of
/// short-lived connections make macOS drop connects).
#[derive(Default)]
struct Clients(BTreeMap<NodeId, Client>);

impl Clients {
    async fn to(&mut self, node: &NodeId) -> &mut Client {
        if !self.0.contains_key(node) {
            let c = client(node).await;
            self.0.insert(node.clone(), c);
        }
        self.0.get_mut(node).unwrap()
    }
}

/// Write `count` keys, each to its owner under `ring`.
async fn fill(ring: &RingInfo, count: usize) -> BTreeMap<String, Vec<String>> {
    let owners = ring.ring();
    let mut data = BTreeMap::new();
    let mut clients = Clients::default();
    for i in 0..count {
        let key = format!("k{i}");
        let owner = owners.owner(key.as_bytes()).unwrap().clone();
        let c = clients.to(&owner).await;
        let value = value(i);
        if value.len() == 1 {
            assert_eq!(ask(c, &["SET", &key, &value[0]]).await, ok());
        } else {
            let mut parts = vec!["RPUSH", key.as_str()];
            parts.extend(value.iter().map(String::as_str));
            assert_eq!(ask(c, &parts).await, Frame::Integer(2));
        }
        data.insert(key, value);
    }
    data
}

/// What `c` serves for `key`.
async fn read(c: &mut Client, key: &str, expected: &[String]) -> Frame {
    if expected.len() == 1 {
        ask(c, &["GET", key]).await
    } else {
        ask(c, &["LRANGE", key, "0", "-1"]).await
    }
}

fn reply(value: &[String]) -> Frame {
    if value.len() == 1 {
        bulk(&value[0])
    } else {
        Frame::Array(value.iter().map(|item| bulk(item)).collect())
    }
}

/// Run steps 1-4 of the change from `old` to `next` by hand, with the copy
/// step under test, twice; then check every moved key on its new owner.
async fn change(old: &RingInfo, next: &RingInfo, data: &BTreeMap<String, Vec<String>>) {
    let split = Split::between(old, next).unwrap();
    let mut frozen = 0;
    for source in split.sources() {
        let Frame::Integer(n) = push(PREPARE, source, next).await else {
            panic!("PREPARE refused");
        };
        frozen += u64::try_from(n).unwrap();
    }
    let (old_ring, next_ring) = (old.ring(), next.ring());
    let moving = data
        .keys()
        .filter(|key| old_ring.owner(key.as_bytes()) != next_ring.owner(key.as_bytes()))
        .count();
    assert_eq!(frozen, moving as u64);
    assert!(moving > 0);

    let mut links = Links::default();
    for round in 0..2 {
        // Again: everything is overwritten with the same values (I2).
        let copied = Cell::new(0);
        let stuck = Cell::new(0);
        for source in split.sources() {
            within(copy_source(
                &mut links,
                source,
                next,
                &|n| copied.set(copied.get() + n),
                &|_| stuck.set(stuck.get() + 1),
            ))
            .await;
        }
        assert_eq!((copied.get(), stuck.get()), (frozen, 0), "round {round}");
    }

    for target in split.targets() {
        assert_eq!(
            push(SETRING, target, next).await,
            Frame::Integer(next.epoch())
        );
    }
    let mut clients = Clients::default();
    for (key, value) in data {
        let (from, to) = (
            old_ring.owner(key.as_bytes()).unwrap(),
            next_ring.owner(key.as_bytes()).unwrap(),
        );
        if from != to {
            let c = clients.to(to).await;
            assert_eq!(read(c, key, value).await, reply(value), "{key} on {to}");
        }
    }
}

#[tokio::test]
async fn add_node_copies_every_moving_key_to_the_new_node() {
    let (a, b, c) = (node().await, node().await, node().await);
    let old = ring(1, &[&a, &b]);
    for member in [&a, &b] {
        assert_eq!(push(SETRING, member, &old).await, Frame::Integer(1));
    }
    let data = fill(&old, 600).await;
    change(&old, &ring(2, &[&a, &b, &c]), &data).await;
}

#[tokio::test]
async fn remove_node_copies_its_keys_to_every_other_owner() {
    let (a, b, c) = (node().await, node().await, node().await);
    let old = ring(3, &[&a, &b, &c]);
    for member in [&a, &b, &c] {
        assert_eq!(push(SETRING, member, &old).await, Frame::Integer(3));
    }
    let data = fill(&old, 600).await;
    change(&old, &ring(4, &[&a, &b]), &data).await;
}
