//! Whole membership changes, run by the real coordinator on real nodes in this
//! process (M3 step 18): MIGRATION.md sections 5 and 10, D12. Routers do not
//! follow a moved key until M3 step 23, so these tests read and write each
//! key straight on its owner under the ring they expect.
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::Duration;

use mrc_common::client::Client;
use mrc_common::info::NodeInfo;
use mrc_common::resp::Frame;
use mrc_common::ring_info::RingInfo;
use mrc_common::status::{ClusterStatus, Op, Outcome, Phase};
use mrc_testkit::cluster::{Cluster, Node, start_node};
use mrc_testkit::proxy::Direction::{Replies, Requests};
use mrc_testkit::{ask, bulk, ok, within};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

const KEYS: usize = 500;

/// Every node a test knows: its ID (the proxy) and where to reach it past the
/// proxy.
#[derive(Default)]
struct Nodes(BTreeMap<String, SocketAddr>);

impl Nodes {
    fn of(cluster: &Cluster) -> Self {
        let mut nodes = Self::default();
        for node in &cluster.nodes {
            nodes.add(node);
        }
        nodes
    }

    fn add(&mut self, node: &Node) {
        self.0.insert(node.id(), node.addr);
    }

    /// A new client past the proxy of the node with this ID.
    async fn client(&self, id: &str) -> Client {
        within(Client::connect(self.0[id])).await.unwrap()
    }
}

fn ring(epoch: i64, members: &[String]) -> RingInfo {
    RingInfo::new(
        epoch,
        100,
        members.iter().map(|m| m.as_str().into()).collect(),
    )
    .unwrap()
}

fn members(cluster: &Cluster) -> Vec<String> {
    cluster.nodes.iter().map(Node::id).collect()
}

fn owner(ring: &RingInfo, key: &str) -> String {
    ring.ring().owner(key.as_bytes()).unwrap().to_string()
}

/// Write `KEYS` keys on their owners under `ring`: strings, and every third a
/// two-item list. Returns each key's expected reply to a read.
async fn fill(nodes: &Nodes, ring: &RingInfo) -> BTreeMap<String, Frame> {
    let mut clients: BTreeMap<String, Client> = BTreeMap::new();
    let mut data = BTreeMap::new();
    for i in 0..KEYS {
        let key = format!("k{i}");
        let id = owner(ring, &key);
        if !clients.contains_key(&id) {
            clients.insert(id.clone(), nodes.client(&id).await);
        }
        let c = clients.get_mut(&id).unwrap();
        if i.is_multiple_of(3) {
            let (a, b) = (format!("a{i}"), format!("b{i}"));
            assert_eq!(ask(c, &["RPUSH", &key, &a, &b]).await, Frame::Integer(2));
            data.insert(key, Frame::Array(vec![bulk(&a), bulk(&b)]));
        } else {
            let value = format!("v{i}");
            assert_eq!(ask(c, &["SET", &key, &value]).await, ok());
            data.insert(key, bulk(&value));
        }
    }
    data
}

/// Every key is served by its owner under `ring`, with its value.
async fn check(nodes: &Nodes, ring: &RingInfo, data: &BTreeMap<String, Frame>) {
    let mut clients: BTreeMap<String, Client> = BTreeMap::new();
    for (key, expected) in data {
        let id = owner(ring, key);
        if !clients.contains_key(&id) {
            clients.insert(id.clone(), nodes.client(&id).await);
        }
        let c = clients.get_mut(&id).unwrap();
        let read = match expected {
            Frame::Array(_) => ask(c, &["LRANGE", key, "0", "-1"]).await,
            _ => ask(c, &["GET", key]).await,
        };
        assert_eq!(&read, expected, "{key} on {id}");
    }
}

async fn admin(cluster: &Cluster) -> Client {
    within(Client::connect(cluster.coordinator)).await.unwrap()
}

async fn get_status(cluster: &Cluster) -> ClusterStatus {
    let mut c = admin(cluster).await;
    ClusterStatus::from_frame(&ask(&mut c, &["MRC.STATUS"]).await).unwrap()
}

/// Poll `MRC.STATUS` until `done` holds.
async fn wait_for(cluster: &Cluster, done: impl Fn(&ClusterStatus) -> bool) -> ClusterStatus {
    within(async {
        loop {
            let status = get_status(cluster).await;
            if done(&status) {
                return status;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
}

fn in_phase(phase: Phase) -> impl Fn(&ClusterStatus) -> bool {
    move |status| status.change.as_ref().is_some_and(|c| c.phase == phase)
}

/// Run a change the way cluster-ctl does, and return its reply.
async fn request(cluster: &Cluster, op: Op, addr: &str) -> Frame {
    let command = match op {
        Op::AddNode => "MRC.ADDNODE",
        Op::RemoveNode => "MRC.REMOVENODE",
    };
    let mut c = admin(cluster).await;
    ask(&mut c, &[command, addr]).await
}

/// Start a change in the background.
fn spawn_change(cluster: &Cluster, op: Op, addr: &str) -> JoinHandle<Frame> {
    let (coordinator, addr) = (cluster.coordinator, addr.to_owned());
    tokio::spawn(async move {
        let command = match op {
            Op::AddNode => "MRC.ADDNODE",
            Op::RemoveNode => "MRC.REMOVENODE",
        };
        let mut c = Client::connect(coordinator).await.unwrap();
        timeout(
            Duration::from_secs(30),
            c.command(vec![command.to_owned(), addr]),
        )
        .await
        .expect("the change never finished")
        .unwrap()
    })
}

async fn node_keys(nodes: &Nodes, id: &str) -> i64 {
    let mut c = nodes.client(id).await;
    NodeInfo::from_frame(&ask(&mut c, &["MRC.INFO"]).await)
        .unwrap()
        .keys
}

/// The keys every node of `ids` holds, together, asked with no time limit
/// (`status` gives a node only 1s, D6c, which a busy test machine can miss).
async fn total_keys(nodes: &Nodes, ids: &[String]) -> i64 {
    let mut total = 0;
    for id in ids {
        total += node_keys(nodes, id).await;
    }
    total
}

/// A key that `ring` gives to `to` and `old` gave to someone else.
fn moving_to(old: &RingInfo, ring: &RingInfo, to: &str, prefix: &str) -> String {
    (0..)
        .map(|i| format!("{prefix}{i}"))
        .find(|key| owner(ring, key) == to && owner(old, key) != to)
        .unwrap()
}

#[tokio::test]
async fn add_then_remove_keeps_every_key_t8() {
    let cluster = Cluster::start(3, 0).await;
    let mut nodes = Nodes::of(&cluster);
    let first = ring(1, &members(&cluster));
    let data = fill(&nodes, &first).await;

    let new = start_node().await;
    nodes.add(&new);
    assert_eq!(request(&cluster, Op::AddNode, &new.id()).await, ok());
    let mut grown = members(&cluster);
    grown.push(new.id());
    let second = ring(2, &grown);
    let status = get_status(&cluster).await;
    assert_eq!((status.epoch, status.change.clone()), (2, None));
    let last = status.last.unwrap();
    assert_eq!(
        (last.op, &*last.addr, last.outcome),
        (Op::AddNode, new.id().as_str(), Outcome::Finished)
    );
    // Every SETRING ack means its drop is done (R2): no key is counted twice.
    assert_eq!(status.nodes.len(), 4);
    assert_eq!(total_keys(&nodes, &grown).await, KEYS as i64);
    assert!(node_keys(&nodes, &new.id()).await > 0);
    check(&nodes, &second, &data).await;

    // At once, back out (R2, R10, I2).
    assert_eq!(request(&cluster, Op::RemoveNode, &new.id()).await, ok());
    let third = ring(3, &members(&cluster));
    let status = get_status(&cluster).await;
    assert_eq!((status.epoch, status.nodes.len()), (3, 3));
    assert_eq!(total_keys(&nodes, &members(&cluster)).await, KEYS as i64);
    assert_eq!(node_keys(&nodes, &new.id()).await, 0);
    check(&nodes, &third, &data).await;
    // The removed node owns nothing now, and says so.
    let mut c = nodes.client(&new.id()).await;
    assert_eq!(
        ask(&mut c, &["GET", "k1"]).await,
        Frame::Error("MRCMOVED 3".into())
    );
}

#[tokio::test]
async fn status_shows_the_change_and_a_second_one_is_rejected_d12b_m3_g10() {
    let cluster = Cluster::start(2, 0).await;
    let nodes = Nodes::of(&cluster);
    fill(&nodes, &ring(1, &members(&cluster))).await;
    let new = start_node().await;
    new.proxy.hold_command(Requests, "mrc.import");
    let running = spawn_change(&cluster, Op::AddNode, &new.id());

    let status = wait_for(&cluster, in_phase(Phase::Copying)).await;
    let change = status.change.unwrap();
    assert_eq!((change.op, &*change.addr), (Op::AddNode, new.id().as_str()));
    let targets: Vec<String> = change.targets.iter().map(|t| t.to_string()).collect();
    assert_eq!(targets, vec![new.id()]);
    let mut sources: Vec<String> = change.sources.iter().map(|s| s.to_string()).collect();
    sources.sort();
    let mut expected = members(&cluster);
    expected.sort();
    assert_eq!(sources, expected);
    assert!(change.frozen > 0 && change.copied < change.frozen);
    // Not published yet, but listed (M3-G10).
    assert_eq!(status.epoch, 1);
    assert!(status.nodes.iter().any(|n| *n.addr == *new.id()));

    let busy = Frame::Error(format!("ERR change in progress: add-node {}", new.id()).into());
    let other = start_node().await;
    assert_eq!(request(&cluster, Op::AddNode, &other.id()).await, busy);
    assert_eq!(
        request(&cluster, Op::RemoveNode, &members(&cluster)[0]).await,
        busy
    );

    new.proxy.release(Requests);
    assert_eq!(within(running).await.unwrap(), ok());
    let status = get_status(&cluster).await;
    assert_eq!((status.epoch, status.change), (2, None));
}

#[tokio::test]
async fn the_phases_come_in_order_d12a_t10() {
    let cluster = Cluster::start(3, 0).await;
    let nodes = Nodes::of(&cluster);
    fill(&nodes, &ring(1, &members(&cluster))).await;
    // Slow every node down, so that the phases can be watched.
    for node in &cluster.nodes {
        node.proxy.delay(Replies, Duration::from_millis(30));
    }
    let new = start_node().await;
    new.proxy.delay(Replies, Duration::from_millis(30));
    let running = spawn_change(&cluster, Op::AddNode, &new.id());
    let mut seen: Vec<Phase> = Vec::new();
    while !running.is_finished() {
        if let Some(change) = get_status(&cluster).await.change
            && seen.last() != Some(&change.phase)
        {
            seen.push(change.phase);
        }
        sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(within(running).await.unwrap(), ok());
    let order = [
        Phase::Validating,
        Phase::Preparing,
        Phase::Copying,
        Phase::InstallingTargets,
        Phase::Publishing,
        Phase::ReleasingSources,
        Phase::InstallingOthers,
    ];
    let indexes: Vec<usize> = seen
        .iter()
        .map(|phase| order.iter().position(|p| p == phase).unwrap())
        .collect();
    // Never backwards. (Which phases a poll catches depends on timing; the
    // D12b test holds the change in Copying for certain.)
    assert!(indexes.windows(2).all(|w| w[0] < w[1]), "{seen:?}");
    assert!(seen.len() >= 2, "{seen:?}");
}

#[tokio::test]
async fn a_refused_change_touches_nothing_and_is_recorded_d12d() {
    let cluster = Cluster::start(2, 0).await;
    let member = members(&cluster)[0].clone();
    assert_eq!(
        request(&cluster, Op::AddNode, &member).await,
        Frame::Error(format!("ERR already a member: {member}").into())
    );
    let status = get_status(&cluster).await;
    assert_eq!((status.epoch, status.change), (1, None));
    let last = status.last.unwrap();
    assert_eq!(
        last.outcome,
        Outcome::Refused(format!("already a member: {member}"))
    );
    // Not host:port: refused, and not a change, so not recorded.
    assert_eq!(
        request(&cluster, Op::RemoveNode, "nope").await,
        Frame::Error("ERR not a valid host:port: nope".into())
    );
    let again = get_status(&cluster).await.last.unwrap();
    assert_eq!(again.outcome, last.outcome);
    for node in &cluster.nodes {
        let mut c = within(Client::connect(node.addr)).await.unwrap();
        let info = NodeInfo::from_frame(&ask(&mut c, &["MRC.INFO"]).await).unwrap();
        assert_eq!(info.epoch, 1);
    }
}

#[tokio::test]
async fn a_cluster_ctl_that_goes_away_does_not_stop_the_change_d12c() {
    let cluster = Cluster::start(2, 0).await;
    let nodes = Nodes::of(&cluster);
    fill(&nodes, &ring(1, &members(&cluster))).await;
    let new = start_node().await;
    new.proxy.hold_command(Requests, "mrc.import");
    let mut ctl = TcpStream::connect(cluster.coordinator).await.unwrap();
    let id = new.id();
    let request = format!("*2\r\n$11\r\nMRC.ADDNODE\r\n${}\r\n{id}\r\n", id.len());
    ctl.write_all(request.as_bytes()).await.unwrap();
    wait_for(&cluster, in_phase(Phase::Copying)).await;
    drop(ctl);
    new.proxy.release(Requests);
    let status = wait_for(&cluster, |status| status.change.is_none()).await;
    assert_eq!(status.epoch, 2);
    assert_eq!(status.last.unwrap().outcome, Outcome::Finished);
}

#[tokio::test]
async fn a_key_created_during_the_freeze_is_parked_then_written_on_its_target_r1() {
    let cluster = Cluster::start(2, 0).await;
    let mut nodes = Nodes::of(&cluster);
    let new = start_node().await;
    nodes.add(&new);
    let old = ring(1, &members(&cluster));
    let mut grown = members(&cluster);
    grown.push(new.id());
    let next = ring(2, &grown);
    fill(&nodes, &old).await;
    new.proxy.hold_command(Requests, "mrc.import");
    let running = spawn_change(&cluster, Op::AddNode, &new.id());
    wait_for(&cluster, in_phase(Phase::Copying)).await;

    // A key that does not exist yet, in a moving range (R1): parked.
    let key = moving_to(&old, &next, &new.id(), "fresh");
    let mut source = TcpStream::connect(nodes.0[&owner(&old, &key)])
        .await
        .unwrap();
    let set = format!("*3\r\n$3\r\nSET\r\n${}\r\n{key}\r\n$1\r\nx\r\n", key.len());
    source.write_all(set.as_bytes()).await.unwrap();
    let early = timeout(Duration::from_millis(200), source.read(&mut [0; 64])).await;
    assert!(early.is_err(), "a write on a frozen key was answered");

    new.proxy.release(Requests);
    let mut reply = vec![0; b"-MRCMOVED 2\r\n".len()];
    within(source.read_exact(&mut reply)).await.unwrap();
    assert_eq!(&reply, b"-MRCMOVED 2\r\n");
    assert_eq!(within(running).await.unwrap(), ok());
    // The retry belongs on the target, which has nothing of the parked one.
    let mut target = nodes.client(&new.id()).await;
    assert_eq!(ask(&mut target, &["GET", &key]).await, Frame::NullBulk);
    assert_eq!(ask(&mut target, &["SET", &key, "x"]).await, ok());
    assert_eq!(ask(&mut target, &["GET", &key]).await, bulk("x"));
}

#[tokio::test]
async fn a_late_import_after_the_flip_is_refused_and_changes_nothing_r3_t9() {
    let cluster = Cluster::start(2, 0).await;
    let mut nodes = Nodes::of(&cluster);
    let old = ring(1, &members(&cluster));
    let data = fill(&nodes, &old).await;
    let new = start_node().await;
    nodes.add(&new);
    let mut grown = members(&cluster);
    grown.push(new.id());
    let next = ring(2, &grown);

    // Hold the first IMPORT, then cut its connection: the coordinator sends
    // it again on a new one (D12e, T13), and the held copy waits.
    new.proxy.hold_command(Requests, "mrc.import");
    let running = spawn_change(&cluster, Op::AddNode, &new.id());
    new.proxy.wait_held(Requests).await;
    new.proxy.hold_no_more(Requests);
    new.proxy.cut();
    assert_eq!(within(running).await.unwrap(), ok());
    check(&nodes, &next, &data).await;

    // A client writes a moved key on its new owner...
    let key = data
        .keys()
        .find(|key| owner(&next, key) == new.id() && matches!(data[*key], Frame::Bulk(_)))
        .unwrap()
        .clone();
    let mut target = nodes.client(&new.id()).await;
    assert_eq!(ask(&mut target, &["SET", &key, "newer"]).await, ok());
    // ...then the old copy of the IMPORT arrives. It must change nothing.
    new.proxy.release(Requests);
    sleep(Duration::from_millis(300)).await;
    assert_eq!(ask(&mut target, &["GET", &key]).await, bulk("newer"));
    assert_eq!(total_keys(&nodes, &grown).await, KEYS as i64);
}

#[tokio::test]
async fn an_error_reply_shows_the_step_as_stuck_r4() {
    let cluster = Cluster::start(2, 0).await;
    let nodes = Nodes::of(&cluster);
    fill(&nodes, &ring(1, &members(&cluster))).await;
    // A node that passes validation (its own ID, no keys) but is frozen for
    // another change: it refuses every IMPORT (M3-G14).
    let odd = start_node().await;
    let id = odd.id();
    let mut c = within(Client::connect(odd.addr)).await.unwrap();
    assert_eq!(
        ask(&mut c, &["MRC.SETRING", &id, "1", "100", &id]).await,
        Frame::Integer(1)
    );
    let mut others = [id.clone(), "127.0.0.1:1".to_owned()];
    others.sort();
    let mut prepare = vec!["MRC.PREPARE", id.as_str(), "7", "100"];
    prepare.extend(others.iter().map(String::as_str));
    assert_eq!(ask(&mut c, &prepare).await, Frame::Integer(0));

    let _running = spawn_change(&cluster, Op::AddNode, &id);
    let status = wait_for(&cluster, |status| {
        status.change.as_ref().is_some_and(|c| c.stuck.is_some())
    })
    .await;
    let change = status.change.unwrap();
    assert_eq!(change.phase, Phase::Copying);
    let stuck = change.stuck.unwrap();
    assert!(
        stuck.contains(&id) && stuck.contains("frozen for epoch 7"),
        "{stuck}"
    );
}
