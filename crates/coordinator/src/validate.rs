//! Step 0 of a membership change (D12d, R4, R9, R12, M3-G7; MIGRATION.md
//! section 10): check that the change can run, touching nothing. A change is
//! refused only on a DEFINITE answer (connection refused or reset, wrong
//! epoch or ID, keys held, membership); a slow node is waited for, with no
//! timeout (R12).
//!
//! "No change is running" is the runner's check (D12b), not this one's.

use std::fmt;
use std::time::Duration;

use futures_util::future::join_all;
use mrc_common::advertise;
use mrc_common::client::Client;
use mrc_common::info::NodeInfo;
use mrc_common::migration::Split;
use mrc_common::resp::Frame;
use mrc_common::ring::NodeId;
use mrc_common::ring_info::RingInfo;
use mrc_common::server::OVER_CAP;
use mrc_common::status::Op;
use tokio::time::sleep;
use tracing::{debug, info};

/// First pause after a node turned the connection away at its cap.
const FIRST_BACKOFF: Duration = Duration::from_millis(50);
/// Longest pause between such attempts.
const MAX_BACKOFF: Duration = Duration::from_secs(1);

/// Why a change was refused: the error cluster-ctl prints (without `ERR `).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused(pub String);

impl Refused {
    /// The reply to `MRC.ADDNODE` / `MRC.REMOVENODE`.
    pub fn to_frame(&self) -> Frame {
        Frame::Error(format!("ERR {}", self.0).into())
    }
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A change that passed validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub op: Op,
    /// The node added or removed, as given (D4: the add-node string is its ID).
    pub addr: NodeId,
    /// The ring E+1 the change goes to.
    pub next: RingInfo,
    /// Who gives, who receives, who is unaffected.
    pub split: Split,
}

/// Validate `op` on `addr` against the published ring `ring` (epoch E).
pub async fn validate(op: Op, addr: &str, ring: &RingInfo) -> Result<Plan, Refused> {
    let addr: NodeId = advertise::parse(addr)
        .map_err(|_| Refused(format!("not a valid host:port: {addr}")))?
        .as_str()
        .into();
    let is_member = ring.members().contains(&addr);
    let mut members: Vec<NodeId> = ring.members().to_vec();
    match op {
        Op::AddNode if is_member => return Err(Refused(format!("already a member: {addr}"))),
        Op::AddNode => members.push(addr.clone()),
        Op::RemoveNode if !is_member => return Err(Refused(format!("not a member: {addr}"))),
        Op::RemoveNode if ring.members().len() == 1 => {
            return Err(Refused("cannot remove the last member".into()));
        }
        Op::RemoveNode => members.retain(|member| *member != addr),
    }

    // Ask everyone at once; judge in a fixed order: the new node, then the
    // members in ring order.
    let mut asked: Vec<NodeId> = Vec::new();
    if op == Op::AddNode {
        asked.push(addr.clone());
    }
    asked.extend(ring.members().iter().cloned());
    let answers = join_all(asked.iter().map(probe)).await;
    let mut answers = asked.iter().zip(answers);
    if op == Op::AddNode
        && let Some((node, answer)) = answers.next()
    {
        check_new(node, answer?)?;
    }
    for (member, answer) in answers {
        check_member(member, &answer?, ring.epoch())?;
    }

    let next = RingInfo::new(ring.epoch() + 1, ring.vnodes(), members)
        .map_err(|err| Refused(format!("internal error: the next ring is invalid: {err}")))?;
    let split =
        Split::between(ring, &next).map_err(|err| Refused(format!("internal error: {err}")))?;
    info!(%op, node = %addr, epoch = next.epoch(), "change validated");
    Ok(Plan {
        op,
        addr,
        next,
        split,
    })
}

/// The new node (add-node): running and empty (D12d), and either fresh or
/// already known by this very address, being added back (R4).
fn check_new(addr: &NodeId, info: NodeInfo) -> Result<(), Refused> {
    if info.keys > 0 {
        return Err(Refused(format!("node {addr} holds {} keys", info.keys)));
    }
    let fresh = info.epoch == 0 && info.id.is_none();
    let same = info.id.as_ref() == Some(addr);
    if !fresh && !same {
        let id = info.id.as_deref().unwrap_or("");
        return Err(Refused(format!(
            "node {addr} is at epoch {} with id {id}",
            info.epoch
        )));
    }
    Ok(())
}

/// A member: at the coordinator's epoch, and known by its own address (R9).
fn check_member(member: &NodeId, info: &NodeInfo, epoch: i64) -> Result<(), Refused> {
    if info.epoch != epoch {
        return Err(Refused(format!(
            "member {member} is at epoch {}, expected {epoch}",
            info.epoch
        )));
    }
    if info.id.as_ref() != Some(member) {
        let id = info.id.as_deref().unwrap_or("");
        return Err(Refused(format!("member {member} reports id {id}")));
    }
    Ok(())
}

/// Ask `addr` for PING and MRC.INFO on one connection, with no timeout. A
/// refused or broken connection is a definite answer (M3-G7); a node at its
/// connection cap read nothing, so it is asked again (M3-G11).
async fn probe(addr: &NodeId) -> Result<NodeInfo, Refused> {
    let mut backoff = FIRST_BACKOFF;
    loop {
        match probe_once(addr).await? {
            Some(info) => return Ok(info),
            None => {
                debug!(node = %addr, "node at its connection cap; asking again");
                sleep(backoff).await;
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        }
    }
}

/// One attempt; `None` if the node turned the connection away at its cap.
async fn probe_once(addr: &NodeId) -> Result<Option<NodeInfo>, Refused> {
    let unreachable = |err: std::io::Error| Refused(format!("node {addr} unreachable: {err}"));
    let over_cap = Frame::Error(OVER_CAP.into());
    let mut client = Client::connect(&**addr).await.map_err(unreachable)?;
    let pong = client.command(["PING"]).await.map_err(unreachable)?;
    if pong == over_cap {
        return Ok(None);
    }
    if pong != Frame::Simple("PONG".into()) {
        return Err(Refused(format!("node {addr} answered PING with {pong:?}")));
    }
    let reply = client.command(["MRC.INFO"]).await.map_err(unreachable)?;
    NodeInfo::from_frame(&reply)
        .map(Some)
        .map_err(|err| Refused(format!("node {addr} sent a bad MRC.INFO reply: {err}")))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use mrc_common::connection::{self, Request};
    use mrc_common::info::Info;
    use mrc_common::session::{Internal, Role};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(10);
    /// Refuses connections at once (nothing listens on port 1).
    const DEAD: &str = "127.0.0.1:1";

    /// What a fake node reports in `MRC.INFO`.
    #[derive(Debug, Clone)]
    struct Reports {
        id: Option<String>,
        epoch: i64,
        keys: usize,
        /// How long it takes to answer `MRC.INFO`.
        delay: Duration,
    }

    /// Start a fake node; `reports` gets its own address and returns what it
    /// says. It follows the real session rules (PING is answered by them).
    async fn fake(reports: impl Fn(&str) -> Reports + Send + Sync + 'static) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let said = reports(&addr);
        let (me, said) = (Arc::<str>::from(addr.as_str()), Arc::new(said));
        tokio::spawn(async move {
            let mut id = 0;
            while let Ok((stream, _)) = listener.accept().await {
                id += 1;
                let (me, said) = (Arc::clone(&me), Arc::clone(&said));
                tokio::spawn(connection::serve(id, stream, Role::Node, move |request| {
                    let (me, said) = (Arc::clone(&me), Arc::clone(&said));
                    async move {
                        let Request::Internal(Internal::Info) = request else {
                            return Frame::Error("ERR fake node: only MRC.INFO".into());
                        };
                        sleep(said.delay).await;
                        Info {
                            role: Role::Node,
                            addr: &me,
                            id: Some(said.id.as_deref().unwrap_or("")),
                            epoch: said.epoch,
                            keys: Some(said.keys),
                        }
                        .to_frame()
                    }
                }));
            }
        });
        addr
    }

    /// A member at `epoch`, known by its own address.
    async fn member(epoch: i64) -> String {
        fake(move |me| Reports {
            id: Some(me.to_owned()),
            epoch,
            keys: 3,
            delay: Duration::ZERO,
        })
        .await
    }

    /// A fresh, empty node.
    async fn fresh() -> String {
        fake(|_| Reports {
            id: None,
            epoch: 0,
            keys: 0,
            delay: Duration::ZERO,
        })
        .await
    }

    fn ring(epoch: i64, members: &[&String]) -> RingInfo {
        let members = members.iter().map(|m| m.as_str().into()).collect();
        RingInfo::new(epoch, 100, members).unwrap()
    }

    async fn check(op: Op, addr: &str, ring: &RingInfo) -> Result<Plan, Refused> {
        timeout(LIMIT, validate(op, addr, ring)).await.unwrap()
    }

    fn refused(text: impl Into<String>) -> Result<Plan, Refused> {
        Err(Refused(text.into()))
    }

    #[tokio::test]
    async fn a_good_add_gives_the_next_ring_and_its_split() {
        let (a, b, new) = (member(4).await, member(4).await, fresh().await);
        let ring = ring(4, &[&a, &b]);
        let plan = check(Op::AddNode, &new, &ring).await.unwrap();
        assert_eq!(plan.next.epoch(), 5);
        assert_eq!(plan.next.vnodes(), 100);
        let mut members = vec![a.clone(), b.clone(), new.clone()];
        members.sort();
        let got: Vec<&str> = plan.next.members().iter().map(|m| &**m).collect();
        assert_eq!(got, members);
        assert_eq!(plan.split, Split::between(&ring, &plan.next).unwrap());
        assert!(plan.split.targets().contains(new.as_str()));
        assert_eq!(&*plan.addr, new);
    }

    #[tokio::test]
    async fn a_good_remove_gives_the_next_ring_without_the_node() {
        let (a, b) = (member(2).await, member(2).await);
        let plan = check(Op::RemoveNode, &b, &ring(2, &[&a, &b]))
            .await
            .unwrap();
        let got: Vec<&str> = plan.next.members().iter().map(|m| &**m).collect();
        assert_eq!((plan.next.epoch(), got), (3, vec![a.as_str()]));
        assert!(plan.split.sources().contains(b.as_str()));
    }

    #[tokio::test]
    async fn the_address_must_be_host_port() {
        let a = member(1).await;
        let ring = ring(1, &[&a]);
        for bad in ["", "nohost", "h:0", "h:99999", "h :1", "h:1\r\n"] {
            for op in [Op::AddNode, Op::RemoveNode] {
                assert_eq!(
                    check(op, bad, &ring).await,
                    refused(format!("not a valid host:port: {bad}"))
                );
            }
        }
    }

    #[tokio::test]
    async fn membership_rows() {
        let (a, b) = (member(1).await, member(1).await);
        let two = ring(1, &[&a, &b]);
        assert_eq!(
            check(Op::AddNode, &a, &two).await,
            refused(format!("already a member: {a}"))
        );
        let other = fresh().await;
        assert_eq!(
            check(Op::RemoveNode, &other, &two).await,
            refused(format!("not a member: {other}"))
        );
        assert_eq!(
            check(Op::RemoveNode, &a, &ring(1, &[&a])).await,
            refused("cannot remove the last member")
        );
    }

    #[tokio::test]
    async fn the_new_node_must_answer_and_be_empty() {
        let a = member(1).await;
        let ring = ring(1, &[&a]);
        let Err(Refused(why)) = check(Op::AddNode, DEAD, &ring).await else {
            panic!("a dead node was accepted");
        };
        assert!(
            why.starts_with(&format!("node {DEAD} unreachable: ")),
            "{why}"
        );
        let full = fake(|_| Reports {
            id: None,
            epoch: 0,
            keys: 2,
            delay: Duration::ZERO,
        })
        .await;
        assert_eq!(
            check(Op::AddNode, &full, &ring).await,
            refused(format!("node {full} holds 2 keys"))
        );
    }

    #[tokio::test]
    async fn the_new_node_must_be_fresh_or_known_by_this_address_r4() {
        let a = member(3).await;
        let ring = ring(3, &[&a]);
        // A removed node added back: an old epoch, its own address as ID.
        let back = fake(|me| Reports {
            id: Some(me.to_owned()),
            epoch: 2,
            keys: 0,
            delay: Duration::ZERO,
        })
        .await;
        assert!(check(Op::AddNode, &back, &ring).await.is_ok());
        // Known by another name (localhost for 127.0.0.1, say).
        let renamed = fake(|me| Reports {
            id: Some(me.replace("127.0.0.1", "localhost")),
            epoch: 3,
            keys: 0,
            delay: Duration::ZERO,
        })
        .await;
        let id = renamed.replace("127.0.0.1", "localhost");
        assert_eq!(
            check(Op::AddNode, &renamed, &ring).await,
            refused(format!("node {renamed} is at epoch 3 with id {id}"))
        );
    }

    #[tokio::test]
    async fn every_member_must_answer_at_the_epoch_and_with_its_own_id_r9() {
        let (a, new) = (member(5).await, fresh().await);
        // A member restarted by hand: back at epoch 0, with no ID.
        let restarted = fresh().await;
        for op in [Op::AddNode, Op::RemoveNode] {
            let target = if op == Op::AddNode { &new } else { &a };
            assert_eq!(
                check(op, target, &ring(5, &[&a, &restarted])).await,
                refused(format!("member {restarted} is at epoch 0, expected 5"))
            );
        }
        let stale = member(4).await;
        assert_eq!(
            check(Op::AddNode, &new, &ring(5, &[&a, &stale])).await,
            refused(format!("member {stale} is at epoch 4, expected 5"))
        );
        let other_id = fake(|_| Reports {
            id: Some("10.0.0.9:7001".into()),
            epoch: 5,
            keys: 0,
            delay: Duration::ZERO,
        })
        .await;
        assert_eq!(
            check(Op::RemoveNode, &a, &ring(5, &[&a, &other_id])).await,
            refused(format!("member {other_id} reports id 10.0.0.9:7001"))
        );
        let dead = DEAD.to_owned();
        let Err(Refused(why)) = check(Op::RemoveNode, &a, &ring(5, &[&a, &dead])).await else {
            panic!("a dead member was accepted");
        };
        assert!(
            why.starts_with(&format!("node {DEAD} unreachable: ")),
            "{why}"
        );
    }

    #[tokio::test]
    async fn a_reset_connection_refuses_the_change_m3_g7() {
        let a = member(1).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rude = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            // Accept, read nothing, close.
            while let Ok((stream, _)) = listener.accept().await {
                drop(stream);
            }
        });
        let Err(Refused(why)) = check(Op::AddNode, &rude, &ring(1, &[&a])).await else {
            panic!("a closing node was accepted");
        };
        assert!(
            why.starts_with(&format!("node {rude} unreachable: ")),
            "{why}"
        );
    }

    #[tokio::test]
    async fn a_slow_node_is_waited_for_not_refused_r12() {
        let a = member(1).await;
        let slow = fake(|_| Reports {
            id: None,
            epoch: 0,
            keys: 0,
            delay: Duration::from_millis(1500),
        })
        .await;
        assert!(check(Op::AddNode, &slow, &ring(1, &[&a])).await.is_ok());
    }

    #[tokio::test]
    async fn a_node_at_its_cap_is_asked_again_m3_g11() {
        let a = member(1).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let busy = listener.local_addr().unwrap().to_string();
        let new = fresh().await;
        // Turn the first two connections away, then pass to a real fake.
        let behind = new.clone();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt, copy_bidirectional};
            let mut turned = 0;
            while let Ok((mut stream, _)) = listener.accept().await {
                if turned < 2 {
                    turned += 1;
                    let _ = stream
                        .write_all(format!("-{OVER_CAP}\r\n").as_bytes())
                        .await;
                    let _ = stream.read(&mut [0; 64]).await;
                    continue;
                }
                let behind = behind.clone();
                tokio::spawn(async move {
                    let mut node = tokio::net::TcpStream::connect(behind).await.unwrap();
                    let _ = copy_bidirectional(&mut stream, &mut node).await;
                });
            }
        });
        // The node is known by the forwarding address; the fake reports no ID.
        assert!(check(Op::AddNode, &busy, &ring(1, &[&a])).await.is_ok());
    }

    #[tokio::test]
    async fn a_bad_info_reply_refuses_the_change() {
        let a = member(1).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let odd = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(connection::serve(0, stream, Role::Node, |_| async {
                    Frame::Simple("OK".into())
                }));
            }
        });
        assert_eq!(
            check(Op::AddNode, &odd, &ring(1, &[&a])).await,
            refused(format!(
                "node {odd} sent a bad MRC.INFO reply: not a node's MRC.INFO reply"
            ))
        );
    }
}
