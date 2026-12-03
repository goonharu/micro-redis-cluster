//! The node's one actor (D1): a task that exclusively owns the node's [`NodeState`]
//! and handles its mailbox one request at a time, so every command on a node
//! runs strictly one after another with no locks. Connection tasks talk to it
//! through an mpsc channel and get the answer on a oneshot channel.
//!
//! D9/D10 rely on this: "check ownership, then apply" inside one request is
//! atomic on the node. The rules themselves live in [`NodeState`].

use mrc_common::command::Command;
use mrc_common::resp::Frame;
use mrc_common::ring::NodeId;
use mrc_common::ring_push::RingPush;
use mrc_common::transfer::{ExportRequest, ImportRequest};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{mpsc, oneshot};
use tracing::{Instrument, debug};

use crate::state::{NodeState, Snapshot};

/// Mailbox capacity (Mini 2 D1a). Each connection has at most one command in
/// flight, so this is a safety net rather than a working limit.
const MAILBOX_CAPACITY: usize = 1024;

/// What the node's actor can be asked to do. An enum from day one (DECISIONS
/// actor note), so M3 can add internal requests (ownership checks, epoch
/// updates, migration) as new variants without rewriting the actor.
#[derive(Debug)]
pub enum Request {
    /// A client's data command; the reply goes back on `reply`.
    Client {
        command: Command,
        reply: oneshot::Sender<Frame>,
    },
    /// `MRC.SETRING` (D8): install a ring between two commands.
    SetRing {
        push: RingPush,
        reply: oneshot::Sender<Frame>,
    },
    /// `MRC.PREPARE` (step 1): freeze the keys that will move away.
    Prepare {
        push: RingPush,
        reply: oneshot::Sender<Frame>,
    },
    /// `MRC.EXPORT` (step 2): the next chunk of the snapshot.
    Export {
        request: ExportRequest,
        reply: oneshot::Sender<Frame>,
    },
    /// `MRC.IMPORT` (step 3): store a chunk of keys.
    Import {
        request: ImportRequest,
        reply: oneshot::Sender<Frame>,
    },
    /// The node's ID, epoch and key count, for `MRC.INFO` (D6d).
    Info { reply: oneshot::Sender<Snapshot> },
}

/// Handle to the node's actor. Cloning is cheap; every connection holds one.
pub type NodeHandle = mpsc::Sender<Request>;

/// The node's state as the actor holds it: a parked command waits as the
/// channel its reply goes back on.
type State = NodeState<oneshot::Sender<Frame>>;

/// Spawn the actor of a fresh, empty node that advertises `advertise`, and
/// return its handle. The actor stops when every handle has been dropped.
pub fn spawn(advertise: NodeId) -> NodeHandle {
    let (tx, rx) = mpsc::channel(MAILBOX_CAPACITY);
    tokio::spawn(run(rx, NodeState::new(advertise)).in_current_span());
    tx
}

/// The actor loop: one request at a time, in arrival order. While the node
/// drops moved keys, it takes turns: one waiting request, then one short drop
/// step, so the node keeps serving its other keys (section 4).
async fn run(mut mailbox: mpsc::Receiver<Request>, mut node: State) {
    loop {
        if node.is_dropping() {
            match mailbox.try_recv() {
                Ok(request) => handle(&mut node, request),
                // Every handle gone: finish the drop all the same.
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => {}
            }
            deliver_all(node.drop_step());
            tokio::task::yield_now().await;
            continue;
        }
        let Some(request) = mailbox.recv().await else {
            break;
        };
        handle(&mut node, request);
    }
    debug!("every node handle dropped; actor stopping");
}

/// Handle one request. Synchronous: nothing is awaited while the state is in
/// use, so a request is never interleaved with another.
fn handle(node: &mut State, request: Request) {
    match request {
        Request::Client { command, reply } => {
            // `None`: parked, answered when the freeze ends.
            if let Some((reply, frame)) = node.execute(command, reply) {
                deliver(reply, frame);
            }
        }
        // Parked callers come first in the replies: they can retry at once,
        // before the coordinator hears anything (section 4).
        Request::SetRing { push, reply } => deliver_all(node.set_ring(push, reply)),
        Request::Prepare { push, reply } => deliver_all(node.prepare(push, reply)),
        Request::Export { request, reply } => deliver(reply, node.export(request)),
        Request::Import { request, reply } => deliver_all(node.import(request, reply)),
        Request::Info { reply } => {
            if reply.send(node.snapshot()).is_err() {
                debug!("caller gone before its reply was sent");
            }
        }
    }
}

/// Send every reply that is due, in order.
fn deliver_all(replies: Vec<(oneshot::Sender<Frame>, Frame)>) {
    for (reply, frame) in replies {
        deliver(reply, frame);
    }
}

/// Send a reply. The caller may have disconnected meanwhile: the request
/// still took effect (or, if parked or refused, none); it just was never
/// acknowledged, which is allowed.
fn deliver(reply: oneshot::Sender<Frame>, frame: Frame) {
    if reply.send(frame).is_err() {
        debug!("caller gone before its reply was sent");
    }
}

/// Send a client `command` to the node and wait for the reply. `None` means
/// the actor is gone (it only stops if it panicked), which callers report as
/// an error.
pub async fn call(node: &NodeHandle, command: Command) -> Option<Frame> {
    let (reply, answer) = oneshot::channel();
    node.send(Request::Client { command, reply }).await.ok()?;
    answer.await.ok()
}

/// Send `MRC.SETRING` to the node and wait for the reply. `None` means the
/// actor is gone, as for [`call`].
pub async fn set_ring(node: &NodeHandle, push: RingPush) -> Option<Frame> {
    let (reply, answer) = oneshot::channel();
    node.send(Request::SetRing { push, reply }).await.ok()?;
    answer.await.ok()
}

/// Send `MRC.PREPARE` to the node and wait for the reply. `None` means the
/// actor is gone, as for [`call`].
pub async fn prepare(node: &NodeHandle, push: RingPush) -> Option<Frame> {
    let (reply, answer) = oneshot::channel();
    node.send(Request::Prepare { push, reply }).await.ok()?;
    answer.await.ok()
}

/// Send `MRC.EXPORT` to the node and wait for the chunk. `None` means the
/// actor is gone, as for [`call`].
pub async fn export(node: &NodeHandle, request: ExportRequest) -> Option<Frame> {
    let (reply, answer) = oneshot::channel();
    node.send(Request::Export { request, reply }).await.ok()?;
    answer.await.ok()
}

/// Send `MRC.IMPORT` to the node and wait for the reply. `None` means the
/// actor is gone, as for [`call`].
pub async fn import(node: &NodeHandle, request: ImportRequest) -> Option<Frame> {
    let (reply, answer) = oneshot::channel();
    node.send(Request::Import { request, reply }).await.ok()?;
    answer.await.ok()
}

/// The node's ID, epoch and key count. `None` means the actor is gone, as
/// for [`call`].
pub async fn snapshot(node: &NodeHandle) -> Option<Snapshot> {
    let (reply, answer) = oneshot::channel();
    node.send(Request::Info { reply }).await.ok()?;
    answer.await.ok()
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use mrc_common::command::Side;

    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn set(key: &str, value: &str) -> Command {
        Command::Set {
            key: b(key),
            value: b(value),
        }
    }

    fn get(key: &str) -> Command {
        Command::Get { key: b(key) }
    }

    async fn keys(node: &NodeHandle) -> Option<usize> {
        snapshot(node).await.map(|snapshot| snapshot.keys)
    }

    /// A node whose ring has it as the only member: it owns every key.
    async fn owning() -> NodeHandle {
        use mrc_common::ring_info::RingInfo;

        let id = "127.0.0.1:7001";
        let node = spawn(id.into());
        let ring = RingInfo::new(1, 100, vec![id.into()]).unwrap();
        let push = RingPush::new(id.into(), ring).unwrap();
        assert_eq!(set_ring(&node, push).await, Some(Frame::Integer(1)));
        node
    }

    #[tokio::test]
    async fn actor_executes_commands_in_order() {
        let node = owning().await;
        assert_eq!(
            call(&node, set("k", "v")).await,
            Some(Frame::Simple("OK".into()))
        );
        assert_eq!(call(&node, get("k")).await, Some(Frame::Bulk(b("v"))));
    }

    #[tokio::test]
    async fn handles_to_the_same_actor_see_the_same_data() {
        let node = owning().await;
        let other = node.clone();
        call(&node, set("k", "v")).await;
        assert_eq!(call(&other, get("k")).await, Some(Frame::Bulk(b("v"))));
    }

    #[tokio::test]
    async fn concurrent_callers_are_serialized() {
        let node = owning().await;
        let mut tasks = Vec::new();
        for i in 0..100 {
            let node = node.clone();
            tasks.push(tokio::spawn(async move {
                call(&node, set(&format!("k{i}"), "v")).await
            }));
        }
        for task in tasks {
            assert_eq!(task.await.ok().flatten(), Some(Frame::Simple("OK".into())));
        }
        let keys: Vec<Bytes> = (0..100).map(|i| b(&format!("k{i}"))).collect();
        assert_eq!(
            call(&node, Command::Exists { keys }).await,
            Some(Frame::Integer(100))
        );
    }

    #[tokio::test]
    async fn a_departed_caller_does_not_stop_the_actor_and_its_write_still_applies() {
        let node = owning().await;
        let (reply, answer) = oneshot::channel();
        drop(answer); // the client left before the reply
        node.send(Request::Client {
            command: set("k", "v"),
            reply,
        })
        .await
        .unwrap();
        assert_eq!(call(&node, get("k")).await, Some(Frame::Bulk(b("v"))));
    }

    #[tokio::test]
    async fn call_to_a_stopped_actor_returns_none() {
        let (tx, rx) = mpsc::channel::<Request>(1);
        drop(rx);
        assert_eq!(call(&tx, get("k")).await, None);
        assert_eq!(snapshot(&tx).await, None);
    }

    #[tokio::test]
    async fn key_count_counts_keys_not_writes_or_list_items() {
        let node = owning().await;
        assert_eq!(keys(&node).await, Some(0));
        call(&node, set("k", "v")).await;
        call(&node, set("k", "w")).await;
        let push = Command::Push {
            key: b("l"),
            side: Side::Right,
            values: vec![b("a"), b("b")],
        };
        call(&node, push).await;
        // Reading a missing key does not create it.
        call(&node, get("nope")).await;
        assert_eq!(keys(&node).await, Some(2));
    }

    #[tokio::test]
    async fn a_ring_is_installed_through_the_actor_d8() {
        use mrc_common::ring_info::RingInfo;

        let id = "127.0.0.1:7001";
        let node = spawn(id.into());
        let ring = RingInfo::new(2, 100, vec![id.into()]).unwrap();
        let push = RingPush::new(id.into(), ring).unwrap();
        assert_eq!(set_ring(&node, push.clone()).await, Some(Frame::Integer(2)));
        assert_eq!(
            snapshot(&node).await,
            Some(Snapshot {
                id: Some(id.into()),
                epoch: 2,
                keys: 0
            })
        );
        // Repeated: no change, same reply.
        assert_eq!(set_ring(&node, push).await, Some(Frame::Integer(2)));
    }
}
