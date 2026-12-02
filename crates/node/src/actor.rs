//! The node's one actor (D1): a task that exclusively owns the node's [`Db`]
//! and handles its mailbox one request at a time, so every command on a node
//! runs strictly one after another with no locks. Connection tasks talk to it
//! through an mpsc channel and get the answer on a oneshot channel.
//!
//! D9/D10 will rely on this: "check ownership, then apply" inside one request
//! is atomic on the node.

use mrc_common::command::Command;
use mrc_common::resp::Frame;
use tokio::sync::{mpsc, oneshot};
use tracing::{Instrument, debug};

use crate::db::Db;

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
    /// How many keys the node holds, for `MRC.INFO` (D6d).
    KeyCount { reply: oneshot::Sender<usize> },
}

/// Handle to the node's actor. Cloning is cheap; every connection holds one.
pub type NodeHandle = mpsc::Sender<Request>;

/// Spawn the node's actor with an empty [`Db`] and return its handle. The
/// actor stops when every handle has been dropped.
pub fn spawn() -> NodeHandle {
    let (tx, rx) = mpsc::channel(MAILBOX_CAPACITY);
    tokio::spawn(run(rx, Db::new()).in_current_span());
    tx
}

/// The actor loop: one request at a time, in arrival order.
async fn run(mut mailbox: mpsc::Receiver<Request>, mut db: Db) {
    while let Some(request) = mailbox.recv().await {
        handle(&mut db, request);
    }
    debug!("every node handle dropped; actor stopping");
}

/// Handle one request. Synchronous: nothing is awaited while the `Db` is in
/// use, so a request is never interleaved with another.
fn handle(db: &mut Db, request: Request) {
    match request {
        Request::Client { command, reply } => {
            let frame = db.execute(command);
            // The client may have disconnected meanwhile. The command still
            // took effect; it just was never acknowledged, which is allowed.
            if reply.send(frame).is_err() {
                debug!("client gone before its reply was sent");
            }
        }
        Request::KeyCount { reply } => {
            if reply.send(db.key_count()).is_err() {
                debug!("client gone before its reply was sent");
            }
        }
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

/// How many keys the node holds. `None` means the actor is gone, as for
/// [`call`].
pub async fn key_count(node: &NodeHandle) -> Option<usize> {
    let (reply, answer) = oneshot::channel();
    node.send(Request::KeyCount { reply }).await.ok()?;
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

    #[tokio::test]
    async fn actor_executes_commands_in_order() {
        let node = spawn();
        assert_eq!(
            call(&node, set("k", "v")).await,
            Some(Frame::Simple("OK".into()))
        );
        assert_eq!(call(&node, get("k")).await, Some(Frame::Bulk(b("v"))));
    }

    #[tokio::test]
    async fn handles_to_the_same_actor_see_the_same_data() {
        let node = spawn();
        let other = node.clone();
        call(&node, set("k", "v")).await;
        assert_eq!(call(&other, get("k")).await, Some(Frame::Bulk(b("v"))));
    }

    #[tokio::test]
    async fn concurrent_callers_are_serialized() {
        let node = spawn();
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
        let node = spawn();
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
        assert_eq!(key_count(&tx).await, None);
    }

    #[tokio::test]
    async fn key_count_counts_keys_not_writes_or_list_items() {
        let node = spawn();
        assert_eq!(key_count(&node).await, Some(0));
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
        assert_eq!(key_count(&node).await, Some(2));
    }
}
