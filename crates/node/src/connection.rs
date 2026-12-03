//! The node's answers on one client connection: data commands run on the
//! node's actor, and the node describes itself (D6d).

use std::sync::Arc;

use mrc_common::connection::{self, Request};
use mrc_common::info::Info;
use mrc_common::resp::Frame;
use mrc_common::session::{Internal, Role};
use tokio::net::TcpStream;
use tracing::error;

use crate::actor::{self, NodeHandle};

/// Serve one connection until it ends.
pub(crate) async fn handle(id: u64, stream: TcpStream, node: NodeHandle, addr: Arc<str>) {
    connection::serve(id, stream, Role::Node, |request| {
        answer(id, &node, &addr, request)
    })
    .await;
}

async fn answer(id: u64, node: &NodeHandle, addr: &str, request: Request) -> Frame {
    match request {
        Request::Data(command) => actor::call(node, command)
            .await
            .unwrap_or_else(|| actor_gone(id)),
        Request::Internal(Internal::Info) => match actor::key_count(node).await {
            Some(keys) => info(addr, keys),
            None => actor_gone(id),
        },
        // Coordinator commands: the session rules never let them through here.
        // The node's own migration commands land here only until the node
        // implements them (M3 steps 6 and 9-11).
        Request::Internal(other) => not_handled(id, other.name()),
    }
}

/// The node's `MRC.INFO` reply (D6d). No ID and epoch 0: the node has no ring
/// yet (M1 G10; `MRC.SETRING` arrives in M3 step 6).
fn info(addr: &str, keys: usize) -> Frame {
    Info {
        role: Role::Node,
        addr,
        id: Some(""),
        epoch: 0,
        keys: Some(keys),
    }
    .to_frame()
}

fn not_handled(id: u64, command: &str) -> Frame {
    error!(id, command, "internal command not handled by a node");
    Frame::Error(format!("ERR internal error: {command} is not handled by a node").into())
}

fn actor_gone(id: u64) -> Frame {
    error!(id, "node actor is gone");
    Frame::Error("ERR internal error: node unavailable".into())
}
