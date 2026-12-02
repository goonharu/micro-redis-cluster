//! One client connection: read commands, validate, reply, strictly in order
//! (Mini 2 S5). Nothing blocks any more (BLPOP/BRPOP are gone, D1), so the
//! loop handles one command at a time: decide it with the shared session
//! rules, run data commands on the node's actor, reply, repeat.

use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use mrc_common::info::Info;
use mrc_common::resp::{Frame, RespCodec};
use mrc_common::session::{self, Internal, Role, Step};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tracing::{debug, error};

use crate::actor::{self, NodeHandle};

/// Serve one connection until the client disconnects or violates the
/// protocol. Commands are processed strictly in order, so input that arrives
/// back to back is answered in order without extra code.
pub(crate) async fn handle(id: u64, stream: TcpStream, node: NodeHandle, addr: Arc<str>) {
    let mut conn = Framed::new(stream, RespCodec::new());
    while let Some(input) = conn.next().await {
        let args = match input {
            Ok(args) => args,
            Err(err) => {
                // Protocol error: reply, then close (Mini 2 D3b). I/O error:
                // just close.
                if let Some(reply) = err.to_frame() {
                    let _ = conn.send(reply).await;
                }
                debug!(id, %err, "closing connection");
                return;
            }
        };
        let reply = match session::step(Role::Node, &args) {
            Step::Reply(frame) => frame,
            Step::Internal(Internal::Info) => match actor::key_count(&node).await {
                Some(keys) => info(&addr, keys),
                None => actor_gone(id),
            },
            // The session rules accept these only at the coordinator.
            Step::Internal(Internal::Ring | Internal::Status) => {
                error!(id, "coordinator command accepted by a node");
                Frame::Error("ERR internal error: not a coordinator".into())
            }
            Step::Data(command) => actor::call(&node, command)
                .await
                .unwrap_or_else(|| actor_gone(id)),
        };
        if let Err(err) = conn.send(reply).await {
            debug!(id, %err, "write failed");
            return;
        }
    }
    // EOF: the client closed the connection.
}

/// The node's `MRC.INFO` reply (D6d). Epoch 0: a node has no ring yet (M1 G10).
fn info(addr: &str, keys: usize) -> Frame {
    Info {
        role: Role::Node,
        addr,
        epoch: 0,
        keys: Some(keys),
    }
    .to_frame()
}

fn actor_gone(id: u64) -> Frame {
    error!(id, "node actor is gone");
    Frame::Error("ERR internal error: node unavailable".into())
}
