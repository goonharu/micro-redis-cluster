//! One client connection, for every role (M1 G5, step 11): read commands,
//! apply the session rules, reply, strictly in order (Mini 2 S5). A process
//! supplies only its answers to what the rules let through.

use std::future::Future;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use tracing::debug;

use crate::command::Command;
use crate::resp::{Frame, RespCodec};
use crate::session::{self, Internal, Role, Step};

/// A validated command for the process itself to answer.
#[derive(Debug, PartialEq, Eq)]
pub enum Request {
    Data(Command),
    Internal(Internal),
}

/// Serve one connection until the client disconnects or violates the
/// protocol. Commands are answered one at a time, so input that arrives back
/// to back is answered in order without extra code.
pub async fn serve<H, F>(id: u64, stream: TcpStream, role: Role, answer: H)
where
    H: Fn(Request) -> F,
    F: Future<Output = Frame>,
{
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
        let reply = match session::step(role, &args) {
            Step::Reply(frame) => frame,
            Step::Data(command) => answer(Request::Data(command)).await,
            Step::Internal(internal) => answer(Request::Internal(internal)).await,
        };
        if let Err(err) = conn.send(reply).await {
            debug!(id, %err, "write failed");
            return;
        }
    }
    // EOF: the client closed the connection.
}
