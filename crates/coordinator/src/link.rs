//! The coordinator's connection to one storage node (D12 builder notes): one
//! request at a time, no timeout (R3, R12), and after a connection error the
//! same request again on a new connection, with backoff (D12e).

use std::io;
use std::time::Duration;

use bytes::Bytes;
use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::ring::NodeId;
use mrc_common::server::OVER_CAP;
use tokio::time::sleep;
use tracing::{debug, info, warn};

/// First pause after a connection error (D12e).
const FIRST_BACKOFF: Duration = Duration::from_millis(50);
/// Longest pause between attempts (D12e).
const MAX_BACKOFF: Duration = Duration::from_secs(1);

/// A connection to one node, opened when first needed and reopened after any
/// failure.
#[derive(Debug)]
pub struct NodeLink {
    addr: NodeId,
    client: Option<Client>,
}

impl NodeLink {
    pub fn new(addr: NodeId) -> Self {
        Self { addr, client: None }
    }

    /// Send `args` and return the node's reply, error replies included. After
    /// a connection error the same command is sent again on a new connection,
    /// for as long as it takes: slowness is never failure (R12). So every
    /// command sent here must be safe to repeat (D12e).
    pub async fn call(&mut self, args: &[Bytes]) -> Frame {
        let mut backoff = FIRST_BACKOFF;
        let mut failures: u32 = 0;
        loop {
            match self.try_call(args).await {
                Ok(reply) => {
                    if failures > 0 {
                        info!(node = %self.addr, failures, "node answering again");
                    }
                    return reply;
                }
                Err(err) => {
                    failures = failures.saturating_add(1);
                    if failures == 1 {
                        warn!(node = %self.addr, %err, "node not answering; retrying");
                    } else {
                        debug!(node = %self.addr, %err, failures, "node still not answering");
                    }
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    /// One attempt. The connection is kept only after a complete reply, so a
    /// late reply can never be taken for the next command's (M1 Q2).
    async fn try_call(&mut self, args: &[Bytes]) -> io::Result<Frame> {
        let mut client = match self.client.take() {
            Some(client) => client,
            None => Client::connect(&*self.addr).await?,
        };
        let reply = client.command(args.iter().cloned()).await?;
        if reply == Frame::Error(Bytes::from_static(OVER_CAP.as_bytes())) {
            // Turned away before anything was read: not an answer to the
            // command, so try again like any other connection failure (M3-G11).
            return Err(io::Error::other(OVER_CAP));
        }
        if client.is_usable() {
            self.client = Some(client);
        }
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(10);
    const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

    fn ping() -> Vec<Bytes> {
        vec![Bytes::from_static(b"PING")]
    }

    async fn listen() -> (TcpListener, NodeId) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        (listener, addr.into())
    }

    async fn accept(listener: &TcpListener) -> TcpStream {
        timeout(LIMIT, listener.accept()).await.unwrap().unwrap().0
    }

    async fn expect_ping(conn: &mut TcpStream) {
        let mut got = vec![0; PING.len()];
        timeout(LIMIT, conn.read_exact(&mut got))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, PING);
    }

    #[tokio::test]
    async fn a_reply_is_returned_and_the_connection_kept() {
        let (listener, addr) = listen().await;
        let mut link = NodeLink::new(addr);
        let node = async {
            let mut conn = accept(&listener).await;
            for _ in 0..2 {
                expect_ping(&mut conn).await;
                conn.write_all(b"-ERR an error reply is a reply\r\n")
                    .await
                    .unwrap();
            }
            conn
        };
        let calls = async {
            let first = link.call(&ping()).await;
            let second = link.call(&ping()).await;
            (first, second)
        };
        let (_conn, (first, second)) = tokio::join!(node, calls);
        let expected = Frame::Error("ERR an error reply is a reply".into());
        assert_eq!((first, second), (expected.clone(), expected));
    }

    #[tokio::test]
    async fn a_broken_connection_is_retried_on_a_new_one_d12e() {
        let (listener, addr) = listen().await;
        let mut link = NodeLink::new(addr);
        let node = async {
            // Read the command, then close without replying.
            let mut conn = accept(&listener).await;
            expect_ping(&mut conn).await;
            drop(conn);
            // Close before even reading.
            drop(accept(&listener).await);
            // Turned away at the cap (M3-G11).
            let mut conn = accept(&listener).await;
            conn.write_all(format!("-{OVER_CAP}\r\n").as_bytes())
                .await
                .unwrap();
            drop(conn);
            let mut conn = accept(&listener).await;
            expect_ping(&mut conn).await;
            conn.write_all(b"+PONG\r\n").await.unwrap();
            conn
        };
        let args = ping();
        let (_conn, reply) = tokio::join!(node, link.call(&args));
        assert_eq!(reply, Frame::Simple("PONG".into()));
    }
}
