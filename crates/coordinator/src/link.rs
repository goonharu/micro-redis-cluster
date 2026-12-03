//! The coordinator's connection to one storage node (D12 builder notes): one
//! request at a time, no timeout (R3, R12), and after a connection error the
//! same request again on a new connection, with backoff (D12e).
//!
//! During a change, a step also retries after an error reply or a malformed
//! one (section 3): logged at error level and shown in `status` as
//! `stuck: <reason>`, never rolled back (R4, D12e). Every message is
//! idempotent, so sending it again is always safe.

use std::collections::HashMap;
use std::io;
use std::time::Duration;

use bytes::Bytes;
use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::ring::NodeId;
use mrc_common::server::OVER_CAP;
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

/// First pause after a connection error (D12e).
const FIRST_BACKOFF: Duration = Duration::from_millis(50);
/// Longest pause between attempts (D12e).
const MAX_BACKOFF: Duration = Duration::from_secs(1);

/// One link per node, for the coordinator's own work on nodes (M3-G9: one
/// connection per node), each opened when first needed.
#[derive(Debug, Default)]
pub struct Links(HashMap<NodeId, NodeLink>);

impl Links {
    /// The link to `node`.
    pub fn to(&mut self, node: &NodeId) -> &mut NodeLink {
        self.0
            .entry(node.clone())
            .or_insert_with(|| NodeLink::new(node.clone()))
    }
}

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
        self.call_until(args, |reply| Ok(reply.clone()), |_| {})
            .await
    }

    /// Send `args` until `accept` takes the reply, and return what it makes of
    /// it. Everything else is retried with backoff, for as long as it takes
    /// (D12e, R12):
    /// - a connection error, on a new connection (warning);
    /// - a reply `accept` refuses, with the reason it gives: an error reply or
    ///   a malformed one, which means a bug (error log, R4).
    ///
    /// While it fails, `stuck` is told why, in the words `status` shows; once
    /// an attempt succeeds after a failure, `stuck(None)`.
    pub async fn call_until<T>(
        &mut self,
        args: &[Bytes],
        accept: impl Fn(&Frame) -> Result<T, String>,
        stuck: impl Fn(Option<String>),
    ) -> T {
        let command = args
            .first()
            .map(|name| String::from_utf8_lossy(name).to_ascii_lowercase())
            .unwrap_or_default();
        let mut backoff = FIRST_BACKOFF;
        let mut failures: u32 = 0;
        let mut last_reason = None;
        loop {
            let reason = match self.try_call(args).await {
                Ok(reply) => match accept(&reply) {
                    Ok(value) => {
                        if failures > 0 {
                            info!(node = %self.addr, command, failures, "node answering again");
                            stuck(None);
                        }
                        return value;
                    }
                    Err(reason) => {
                        let reason = format!("node {} answered {command}: {reason}", self.addr);
                        if last_reason.as_ref() != Some(&reason) {
                            error!(node = %self.addr, command, %reason, "bad reply; retrying (R4)");
                        }
                        reason
                    }
                },
                Err(err) => {
                    let reason = format!("node {} not answering {command}: {err}", self.addr);
                    if last_reason.as_ref() != Some(&reason) {
                        warn!(node = %self.addr, command, %err, "node not answering; retrying");
                    }
                    reason
                }
            };
            failures = failures.saturating_add(1);
            if last_reason.as_ref() == Some(&reason) {
                debug!(node = %self.addr, command, failures, "still failing");
            } else {
                stuck(Some(reason.clone()));
                last_reason = Some(reason);
            }
            sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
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

    /// A node that answers its connection's commands with `replies`, in
    /// order, then `+PONG`. Like a real node, it keeps the connection open
    /// (it never closes an idle one).
    async fn scripted(listener: TcpListener, replies: Vec<&'static [u8]>) -> TcpStream {
        let mut conn = accept(&listener).await;
        for reply in replies {
            expect_ping(&mut conn).await;
            conn.write_all(reply).await.unwrap();
        }
        expect_ping(&mut conn).await;
        conn.write_all(b"+PONG\r\n").await.unwrap();
        conn
    }

    /// Accept only `+PONG`, as a step accepts only its ack.
    fn pong(reply: &Frame) -> Result<&'static str, String> {
        match reply {
            Frame::Simple(text) if text == "PONG" => Ok("acked"),
            Frame::Error(text) => Err(String::from_utf8_lossy(text).into_owned()),
            _ => Err("a malformed reply".into()),
        }
    }

    #[tokio::test]
    async fn an_error_reply_is_shown_as_stuck_and_retried_r4() {
        let (listener, addr) = listen().await;
        let mut link = NodeLink::new(addr.clone());
        let reports = std::sync::Mutex::new(Vec::new());
        // The same error twice, then another, then a malformed reply, all on
        // one connection: a complete reply leaves it usable.
        let node = scripted(
            listener,
            vec![b"-ERR one\r\n", b"-ERR one\r\n", b"-ERR two\r\n", b":7\r\n"],
        );
        let args = ping();
        let call = link.call_until(&args, pong, |reason| reports.lock().unwrap().push(reason));
        let (_conn, value) = timeout(LIMIT, async { tokio::join!(node, call) })
            .await
            .unwrap();
        assert_eq!(value, "acked");
        let said = |text: &str| Some(format!("node {addr} answered ping: {text}"));
        // A repeated reason is reported once; success clears it.
        assert_eq!(
            *reports.lock().unwrap(),
            vec![
                said("ERR one"),
                said("ERR two"),
                said("a malformed reply"),
                None
            ]
        );
    }

    #[tokio::test]
    async fn a_connection_failure_is_shown_as_stuck_until_it_answers_d12e() {
        let (listener, addr) = listen().await;
        let mut link = NodeLink::new(addr);
        let reports = std::sync::Mutex::new(Vec::new());
        let node = async {
            // Read the command, then close without replying.
            let mut conn = accept(&listener).await;
            expect_ping(&mut conn).await;
            drop(conn);
            scripted(listener, vec![]).await
        };
        let args = ping();
        let call = link.call_until(&args, pong, |reason| reports.lock().unwrap().push(reason));
        let (_conn, value) = timeout(LIMIT, async { tokio::join!(node, call) })
            .await
            .unwrap();
        assert_eq!(value, "acked");
        let reports = reports.lock().unwrap();
        assert_eq!(reports.len(), 2, "{reports:?}");
        let first = reports[0].as_deref().unwrap();
        assert!(first.contains("not answering ping"), "{first}");
        assert_eq!(reports[1], None);
    }

    #[tokio::test]
    async fn a_first_good_answer_reports_nothing() {
        let (listener, addr) = listen().await;
        let mut link = NodeLink::new(addr);
        let reports = std::sync::Mutex::new(Vec::new());
        let args = ping();
        let call = link.call_until(&args, pong, |reason| reports.lock().unwrap().push(reason));
        let (_conn, value) = tokio::join!(scripted(listener, vec![]), call);
        assert_eq!(value, "acked");
        assert!(reports.lock().unwrap().is_empty());
    }
}
