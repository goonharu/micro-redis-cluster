//! A router's connections to one node (M1 Q2). Each connection carries one
//! request at a time, so a request that stalls on the node delays nobody else.

use std::future::Future;
use std::io;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use mrc_common::client::Client;
use mrc_common::resp::Frame;
use mrc_common::ring::NodeId;
use mrc_common::server::OVER_CAP;
use tokio::time::timeout;
use tracing::warn;

/// How long a node may take before a warning is logged (D6b). The request
/// goes on waiting: there are no request timeouts (Q7).
const SLOW: Duration = Duration::from_secs(1);

/// Why a request got no reply from the node, and so whether the node may
/// have applied it (D11a; the builder note under D11 asks the pool to keep
/// the two apart).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Failure {
    /// The command never reached the node: connecting failed (Q9), or the
    /// node turned the new connection away over its cap without reading it
    /// (M3-G11). Not applied.
    #[error("not sent: the node could not be reached")]
    NotSent,
    /// The connection failed while the command was being written or after,
    /// before a complete reply. Whether it was applied is unknown, unless the
    /// node is no longer a member (Q12).
    #[error("sent: the connection failed before a complete reply")]
    AfterSend,
}

/// The connections to one node.
#[derive(Debug)]
pub struct NodePool {
    addr: NodeId,
    /// Connections with nothing in flight. The lock is held only to push or
    /// pop, never across an `.await`.
    idle: Mutex<Vec<Client>>,
}

impl NodePool {
    /// A pool for the node at `addr`. Connects only when needed.
    pub fn new(addr: NodeId) -> Self {
        Self {
            addr,
            idle: Mutex::new(Vec::new()),
        }
    }

    /// The node's ID.
    pub fn addr(&self) -> &NodeId {
        &self.addr
    }

    /// Run one command on the node. An error reply from the node is `Ok`.
    ///
    /// The connection goes back to the pool only after a complete reply. On
    /// any error, or if the returned future is dropped, it is closed: its late
    /// reply must never go to another request.
    pub async fn request(&self, args: Vec<Bytes>) -> Result<Frame, Failure> {
        match self.warn_if_slow(self.exchange(args)).await {
            Ok(reply) => Ok(reply),
            Err((failure, err)) => {
                warn!(node = %self.addr, %err, %failure, "node unavailable");
                Err(failure)
            }
        }
    }

    async fn exchange(&self, args: Vec<Bytes>) -> Result<Frame, (Failure, io::Error)> {
        // A statement of its own, so the lock is released before any await.
        let idle = self.idle().pop();
        let (mut client, fresh) = match idle {
            Some(client) => (client, false),
            None => match Client::connect(&*self.addr).await {
                Ok(client) => (client, true),
                Err(err) => return Err((Failure::NotSent, err)),
            },
        };
        // Once writing has begun, the node may have the command, even if the
        // write itself failed part-way.
        let reply = client
            .command(args)
            .await
            .map_err(|err| (Failure::AfterSend, err))?;
        if reply == Frame::Error(Bytes::from_static(OVER_CAP.as_bytes())) {
            // The node turned the connection away: not a reply to the command,
            // and not for the client to see. It does so only on accepting,
            // before reading anything (M3-G11), so on a fresh connection the
            // command was not applied. A connection it had already served
            // never gets it; if one did, nothing is assumed.
            let failure = if fresh {
                Failure::NotSent
            } else {
                Failure::AfterSend
            };
            return Err((failure, io::Error::other(OVER_CAP)));
        }
        if client.is_usable() {
            self.idle().push(client);
        }
        Ok(reply)
    }

    /// Await `future`, logging once if it is slow, without cancelling it.
    async fn warn_if_slow<F: Future>(&self, future: F) -> F::Output {
        tokio::pin!(future);
        match timeout(SLOW, &mut future).await {
            Ok(output) => output,
            Err(_) => {
                warn!(node = %self.addr, "no reply after 1s; still waiting");
                future.await
            }
        }
    }

    /// No code panics while holding this lock, and a `Vec` of connections is
    /// valid at any point anyway, so a poisoned lock is simply used.
    fn idle(&self) -> MutexGuard<'_, Vec<Client>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(10);
    /// Refuses connections at once: no test can be given this port, and nothing
    /// listens on it. (A port that is bound but not listening is not refused on
    /// macOS; connecting to it times out after about 8s.)
    const REFUSING: &str = "127.0.0.1:1";

    /// A fake node the test plays by hand, and a pool for it.
    async fn setup() -> (TcpListener, Arc<NodePool>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        (listener, Arc::new(NodePool::new(addr.into())))
    }

    /// Send `GET key` through the pool in its own task.
    fn get(pool: &Arc<NodePool>, key: &'static str) -> JoinHandle<Result<Frame, Failure>> {
        let pool = Arc::clone(pool);
        tokio::spawn(async move {
            let args = ["GET", key].map(|arg| Bytes::from_static(arg.as_bytes()));
            pool.request(args.to_vec()).await
        })
    }

    async fn accept(listener: &TcpListener) -> TcpStream {
        let accepted = timeout(LIMIT, listener.accept()).await;
        accepted.expect("no new connection").unwrap().0
    }

    /// Read `GET key` on this connection. Fails if the pool sent it on
    /// another one.
    async fn expect_get(conn: &mut TcpStream, key: &str) {
        let expected = format!("*2\r\n$3\r\nGET\r\n${}\r\n{key}\r\n", key.len());
        let mut buf = vec![0; expected.len()];
        let read = timeout(LIMIT, conn.read_exact(&mut buf)).await;
        read.expect("request not sent here").unwrap();
        assert_eq!(String::from_utf8_lossy(&buf), expected);
    }

    async fn result(task: JoinHandle<Result<Frame, Failure>>) -> Result<Frame, Failure> {
        timeout(LIMIT, task).await.expect("no result").unwrap()
    }

    fn bulk(text: &'static str) -> Result<Frame, Failure> {
        Ok(Frame::Bulk(Bytes::from_static(text.as_bytes())))
    }

    #[tokio::test]
    async fn one_request_after_another_reuses_the_connection() {
        let (node, pool) = setup().await;
        let first = get(&pool, "a");
        let mut conn = accept(&node).await;
        expect_get(&mut conn, "a").await;
        conn.write_all(b"$1\r\n1\r\n").await.unwrap();
        assert_eq!(result(first).await, bulk("1"));
        for _ in 0..3 {
            let next = get(&pool, "b");
            expect_get(&mut conn, "b").await;
            conn.write_all(b"$1\r\n2\r\n").await.unwrap();
            assert_eq!(result(next).await, bulk("2"));
        }
    }

    #[tokio::test]
    async fn a_stalled_request_does_not_delay_another_q2() {
        let (node, pool) = setup().await;
        let stalled = get(&pool, "moving");
        let mut conn1 = accept(&node).await;
        expect_get(&mut conn1, "moving").await;

        let other = get(&pool, "still");
        let mut conn2 = accept(&node).await;
        expect_get(&mut conn2, "still").await;
        conn2.write_all(b"$2\r\nok\r\n").await.unwrap();
        assert_eq!(result(other).await, bulk("ok"));

        conn1.write_all(b"$4\r\nlate\r\n").await.unwrap();
        assert_eq!(result(stalled).await, bulk("late"));
    }

    #[tokio::test]
    async fn an_error_reply_is_passed_on_and_keeps_the_connection() {
        let (node, pool) = setup().await;
        let first = get(&pool, "a");
        let mut conn = accept(&node).await;
        expect_get(&mut conn, "a").await;
        conn.write_all(b"-WRONGTYPE no\r\n").await.unwrap();
        assert_eq!(result(first).await, Ok(Frame::Error("WRONGTYPE no".into())));
        let next = get(&pool, "b");
        expect_get(&mut conn, "b").await;
        conn.write_all(b"$-1\r\n").await.unwrap();
        assert_eq!(result(next).await, Ok(Frame::NullBulk));
    }

    #[tokio::test]
    async fn a_connection_failing_after_sending_is_after_send_and_not_reused_d11a() {
        // Closed without a reply, closed inside one, and a malformed one.
        for partial in [&b""[..], b"$5\r\nab", b"nonsense\r\n"] {
            let (node, pool) = setup().await;
            let first = get(&pool, "a");
            let mut conn = accept(&node).await;
            expect_get(&mut conn, "a").await;
            conn.write_all(partial).await.unwrap();
            drop(conn);
            assert_eq!(result(first).await, Err(Failure::AfterSend), "{partial:?}");

            let next = get(&pool, "b");
            let mut conn = accept(&node).await;
            expect_get(&mut conn, "b").await;
            conn.write_all(b"$1\r\n2\r\n").await.unwrap();
            assert_eq!(result(next).await, bulk("2"));
        }
    }

    #[tokio::test]
    async fn a_cancelled_requests_late_reply_goes_to_nobody_q2() {
        let (node, pool) = setup().await;
        let cancelled = get(&pool, "a");
        let mut old = accept(&node).await;
        expect_get(&mut old, "a").await;
        cancelled.abort();
        assert!(cancelled.await.unwrap_err().is_cancelled());
        let _ = old.write_all(b"$5\r\nstale\r\n").await;

        let next = get(&pool, "b");
        let mut conn = accept(&node).await;
        expect_get(&mut conn, "b").await;
        conn.write_all(b"$5\r\nfresh\r\n").await.unwrap();
        assert_eq!(result(next).await, bulk("fresh"));
    }

    #[tokio::test]
    async fn a_connection_with_extra_bytes_is_not_reused() {
        let (node, pool) = setup().await;
        let first = get(&pool, "a");
        let mut conn = accept(&node).await;
        expect_get(&mut conn, "a").await;
        conn.write_all(b"$1\r\n1\r\n$5\r\nextra\r\n").await.unwrap();
        assert_eq!(result(first).await, bulk("1"));

        let next = get(&pool, "b");
        let mut conn = accept(&node).await;
        expect_get(&mut conn, "b").await;
        conn.write_all(b"$1\r\n2\r\n").await.unwrap();
        assert_eq!(result(next).await, bulk("2"));
    }

    #[tokio::test]
    async fn a_node_over_its_cap_on_a_new_connection_is_not_sent_m3_g11() {
        let (node, pool) = setup().await;
        let first = get(&pool, "a");
        let mut conn = accept(&node).await;
        expect_get(&mut conn, "a").await;
        let refusal = b"-ERR max number of clients reached\r\n";
        conn.write_all(refusal).await.unwrap();
        assert_eq!(result(first).await, Err(Failure::NotSent));

        // Dropped, although the node had not closed it yet.
        let next = get(&pool, "b");
        let mut conn2 = accept(&node).await;
        expect_get(&mut conn2, "b").await;
        conn2.write_all(b"$1\r\n2\r\n").await.unwrap();
        assert_eq!(result(next).await, bulk("2"));
    }

    #[tokio::test]
    async fn an_unreachable_node_is_not_sent_q9() {
        let pool = Arc::new(NodePool::new(REFUSING.into()));
        assert_eq!(result(get(&pool, "a")).await, Err(Failure::NotSent));
    }

    #[tokio::test]
    async fn over_cap_on_a_connection_already_served_is_after_send() {
        let (node, pool) = setup().await;
        let first = get(&pool, "a");
        let mut conn = accept(&node).await;
        expect_get(&mut conn, "a").await;
        conn.write_all(b"$1\r\n1\r\n").await.unwrap();
        assert_eq!(result(first).await, bulk("1"));
        // A real node never does this; if one did, nothing is assumed.
        let next = get(&pool, "b");
        expect_get(&mut conn, "b").await;
        conn.write_all(b"-ERR max number of clients reached\r\n")
            .await
            .unwrap();
        assert_eq!(result(next).await, Err(Failure::AfterSend));
    }

    #[tokio::test]
    async fn a_pooled_connection_the_node_closed_is_after_send() {
        let (node, pool) = setup().await;
        let first = get(&pool, "a");
        let mut conn = accept(&node).await;
        expect_get(&mut conn, "a").await;
        conn.write_all(b"$1\r\n1\r\n").await.unwrap();
        assert_eq!(result(first).await, bulk("1"));
        drop(conn);
        // The pool reuses the closed connection: the failure comes after the
        // write, so the outcome is unknown, not "never sent".
        assert_eq!(result(get(&pool, "b")).await, Err(Failure::AfterSend));
    }

    #[tokio::test]
    async fn a_slow_reply_is_waited_for() {
        let (node, pool) = setup().await;
        let slow = get(&pool, "a");
        let mut conn = accept(&node).await;
        expect_get(&mut conn, "a").await;
        // Past the warning; the request must survive it.
        tokio::time::sleep(SLOW + Duration::from_millis(200)).await;
        conn.write_all(b"$1\r\n1\r\n").await.unwrap();
        assert_eq!(result(slow).await, bulk("1"));
    }
}
