//! Learning the ring at startup (M1 Q1): once, from the coordinator, before
//! the router listens. Live updates are D8.

use std::time::Duration;

use mrc_common::client::Client;
use mrc_common::ring_info::RingInfo;
use tokio::time::{Instant, sleep, timeout_at};
use tracing::warn;

/// How long a router keeps trying before it gives up (M1 Q1).
pub const FETCH_LIMIT: Duration = Duration::from_secs(10);

/// Pause between attempts.
const RETRY_PAUSE: Duration = Duration::from_millis(200);

/// Ask the coordinator for the ring until it answers with a valid one, for at
/// most `limit`. The error is the last reason it did not.
pub async fn fetch_ring(coordinator: &str, limit: Duration) -> Result<RingInfo, String> {
    let deadline = Instant::now() + limit;
    let mut reason = String::new();
    loop {
        match timeout_at(deadline, fetch_once(coordinator)).await {
            Ok(Ok(info)) => return Ok(info),
            Ok(Err(err)) => {
                // Say each new reason once, not at every attempt.
                if err != reason {
                    warn!(coordinator, "no ring yet: {err}; retrying");
                    reason = err;
                }
            }
            Err(_) if reason.is_empty() => return Err("no reply".into()),
            Err(_) => return Err(reason),
        }
        if Instant::now() + RETRY_PAUSE >= deadline {
            return Err(reason);
        }
        sleep(RETRY_PAUSE).await;
    }
}

/// One `MRC.RING`, on a new connection.
pub(crate) async fn fetch_once(coordinator: &str) -> Result<RingInfo, String> {
    let mut client = Client::connect(coordinator)
        .await
        .map_err(|err| format!("cannot connect: {err}"))?;
    let reply = client
        .command(["MRC.RING"])
        .await
        .map_err(|err| format!("connection failed: {err}"))?;
    RingInfo::from_frame(&reply).map_err(|err| format!("bad reply to MRC.RING: {err}"))
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::*;

    const REQUEST: &[u8] = b"*1\r\n$8\r\nMRC.RING\r\n";
    const GOOD: &[u8] = b"*3\r\n:1\r\n:100\r\n*1\r\n$14\r\n127.0.0.1:7001\r\n";
    /// Long enough for a refused connect or a bad reply to come back even
    /// on a loaded machine.
    const SHORT: Duration = Duration::from_secs(2);
    /// Refuses connections at once: no test can be given this port, and nothing
    /// listens on it. (A port that is bound but not listening is not refused on
    /// macOS; connecting to it times out after about 8s.)
    const REFUSING: &str = "127.0.0.1:1";

    fn good() -> RingInfo {
        RingInfo::new(1, 100, vec!["127.0.0.1:7001".into()]).unwrap()
    }

    /// Answer one connection's MRC.RING with raw bytes.
    async fn answer(listener: &TcpListener, raw: &[u8]) {
        let (mut conn, _) = listener.accept().await.unwrap();
        let mut got = vec![0; REQUEST.len()];
        conn.read_exact(&mut got).await.unwrap();
        assert_eq!(got, REQUEST);
        conn.write_all(raw).await.unwrap();
    }

    async fn listen() -> (TcpListener, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        (listener, addr)
    }

    #[tokio::test]
    async fn the_ring_is_fetched() {
        let (listener, addr) = listen().await;
        let (ring, ()) = tokio::join!(fetch_ring(&addr, FETCH_LIMIT), answer(&listener, GOOD));
        assert_eq!(ring, Ok(good()));
    }

    #[tokio::test]
    async fn a_bad_reply_or_dropped_connection_is_tried_again() {
        let (listener, addr) = listen().await;
        let serve = async {
            answer(&listener, b"*1\r\n:1\r\n").await;
            answer(&listener, b"nonsense\r\n").await;
            answer(&listener, b"").await;
            answer(&listener, GOOD).await;
        };
        let (ring, ()) = tokio::join!(fetch_ring(&addr, FETCH_LIMIT), serve);
        assert_eq!(ring, Ok(good()));
    }

    #[tokio::test]
    async fn giving_up_reports_why() {
        let err = fetch_ring(REFUSING, SHORT).await.unwrap_err();
        assert!(err.contains("cannot connect"), "{err}");

        let (listener, addr) = listen().await;
        tokio::spawn(async move {
            loop {
                answer(&listener, b"*3\r\n:0\r\n:100\r\n*0\r\n").await;
            }
        });
        let err = fetch_ring(&addr, SHORT).await.unwrap_err();
        assert!(err.contains("epoch 0"), "{err}");
    }

    #[tokio::test]
    async fn a_silent_coordinator_does_not_hang_the_router() {
        let (_listener, addr) = listen().await;
        let result = timeout(FETCH_LIMIT, fetch_ring(&addr, SHORT)).await;
        assert_eq!(result.unwrap(), Err("no reply".into()));
    }
}
