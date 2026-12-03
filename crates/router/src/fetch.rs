//! Catching up: fetching the published ring from the coordinator,
//! single-flight (D8b, R11, R13; MIGRATION.md section 6, "The view").
//!
//! However many requests need a newer ring at once, one `MRC.RING` runs and
//! the others wait for it. A request refused by a node may use any fetch,
//! even one that started before the refusal. A request whose connection
//! failed must use a fetch that started after the failure (R11): an older
//! fetch could still list a node that has since been removed, and so could
//! not tell it that the node is gone (Q12).
//!
//! Each fetch runs as its own task, so a waiter that goes away (its client
//! disconnected) does not cancel it for the others. There is no timeout: the
//! caller's retry budget bounds its own wait (D11c).

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use mrc_common::ring_info::RingInfo;
use tokio::sync::watch;
use tracing::{Instrument, debug, info, warn};

use crate::routing::Views;
use crate::startup::fetch_once;

/// What one fetch ended with: the ring it got, or why it got none.
type Outcome = Result<RingInfo, String>;

/// A moment in the sequence of fetches: every fetch started up to it has a
/// number at most this one's (R11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ticket(u64);

#[derive(Debug)]
pub(crate) struct Fetcher {
    coordinator: Arc<str>,
    views: Arc<Views>,
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    /// How many fetches have started: the number of the latest one.
    started: u64,
    /// The fetch running now, if any: its number, and where its outcome
    /// will appear.
    running: Option<(u64, watch::Receiver<Option<Outcome>>)>,
}

impl Fetcher {
    pub(crate) fn new(coordinator: &str, views: Arc<Views>) -> Self {
        Self {
            coordinator: coordinator.into(),
            views,
            state: Arc::default(),
        }
    }

    /// Take a ticket now: a fetch that started before this call will not do
    /// for it.
    pub(crate) fn ticket(&self) -> Ticket {
        Ticket(lock(&self.state).started)
    }

    /// Wait for a fetch that will do, starting one if none is running, and
    /// return its outcome. The fetched ring has already been installed if it
    /// was newer than the view.
    pub(crate) async fn fetch(&self, after: Option<Ticket>) -> Outcome {
        // Any fetch numbered above this will do.
        let floor = after.map_or(0, |Ticket(n)| n);
        loop {
            let (number, mut outcome) = self.join_or_start();
            let finished = outcome
                .wait_for(Option::is_some)
                .await
                .map(|outcome| outcome.clone());
            let outcome = match finished {
                Ok(Some(outcome)) => outcome,
                // The fetch task never answers only if it panicked.
                Ok(None) | Err(_) => {
                    Err("internal error: the ring fetch ended without a result".into())
                }
            };
            if number > floor {
                return outcome;
            }
            // That one started too early (R11): it is over now, so the next
            // round starts a new one, or joins one started since.
            debug!(
                number,
                floor, "fetch started before the failure; fetching again"
            );
        }
    }

    /// The running fetch, or a new one if none is running.
    fn join_or_start(&self) -> (u64, watch::Receiver<Option<Outcome>>) {
        let mut state = lock(&self.state);
        if let Some((number, outcome)) = &state.running {
            return (*number, outcome.clone());
        }
        state.started += 1;
        let number = state.started;
        let (done, outcome) = watch::channel(None);
        state.running = Some((number, outcome.clone()));
        drop(state);

        let (coordinator, views, shared) = (
            Arc::clone(&self.coordinator),
            Arc::clone(&self.views),
            Arc::clone(&self.state),
        );
        tokio::spawn(
            async move {
                debug!(number, "fetching the ring");
                let fetched = fetch_once(&coordinator).await;
                match &fetched {
                    Ok(ring) if views.install(ring) => {
                        info!(epoch = ring.epoch(), members = ?ring.members(), "ring installed");
                    }
                    Ok(ring) => debug!(epoch = ring.epoch(), "fetched ring is not newer"),
                    Err(err) => warn!(%coordinator, "ring fetch failed: {err}"),
                }
                // Not running any more before anyone hears the outcome, so a
                // waiter that needs a later fetch starts a new one.
                lock(&shared).running = None;
                // Nobody waiting is fine.
                let _ = done.send(Some(fetched));
            }
            .in_current_span(),
        );
        (number, outcome)
    }
}

/// Nothing panics while holding it, and every update is a single assignment.
fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::routing::Router;

    const LIMIT: Duration = Duration::from_secs(10);
    const REQUEST: &[u8] = b"*1\r\n$8\r\nMRC.RING\r\n";
    const MEMBER: &str = "127.0.0.1:7001";

    fn ring(epoch: i64) -> RingInfo {
        RingInfo::new(epoch, 100, vec![MEMBER.into()]).unwrap()
    }

    fn reply(epoch: i64) -> Vec<u8> {
        format!("*3\r\n:{epoch}\r\n:100\r\n*1\r\n$14\r\n{MEMBER}\r\n").into_bytes()
    }

    /// A fake coordinator the test answers by hand, and a router using it.
    async fn setup(epoch: i64) -> (TcpListener, Arc<Router>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        (listener, Arc::new(Router::new(&addr, &ring(epoch))))
    }

    /// Accept the next fetch and read its `MRC.RING`.
    async fn next_fetch(coordinator: &TcpListener) -> TcpStream {
        let accepted = timeout(LIMIT, coordinator.accept()).await;
        let mut conn = accepted.expect("no fetch").unwrap().0;
        let mut got = vec![0; REQUEST.len()];
        conn.read_exact(&mut got).await.unwrap();
        assert_eq!(got, REQUEST);
        conn
    }

    /// No further fetch arrives.
    async fn no_more_fetches(coordinator: &TcpListener) {
        let more = timeout(Duration::from_millis(200), coordinator.accept()).await;
        assert!(more.is_err(), "an extra fetch was started");
    }

    fn fetch(router: &Arc<Router>, after: Option<Ticket>) -> JoinHandle<Outcome> {
        let router = Arc::clone(router);
        tokio::spawn(async move { router.fetch(after).await })
    }

    async fn outcome(task: JoinHandle<Outcome>) -> Outcome {
        timeout(LIMIT, task).await.expect("no outcome").unwrap()
    }

    #[tokio::test]
    async fn many_waiters_share_one_fetch_d8b() {
        let (coordinator, router) = setup(1).await;
        let waiters: Vec<_> = (0..20).map(|_| fetch(&router, None)).collect();
        let mut conn = next_fetch(&coordinator).await;
        // Every waiter has joined by now (one thread: they ran while this
        // test waited).
        sleep(Duration::from_millis(50)).await;
        conn.write_all(&reply(2)).await.unwrap();
        for waiter in waiters {
            assert_eq!(outcome(waiter).await, Ok(ring(2)));
        }
        assert_eq!(router.epoch(), 2);
        no_more_fetches(&coordinator).await;
    }

    #[tokio::test]
    async fn after_a_failure_only_a_later_fetch_will_do_r11() {
        let (coordinator, router) = setup(1).await;
        let early = fetch(&router, None);
        let mut first = next_fetch(&coordinator).await;
        // A connection fails now, while that fetch runs.
        let ticket = router.ticket();
        let failed = fetch(&router, Some(ticket));
        // A refusal is happy with the running fetch.
        let refused = fetch(&router, None);
        sleep(Duration::from_millis(50)).await;
        first.write_all(&reply(2)).await.unwrap();
        assert_eq!(outcome(early).await, Ok(ring(2)));
        assert_eq!(outcome(refused).await, Ok(ring(2)));

        // The failed one starts its own fetch, and waits for it.
        let mut second = next_fetch(&coordinator).await;
        assert!(!failed.is_finished());
        second.write_all(&reply(3)).await.unwrap();
        assert_eq!(outcome(failed).await, Ok(ring(3)));
        assert_eq!(router.epoch(), 3);
        no_more_fetches(&coordinator).await;
    }

    #[tokio::test]
    async fn a_ticket_with_no_fetch_running_starts_one() {
        let (coordinator, router) = setup(1).await;
        let ticket = router.ticket();
        let waiter = fetch(&router, Some(ticket));
        next_fetch(&coordinator)
            .await
            .write_all(&reply(2))
            .await
            .unwrap();
        assert_eq!(outcome(waiter).await, Ok(ring(2)));
        no_more_fetches(&coordinator).await;
    }

    #[tokio::test]
    async fn a_ring_not_newer_is_returned_but_not_installed_r13() {
        let (coordinator, router) = setup(5).await;
        let waiter = fetch(&router, None);
        next_fetch(&coordinator)
            .await
            .write_all(&reply(3))
            .await
            .unwrap();
        assert_eq!(outcome(waiter).await, Ok(ring(3)));
        assert_eq!(router.epoch(), 5);
    }

    #[tokio::test]
    async fn a_failed_fetch_fails_its_waiters_and_the_next_one_starts_afresh() {
        let (coordinator, router) = setup(1).await;
        for bad in [&b""[..], b"-ERR not ready\r\n", b"*1\r\n:1\r\n"] {
            let waiters: Vec<_> = (0..3).map(|_| fetch(&router, None)).collect();
            let mut conn = next_fetch(&coordinator).await;
            sleep(Duration::from_millis(50)).await;
            conn.write_all(bad).await.unwrap();
            drop(conn);
            for waiter in waiters {
                assert!(outcome(waiter).await.is_err(), "{bad:?}");
            }
            assert_eq!(router.epoch(), 1);
        }
        let waiter = fetch(&router, None);
        next_fetch(&coordinator)
            .await
            .write_all(&reply(2))
            .await
            .unwrap();
        assert_eq!(outcome(waiter).await, Ok(ring(2)));
    }

    #[tokio::test]
    async fn a_waiter_that_goes_away_does_not_cancel_the_fetch() {
        let (coordinator, router) = setup(1).await;
        let gone = fetch(&router, None);
        let mut conn = next_fetch(&coordinator).await;
        gone.abort();
        assert!(gone.await.unwrap_err().is_cancelled());
        conn.write_all(&reply(2)).await.unwrap();
        timeout(LIMIT, async {
            while router.epoch() != 2 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the fetch was cancelled with its waiter");
    }
}
