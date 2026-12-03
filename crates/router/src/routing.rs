//! Sending each command to the node that owns its key, under the router's
//! current view of the ring (D8b, MIGRATION.md section 6).

use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use bytes::Bytes;
use mrc_common::command::Command;
use mrc_common::refusal::parse_moved;
use mrc_common::resp::Frame;
use mrc_common::ring::{NodeId, Ring};
use mrc_common::ring_info::RingInfo;
use tokio::time::{Instant, sleep_until, timeout_at};
use tracing::{debug, error, warn};

use crate::fetch::{Fetcher, Ticket};
use crate::pool::{Failure, NodePool};

/// What a client sees when a command's node cannot answer (M1 G11).
pub const NODE_UNAVAILABLE: &str = "ERR internal error: storage node unavailable";

/// How long a client command may spend retrying and catching up, from its
/// first refusal or failure (D11c, R7).
pub const RETRY_BUDGET: Duration = Duration::from_secs(20);

/// Backoff when a retry would change nothing (D11b): 5ms, doubling, capped.
const BACKOFF_FIRST: Duration = Duration::from_millis(5);
const BACKOFF_CAP: Duration = Duration::from_millis(100);

/// A command retrying this long logs a warning (D11 builder notes).
const RETRY_WARN: Duration = Duration::from_secs(1);

/// The router: its current view, swapped whole when a newer ring arrives,
/// and the fetches that bring one (D8b).
#[derive(Debug)]
pub struct Router {
    views: Arc<Views>,
    fetcher: Fetcher,
    budget: Duration,
}

impl Router {
    /// A router starting from `info`, catching up from the coordinator at
    /// `coordinator`.
    pub fn new(coordinator: &str, info: &RingInfo) -> Self {
        let views = Arc::new(Views::new(info));
        Self {
            fetcher: Fetcher::new(coordinator, Arc::clone(&views)),
            views,
            budget: RETRY_BUDGET,
        }
    }

    /// The same, with a shorter retry budget, so tests need not wait 20s.
    #[cfg(test)]
    fn with_budget(coordinator: &str, info: &RingInfo, budget: Duration) -> Self {
        Self {
            budget,
            ..Self::new(coordinator, info)
        }
    }

    /// The view in use now. A request takes it once and keeps it until it
    /// finishes, so a swap never changes a request half-way (D8b).
    pub fn view(&self) -> Arc<View> {
        self.views.get()
    }

    /// The epoch of the view in use.
    pub fn epoch(&self) -> i64 {
        self.view().epoch()
    }

    /// Install `info` if it is newer than the view in use (R13). Returns
    /// whether it was installed.
    pub fn install(&self, info: &RingInfo) -> bool {
        self.views.install(info)
    }

    /// Mark the moment a connection failed: a fetch for it must start after
    /// this (R11).
    pub fn ticket(&self) -> Ticket {
        self.fetcher.ticket()
    }

    /// Fetch the published ring, single-flight, and install it if newer
    /// (R13). With a ticket, only a fetch started after it will do (R11);
    /// without one, a fetch already running will. Returns the ring fetched,
    /// newer or not.
    pub async fn fetch(&self, after: Option<Ticket>) -> Result<RingInfo, String> {
        self.fetcher.fetch(after).await
    }

    /// Run one client command: on the current view, and again whenever a
    /// node refuses it or a connection fails and retrying is safe, until it
    /// is answered or its retry budget runs out (D11, MIGRATION.md section
    /// 6). A refusal never reaches the client (Q11).
    pub async fn execute(&self, command: Command) -> Frame {
        let mut retry = Retry::default();
        loop {
            let view = self.view();
            match view.attempt(&command).await {
                Attempt::Answer(reply) => return reply,
                Attempt::Moved(node_epoch) => {
                    if !self.catch_up(&view, node_epoch, &mut retry).await {
                        return self.out_of_budget();
                    }
                }
                Attempt::Failed(node, failure) => {
                    // Taken at once: the ring to decide with must come from a
                    // fetch that starts after this (R11).
                    let ticket = self.ticket();
                    let next =
                        self.after_failure(&view, &command, &node, failure, ticket, &mut retry);
                    if let Some(answer) = next.await {
                        return answer;
                    }
                }
            }
        }
    }

    /// After a connection to `node` failed on a command run on `view`: fetch
    /// a ring that started after the failure, and decide with it whether the
    /// command may run again (D11a, D11b). `None` to retry it; else what the
    /// client gets.
    async fn after_failure(
        &self,
        view: &View,
        command: &Command,
        node: &NodeId,
        failure: Failure,
        ticket: Ticket,
        retry: &mut Retry,
    ) -> Option<Frame> {
        let deadline = retry.start(self.budget);
        retry.warn_if_long();
        let ring = loop {
            match timeout_at(deadline, self.fetch(Some(ticket))).await {
                Err(_) => return Some(self.out_of_budget()),
                Ok(Ok(ring)) => break ring,
                // Logged by the fetch; any later fetch still starts after
                // the failure.
                Ok(Err(_)) => {
                    if !retry.back_off(deadline).await {
                        return Some(self.out_of_budget());
                    }
                }
            }
        };
        let member = ring.members().contains(node);
        match failure {
            Failure::NotSent => debug!(%node, "never sent; retrying"),
            // Q12: a removed node froze all its keys before it was removed,
            // and answered everything it applied before that.
            Failure::AfterSend if !member => {
                debug!(%node, "no longer a member, so nothing was applied; retrying");
            }
            Failure::AfterSend if is_read(command) => debug!(%node, "a read; retrying"),
            Failure::AfterSend => {
                // Should not happen under the failure model (D11e).
                error!(%node, "a write's outcome is unknown; not retried");
                return Some(unavailable());
            }
        }
        if self.epoch() > view.epoch() {
            retry.reset();
            return None;
        }
        if retry.back_off(deadline).await {
            None
        } else {
            Some(self.out_of_budget())
        }
    }

    /// The budget ran out (D11c): the client gets the G11 error.
    fn out_of_budget(&self) -> Frame {
        warn!(
            budget_ms = self.budget.as_millis(),
            "a command ran out of retry budget; the client gets an error"
        );
        unavailable()
    }

    /// After a refusal by a node at `node_epoch` of a command run on `view`:
    /// wait until retrying is worth it (D11b, R13). False if the budget ran
    /// out first.
    async fn catch_up(&self, view: &View, node_epoch: i64, retry: &mut Retry) -> bool {
        let deadline = retry.start(self.budget);
        retry.warn_if_long();
        if node_epoch <= view.epoch() {
            // The node has not caught up yet: rare, and at an equal epoch a
            // bug (section 6). Same view again, after a backoff.
            if node_epoch == view.epoch() && !retry.equal_logged {
                retry.equal_logged = true;
                error!(
                    epoch = node_epoch,
                    "refused by a node at the router's own epoch"
                );
            } else {
                debug!(
                    node_epoch,
                    epoch = view.epoch(),
                    "refused by a node behind the router; retrying"
                );
            }
            return retry.back_off(deadline).await;
        }
        loop {
            // Newer than the refused view, from this fetch or any other:
            // retry at once, even if still older than the node (R13).
            if self.epoch() > view.epoch() {
                debug!(
                    node_epoch,
                    from = view.epoch(),
                    to = self.epoch(),
                    "caught up; retrying"
                );
                retry.reset();
                return true;
            }
            match timeout_at(deadline, self.fetch(None)).await {
                Err(_) => return false,
                Ok(Ok(_)) if self.epoch() > view.epoch() => continue,
                Ok(Ok(ring)) => {
                    debug!(
                        node_epoch,
                        fetched = ring.epoch(),
                        "fetched ring is not newer; backing off"
                    );
                }
                // Logged by the fetch.
                Ok(Err(_)) => {}
            }
            if !retry.back_off(deadline).await {
                return false;
            }
        }
    }
}

/// One command's retrying (D11b, D11c).
#[derive(Debug, Default)]
struct Retry {
    /// When the first refusal or failure came (R7).
    first: Option<Instant>,
    /// The next backoff; zero means the first.
    backoff: Duration,
    warned: bool,
    equal_logged: bool,
}

impl Retry {
    /// Start the budget at the first call; the deadline.
    fn start(&mut self, budget: Duration) -> Instant {
        *self.first.get_or_insert_with(Instant::now) + budget
    }

    fn warn_if_long(&mut self) {
        if let Some(first) = self.first
            && !self.warned
            && first.elapsed() >= RETRY_WARN
        {
            self.warned = true;
            warn!("a command has been retrying for over 1s");
        }
    }

    /// Something changed: the next backoff is the first again.
    fn reset(&mut self) {
        self.backoff = Duration::ZERO;
    }

    /// Sleep the next backoff, but not past `deadline`. False if the
    /// deadline has come.
    async fn back_off(&mut self, deadline: Instant) -> bool {
        self.backoff = if self.backoff.is_zero() {
            BACKOFF_FIRST
        } else {
            (self.backoff * 2).min(BACKOFF_CAP)
        };
        let wake = (Instant::now() + self.backoff).min(deadline);
        sleep_until(wake).await;
        Instant::now() < deadline
    }
}

/// How one try of a command on one view ended.
#[derive(Debug)]
enum Attempt {
    /// For the client: a reply, or the G11 error.
    Answer(Frame),
    /// A node refused it (D9b): nothing was applied (D9c).
    Moved(i64),
    /// The connection to this node failed.
    Failed(NodeId, Failure),
}

/// A command that changes nothing, so running it twice is harmless (D11a).
fn is_read(command: &Command) -> bool {
    match command {
        Command::Get { .. }
        | Command::Llen { .. }
        | Command::Lrange { .. }
        | Command::Exists { .. } => true,
        Command::Set { .. } | Command::Push { .. } => false,
    }
}

/// The current view, shared by the router and its fetches.
#[derive(Debug)]
pub(crate) struct Views {
    /// Held only to clone or replace the `Arc`, never across an `.await`.
    current: RwLock<Arc<View>>,
}

impl Views {
    fn new(info: &RingInfo) -> Self {
        Self {
            current: RwLock::new(Arc::new(View::new(info, &HashMap::new()))),
        }
    }

    pub(crate) fn get(&self) -> Arc<View> {
        Arc::clone(&self.current.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Install `info` if it is newer than the view in use; a ring that is not
    /// newer is ignored (R13). Returns whether it was installed.
    ///
    /// Members that stay keep their pools, and so their idle connections; new
    /// members get new pools. A removed member's pool goes away when the last
    /// request still using an older view finishes.
    pub(crate) fn install(&self, info: &RingInfo) -> bool {
        // Built under the write lock, so two installs cannot both build from
        // the same old view; building only clones `Arc`s and hashes vnodes,
        // never awaits.
        let mut current = self.current.write().unwrap_or_else(PoisonError::into_inner);
        if info.epoch() <= current.epoch {
            return false;
        }
        *current = Arc::new(View::new(info, &current.pools));
        true
    }
}

/// One ring and the connections to its members: fixed once built (D8b).
#[derive(Debug)]
pub struct View {
    epoch: i64,
    ring: Ring,
    pools: HashMap<NodeId, Arc<NodePool>>,
}

impl View {
    /// A view of `info`, reusing the pools in `old` of members that stay.
    fn new(info: &RingInfo, old: &HashMap<NodeId, Arc<NodePool>>) -> Self {
        let pools = info
            .members()
            .iter()
            .map(|id| {
                let pool = old
                    .get(id)
                    .map_or_else(|| Arc::new(NodePool::new(id.clone())), Arc::clone);
                (id.clone(), pool)
            })
            .collect();
        Self {
            epoch: info.epoch(),
            ring: info.ring(),
            pools,
        }
    }

    pub fn epoch(&self) -> i64 {
        self.epoch
    }

    /// The pool of a member of this view.
    pub fn pool(&self, id: &NodeId) -> Option<&Arc<NodePool>> {
        self.pools.get(id)
    }

    /// Try one client command on the node, or nodes, that own its keys
    /// under this view.
    async fn attempt(&self, command: &Command) -> Attempt {
        let key = match command {
            Command::Get { key }
            | Command::Set { key, .. }
            | Command::Push { key, .. }
            | Command::Llen { key }
            | Command::Lrange { key, .. } => key,
            Command::Exists { keys } => return self.exists(keys).await,
        };
        let Some(pool) = self.owner(key) else {
            return Attempt::Answer(unavailable());
        };
        match pool.request(command.clone().into_args()).await {
            Ok(reply) => read_reply(reply),
            Err(failure) => Attempt::Failed(pool.addr().clone(), failure),
        }
    }

    /// EXISTS: ask each owner about its own keys, one owner after another, and
    /// add up the answers (S7). A repeated key stays repeated, so it counts
    /// each time. A refusal by any owner ends this try: the whole EXISTS is
    /// redone under the next view, never patched (D11d).
    async fn exists(&self, keys: &[Bytes]) -> Attempt {
        let mut by_owner: Vec<(&Arc<NodePool>, Vec<Bytes>)> = Vec::new();
        for key in keys {
            let Some(pool) = self.owner(key) else {
                return Attempt::Answer(unavailable());
            };
            match by_owner.iter_mut().find(|(p, _)| Arc::ptr_eq(p, pool)) {
                Some((_, owned)) => owned.push(key.clone()),
                None => by_owner.push((pool, vec![key.clone()])),
            }
        }
        let mut total: i64 = 0;
        for (pool, owned) in by_owner {
            let asked = owned.len();
            let command = Command::Exists { keys: owned };
            let reply = match pool.request(command.into_args()).await {
                Ok(reply) => reply,
                Err(failure) => return Attempt::Failed(pool.addr().clone(), failure),
            };
            match reply {
                Frame::Integer(found) if usize::try_from(found).is_ok_and(|n| n <= asked) => {
                    total += found;
                }
                Frame::Error(_) => return read_reply(reply),
                _ => {
                    // Not logged: it could hold a client's value (D6b).
                    error!(asked, "malformed EXISTS reply from a node");
                    return Attempt::Answer(unavailable());
                }
            }
        }
        Attempt::Answer(Frame::Integer(total))
    }

    fn owner(&self, key: &[u8]) -> Option<&Arc<NodePool>> {
        self.pools.get(self.ring.owner(key)?)
    }
}

/// A node's reply: a refusal, or an answer for the client. A malformed
/// refusal is neither: the node may have applied the command before going
/// wrong, so it is never retried (G11 error, logged).
fn read_reply(reply: Frame) -> Attempt {
    match parse_moved(&reply) {
        None => Attempt::Answer(reply),
        Some(Ok(epoch)) => Attempt::Moved(epoch),
        Some(Err(malformed)) => {
            error!(%malformed, "a node sent a malformed refusal; not retrying");
            Attempt::Answer(unavailable())
        }
    }
}

fn unavailable() -> Frame {
    Frame::Error(NODE_UNAVAILABLE.into())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(10);
    /// Refuses connections at once; these tests never fetch.
    const NO_COORDINATOR: &str = "127.0.0.1:1";
    const GET_K: &[u8] = b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";

    fn ring(epoch: i64, members: &[&str]) -> RingInfo {
        RingInfo::new(epoch, 100, members.iter().map(|&m| m.into()).collect()).unwrap()
    }

    /// A fake node the test answers by hand.
    async fn fake() -> (TcpListener, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        (listener, addr)
    }

    /// Accept the connection that `GET k` arrives on.
    async fn expect_get(listener: &TcpListener) -> TcpStream {
        let accepted = timeout(LIMIT, listener.accept()).await;
        let mut conn = accepted.expect("no request").unwrap().0;
        let mut got = vec![0; GET_K.len()];
        timeout(LIMIT, conn.read_exact(&mut got))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, GET_K);
        conn
    }

    fn get(router: &Arc<Router>) -> tokio::task::JoinHandle<Frame> {
        let router = Arc::clone(router);
        tokio::spawn(async move {
            let key = Bytes::from_static(b"k");
            router.execute(Command::Get { key }).await
        })
    }

    #[test]
    fn only_a_newer_ring_is_installed_r13() {
        let router = Router::new(NO_COORDINATOR, &ring(2, &["127.0.0.1:7001"]));
        assert!(!router.install(&ring(2, &["127.0.0.1:7002"])));
        assert!(!router.install(&ring(1, &["127.0.0.1:7002"])));
        assert_eq!(router.epoch(), 2);
        assert!(router.view().pool(&"127.0.0.1:7001".into()).is_some());
        // Newer by any amount, even skipping epochs.
        assert!(router.install(&ring(5, &["127.0.0.1:7002"])));
        assert_eq!(router.epoch(), 5);
        assert!(router.view().pool(&"127.0.0.1:7001".into()).is_none());
    }

    #[test]
    fn members_that_stay_keep_their_pools() {
        let (a, b, c) = (
            NodeId::from("127.0.0.1:7001"),
            NodeId::from("127.0.0.1:7002"),
            NodeId::from("127.0.0.1:7003"),
        );
        let router = Router::new(NO_COORDINATOR, &ring(1, &[&a, &b]));
        let old = router.view();
        assert!(router.install(&ring(2, &[&b, &c])));
        let new = router.view();
        assert!(Arc::ptr_eq(old.pool(&b).unwrap(), new.pool(&b).unwrap()));
        assert!(new.pool(&c).is_some());
        assert!(new.pool(&a).is_none());
        // The old view is whole until its last user lets go.
        assert_eq!(old.epoch(), 1);
        assert!(old.pool(&a).is_some());
    }

    #[tokio::test]
    async fn a_request_finishes_on_its_view_and_the_removed_pool_goes_after_it_d8b() {
        let (node_a, a) = fake().await;
        let (node_b, b) = fake().await;
        let router = Arc::new(Router::new(NO_COORDINATOR, &ring(1, &[&a])));
        let removed = Arc::downgrade(router.view().pool(&a.as_str().into()).unwrap());

        let in_flight = get(&router);
        let mut conn_a = expect_get(&node_a).await;
        // The swap happens while the request waits on A.
        assert!(router.install(&ring(2, &[&b])));
        assert!(
            removed.upgrade().is_some(),
            "dropped under a running request"
        );

        // A new request uses the new view.
        let next = get(&router);
        let mut conn_b = expect_get(&node_b).await;
        conn_b.write_all(b"$1\r\nb\r\n").await.unwrap();
        assert_eq!(
            timeout(LIMIT, next).await.unwrap().unwrap(),
            Frame::Bulk("b".into())
        );

        // The old one still gets A's reply.
        conn_a.write_all(b"$1\r\na\r\n").await.unwrap();
        let reply = timeout(LIMIT, in_flight).await.unwrap().unwrap();
        assert_eq!(reply, Frame::Bulk("a".into()));
        assert!(
            removed.upgrade().is_none(),
            "the removed pool outlived its view"
        );
    }
}

/// Refusals, connection failures and catching up (M3 steps 23-24, D11, R11,
/// R13, Q12), against scripted nodes and a scripted coordinator.
#[cfg(test)]
mod retry_tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::net::tcp::OwnedReadHalf;
    use tokio::time::{Instant, timeout};

    use super::*;

    const LIMIT: Duration = Duration::from_secs(10);

    /// A server that answers its n-th request (counted over all its
    /// connections) with `replies[n]`, or the last reply once they run out;
    /// with no replies it never answers. An empty reply ([`CLOSE`]) closes
    /// the connection instead; otherwise it never closes one.
    struct Scripted {
        addr: String,
        seen: Arc<Mutex<Vec<Vec<String>>>>,
    }

    impl Scripted {
        async fn start(replies: Vec<Vec<u8>>) -> Self {
            Self::start_slow(replies, Duration::ZERO).await
        }

        /// The same, waiting `delay` before each reply.
        async fn start_slow(replies: Vec<Vec<u8>>, delay: Duration) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let seen: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
            let (log, replies) = (Arc::clone(&seen), Arc::new(replies));
            tokio::spawn(async move {
                loop {
                    let (conn, _) = listener.accept().await.unwrap();
                    let (log, replies) = (Arc::clone(&log), Arc::clone(&replies));
                    tokio::spawn(async move {
                        let (read, mut write) = conn.into_split();
                        let mut read = BufReader::new(read);
                        while let Some(command) = read_command(&mut read).await {
                            let n = {
                                let mut log = log.lock().unwrap();
                                log.push(command);
                                log.len() - 1
                            };
                            let Some(reply) = replies.get(n).or(replies.last()) else {
                                continue;
                            };
                            if reply.is_empty() {
                                return;
                            }
                            tokio::time::sleep(delay).await;
                            if write.write_all(reply).await.is_err() {
                                return;
                            }
                        }
                        // Kept open until the peer goes.
                        drop(write);
                    });
                }
            });
            Self { addr, seen }
        }

        fn seen(&self) -> Vec<Vec<String>> {
            self.seen.lock().unwrap().clone()
        }

        fn count(&self) -> usize {
            self.seen.lock().unwrap().len()
        }
    }

    /// One RESP command, as strings; `None` at the end of the connection.
    async fn read_command(read: &mut BufReader<OwnedReadHalf>) -> Option<Vec<String>> {
        let mut line = String::new();
        read.read_line(&mut line).await.ok()?;
        let count: usize = line.trim_end().strip_prefix('*')?.parse().ok()?;
        let mut args = Vec::new();
        for _ in 0..count {
            line.clear();
            read.read_line(&mut line).await.ok()?;
            let len: usize = line.trim_end().strip_prefix('$')?.parse().ok()?;
            let mut arg = vec![0; len + 2];
            read.read_exact(&mut arg).await.ok()?;
            arg.truncate(len);
            args.push(String::from_utf8(arg).ok()?);
        }
        Some(args)
    }

    /// Read the request, then close without a reply.
    const CLOSE: &str = "";
    /// Nothing listens here: connecting is refused at once.
    const REFUSING: &str = "127.0.0.1:1";

    fn raw(text: &str) -> Vec<u8> {
        text.as_bytes().to_vec()
    }

    fn ring(epoch: i64, members: &[&Scripted]) -> RingInfo {
        let ids = members.iter().map(|m| m.addr.as_str().into()).collect();
        RingInfo::new(epoch, 100, ids).unwrap()
    }

    /// The ring as the coordinator sends it.
    fn ring_reply(epoch: i64, members: &[&Scripted]) -> Vec<u8> {
        let mut ids: Vec<&str> = members.iter().map(|m| m.addr.as_str()).collect();
        ids.sort_unstable();
        let mut out = format!("*3\r\n:{epoch}\r\n:100\r\n*{}\r\n", ids.len());
        for id in ids {
            out.push_str(&format!("${}\r\n{id}\r\n", id.len()));
        }
        out.into_bytes()
    }

    /// The full budget: these tests must never run out of it, even on a
    /// loaded machine.
    fn router(coordinator: &Scripted, ring: &RingInfo) -> Router {
        Router::new(&coordinator.addr, ring)
    }

    const SHORT_BUDGET: Duration = Duration::from_millis(500);

    fn command(args: &[&str]) -> Command {
        let args: Vec<Bytes> = args
            .iter()
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect();
        mrc_common::command::parse(&args).unwrap()
    }

    async fn run(router: &Router, args: &[&str]) -> Frame {
        timeout(LIMIT, router.execute(command(args)))
            .await
            .expect("no answer")
    }

    fn strings(args: &[&str]) -> Vec<String> {
        args.iter().map(|a| (*a).to_owned()).collect()
    }

    fn g11() -> Frame {
        Frame::Error(NODE_UNAVAILABLE.into())
    }

    #[tokio::test]
    async fn a_refused_push_is_applied_once_on_its_new_owner_d11b() {
        let a = Scripted::start(vec![raw("-MRCMOVED 2\r\n")]).await;
        let b = Scripted::start(vec![raw(":1\r\n")]).await;
        let coordinator = Scripted::start(vec![ring_reply(2, &[&b])]).await;
        let router = router(&coordinator, &ring(1, &[&a]));
        assert_eq!(run(&router, &["RPUSH", "k", "x"]).await, Frame::Integer(1));
        let push = strings(&["RPUSH", "k", "x"]);
        assert_eq!(a.seen(), vec![push.clone()]);
        assert_eq!(b.seen(), vec![push]);
        assert_eq!((coordinator.count(), router.epoch()), (1, 2));
    }

    #[tokio::test]
    async fn a_fetched_ring_not_newer_is_fetched_again_after_a_backoff_d11b() {
        let a = Scripted::start(vec![raw("-MRCMOVED 2\r\n")]).await;
        let b = Scripted::start(vec![raw("+OK\r\n")]).await;
        let coordinator = Scripted::start(vec![
            ring_reply(1, &[&a]),
            ring_reply(1, &[&a]),
            ring_reply(2, &[&b]),
        ])
        .await;
        let router = router(&coordinator, &ring(1, &[&a]));
        assert_eq!(
            run(&router, &["SET", "k", "v"]).await,
            Frame::Simple("OK".into())
        );
        // Fetched until newer; the node was not asked again meanwhile.
        assert_eq!((coordinator.count(), a.count(), b.count()), (3, 1, 1));
    }

    #[tokio::test]
    async fn a_ring_newer_than_the_view_but_older_than_the_node_is_tried_at_once_r13() {
        let a = Scripted::start(vec![raw("-MRCMOVED 3\r\n")]).await;
        let b = Scripted::start(vec![raw("$1\r\nv\r\n")]).await;
        let coordinator = Scripted::start(vec![ring_reply(2, &[&b])]).await;
        let router = router(&coordinator, &ring(1, &[&a]));
        assert_eq!(run(&router, &["GET", "k"]).await, Frame::Bulk("v".into()));
        assert_eq!((coordinator.count(), router.epoch()), (1, 2));
    }

    #[tokio::test]
    async fn a_node_not_newer_than_the_view_is_asked_again_without_a_fetch_d11b() {
        // Equal (a bug, logged) and older (a node behind).
        for refusal in ["-MRCMOVED 2\r\n", "-MRCMOVED 1\r\n"] {
            let a = Scripted::start(vec![raw(refusal), raw("$1\r\nv\r\n")]).await;
            let coordinator = Scripted::start(vec![]).await;
            let router = router(&coordinator, &ring(2, &[&a]));
            assert_eq!(run(&router, &["GET", "k"]).await, Frame::Bulk("v".into()));
            assert_eq!((a.count(), coordinator.count()), (2, 0), "{refusal}");
        }
    }

    #[tokio::test]
    async fn a_malformed_refusal_is_never_retried() {
        for refusal in ["-MRCMOVED x\r\n", "-MRCMOVED\r\n", "-MRCMOVED -1\r\n"] {
            let a = Scripted::start(vec![raw(refusal)]).await;
            let coordinator = Scripted::start(vec![]).await;
            let router = router(&coordinator, &ring(1, &[&a]));
            assert_eq!(run(&router, &["LPUSH", "k", "x"]).await, g11(), "{refusal}");
            assert_eq!((a.count(), coordinator.count()), (1, 0), "{refusal}");
        }
    }

    #[tokio::test]
    async fn other_errors_go_to_the_client_untouched() {
        let wrongtype = "WRONGTYPE Operation against a key holding the wrong kind of value";
        let a = Scripted::start(vec![raw(&format!("-{wrongtype}\r\n"))]).await;
        let coordinator = Scripted::start(vec![]).await;
        let router = router(&coordinator, &ring(1, &[&a]));
        assert_eq!(
            run(&router, &["LLEN", "k"]).await,
            Frame::Error(wrongtype.into())
        );
        assert_eq!((a.count(), coordinator.count()), (1, 0));
    }

    #[tokio::test]
    async fn the_budget_ends_in_the_g11_error_d11c() {
        let behind = Scripted::start(vec![raw("-MRCMOVED 1\r\n")]).await;
        let ahead = Scripted::start(vec![raw("-MRCMOVED 2\r\n")]).await;
        // A node that never catches up; a coordinator that never has a newer
        // ring; one that never answers.
        let cases = [
            (&behind, Scripted::start(vec![]).await),
            (
                &ahead,
                Scripted::start(vec![ring_reply(1, &[&ahead])]).await,
            ),
            (&ahead, Scripted::start(vec![]).await),
        ];
        for (node, coordinator) in cases {
            let router = Router::with_budget(&coordinator.addr, &ring(1, &[node]), SHORT_BUDGET);
            let started = Instant::now();
            assert_eq!(run(&router, &["GET", "k"]).await, g11());
            let took = started.elapsed();
            // Ends at the budget, give or take the last request on a busy
            // machine.
            assert!(took >= SHORT_BUDGET && took < LIMIT / 2, "{took:?}");
        }
        // Spaced by the backoff, never a spin. (How many tries fit in the
        // budget depends on the machine's load, so no lower bound.)
        assert!(behind.count() <= 100, "{}", behind.count());
    }

    #[tokio::test]
    async fn exists_refused_part_way_is_redone_whole_d11d() {
        let a = Scripted::start(vec![raw(":1\r\n")]).await;
        let b = Scripted::start(vec![raw("-MRCMOVED 2\r\n")]).await;
        let c = Scripted::start(vec![raw(":2\r\n")]).await;
        let coordinator = Scripted::start(vec![ring_reply(2, &[&c])]).await;
        let first = ring(1, &[&a, &b]);
        let owners = first.ring();
        let key_on = |node: &Scripted| {
            (0..)
                .map(|i| format!("k{i}"))
                .find(|key| **owners.owner(key.as_bytes()).unwrap() == *node.addr)
                .unwrap()
        };
        let (on_a, on_b) = (key_on(&a), key_on(&b));
        let router = router(&coordinator, &first);
        assert_eq!(
            run(&router, &["EXISTS", &on_a, &on_b]).await,
            Frame::Integer(2)
        );
        // One request for all of it on the new view; nothing added from A's 1.
        assert_eq!(c.seen(), vec![strings(&["EXISTS", &on_a, &on_b])]);
    }

    /// A ring whose members are given by address.
    fn ring_of(epoch: i64, members: &[&str]) -> RingInfo {
        RingInfo::new(epoch, 100, members.iter().map(|&m| m.into()).collect()).unwrap()
    }

    #[tokio::test]
    async fn a_push_never_sent_is_retried_on_the_ring_fetched_after_q9() {
        let b = Scripted::start(vec![raw(":1\r\n")]).await;
        let coordinator = Scripted::start(vec![ring_reply(2, &[&b])]).await;
        let router = router(&coordinator, &ring_of(1, &[REFUSING]));
        assert_eq!(run(&router, &["RPUSH", "k", "x"]).await, Frame::Integer(1));
        assert_eq!(b.seen(), vec![strings(&["RPUSH", "k", "x"])]);
        assert_eq!((coordinator.count(), router.epoch()), (1, 2));
    }

    #[tokio::test]
    async fn a_node_never_reached_and_still_a_member_runs_out_of_budget() {
        // The coordinator always says the unreachable node is still there.
        let ring = format!(
            "*3\r\n:1\r\n:100\r\n*1\r\n${}\r\n{REFUSING}\r\n",
            REFUSING.len()
        );
        let coordinator = Scripted::start(vec![raw(&ring)]).await;
        let router = Router::with_budget(&coordinator.addr, &ring_of(1, &[REFUSING]), SHORT_BUDGET);
        let started = Instant::now();
        assert_eq!(run(&router, &["SET", "k", "v"]).await, g11());
        assert!(started.elapsed() >= SHORT_BUDGET);
        // Spaced by the backoff, never a spin. (How many fetches fit in the
        // budget depends on the machine's load; that a failure leads to a
        // fetch is shown by the Q9 test.)
        assert!(coordinator.count() <= 100, "{}", coordinator.count());
    }

    #[tokio::test]
    async fn a_push_lost_by_a_removed_node_is_retried_once_q12() {
        let a = Scripted::start(vec![raw(CLOSE)]).await;
        let b = Scripted::start(vec![raw(":1\r\n")]).await;
        let coordinator = Scripted::start(vec![ring_reply(2, &[&b])]).await;
        let router = router(&coordinator, &ring(1, &[&a]));
        assert_eq!(run(&router, &["LPUSH", "k", "x"]).await, Frame::Integer(1));
        let push = strings(&["LPUSH", "k", "x"]);
        assert_eq!((a.seen(), b.seen()), (vec![push.clone()], vec![push]));
    }

    #[tokio::test]
    async fn a_write_lost_by_a_member_is_not_retried_d11e() {
        for write in [&["SET", "k", "v"][..], &["RPUSH", "k", "x"]] {
            let a = Scripted::start(vec![raw(CLOSE), raw("+OK\r\n")]).await;
            let coordinator = Scripted::start(vec![ring_reply(1, &[&a])]).await;
            let router = router(&coordinator, &ring(1, &[&a]));
            assert_eq!(run(&router, write).await, g11(), "{write:?}");
            // Asked the coordinator, and did not try again.
            assert_eq!((a.count(), coordinator.count()), (1, 1), "{write:?}");
        }
    }

    #[tokio::test]
    async fn a_read_lost_by_a_member_is_retried_d11a() {
        let a = Scripted::start(vec![raw(CLOSE), raw("$1\r\nv\r\n")]).await;
        let coordinator = Scripted::start(vec![ring_reply(1, &[&a])]).await;
        let router = router(&coordinator, &ring(1, &[&a]));
        assert_eq!(run(&router, &["GET", "k"]).await, Frame::Bulk("v".into()));
        assert_eq!((a.count(), coordinator.count()), (2, 1));
    }

    #[tokio::test]
    async fn a_node_over_its_cap_is_retried_even_for_a_push_m3_g11() {
        let over_cap = format!("-{}\r\n", mrc_common::server::OVER_CAP);
        let a = Scripted::start(vec![raw(&over_cap), raw(":1\r\n")]).await;
        let coordinator = Scripted::start(vec![ring_reply(1, &[&a])]).await;
        let router = router(&coordinator, &ring(1, &[&a]));
        assert_eq!(run(&router, &["RPUSH", "k", "x"]).await, Frame::Integer(1));
        assert_eq!((a.count(), coordinator.count()), (2, 1));
    }

    #[tokio::test]
    async fn exists_with_a_lost_part_is_redone_whole() {
        let a = Scripted::start(vec![raw(":1\r\n")]).await;
        let b = Scripted::start(vec![raw(CLOSE)]).await;
        let c = Scripted::start(vec![raw(":2\r\n")]).await;
        let coordinator = Scripted::start(vec![ring_reply(2, &[&c])]).await;
        let first = ring(1, &[&a, &b]);
        let owners = first.ring();
        let key_on = |node: &Scripted| {
            (0..)
                .map(|i| format!("k{i}"))
                .find(|key| **owners.owner(key.as_bytes()).unwrap() == *node.addr)
                .unwrap()
        };
        let (on_a, on_b) = (key_on(&a), key_on(&b));
        let router = router(&coordinator, &first);
        assert_eq!(
            run(&router, &["EXISTS", &on_a, &on_b]).await,
            Frame::Integer(2)
        );
        assert_eq!(c.seen(), vec![strings(&["EXISTS", &on_a, &on_b])]);
    }

    #[tokio::test]
    async fn the_budget_starts_at_the_first_refusal_not_at_arrival_r7() {
        // The refusal comes after longer than the whole budget (a parked
        // request, or a paused router); the retry still gets its budget,
        // which is long enough for a fetch and a retry on a loaded machine.
        let budget = Duration::from_secs(2);
        let a = Scripted::start_slow(
            vec![raw("-MRCMOVED 2\r\n")],
            budget + Duration::from_secs(1),
        )
        .await;
        let b = Scripted::start(vec![raw(":1\r\n")]).await;
        let coordinator = Scripted::start(vec![ring_reply(2, &[&b])]).await;
        let router = Router::with_budget(&coordinator.addr, &ring(1, &[&a]), budget);
        assert_eq!(run(&router, &["RPUSH", "k", "x"]).await, Frame::Integer(1));
        assert_eq!((a.count(), b.count()), (1, 1));
    }
}
