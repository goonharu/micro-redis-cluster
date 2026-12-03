//! Sending each command to the node that owns its key, under the router's
//! current view of the ring (D8b, MIGRATION.md section 6).

use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};

use bytes::Bytes;
use mrc_common::command::Command;
use mrc_common::resp::Frame;
use mrc_common::ring::{NodeId, Ring};
use mrc_common::ring_info::RingInfo;
use tracing::error;

use crate::fetch::{Fetcher, Ticket};
use crate::pool::NodePool;

/// What a client sees when a command's node cannot answer (M1 G11).
pub const NODE_UNAVAILABLE: &str = "ERR internal error: storage node unavailable";

/// The router: its current view, swapped whole when a newer ring arrives,
/// and the fetches that bring one (D8b).
#[derive(Debug)]
pub struct Router {
    views: Arc<Views>,
    fetcher: Fetcher,
}

impl Router {
    /// A router starting from `info`, catching up from the coordinator at
    /// `coordinator`.
    pub fn new(coordinator: &str, info: &RingInfo) -> Self {
        let views = Arc::new(Views::new(info));
        Self {
            fetcher: Fetcher::new(coordinator, Arc::clone(&views)),
            views,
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

    /// Run one client command under the current view.
    pub async fn execute(&self, command: Command) -> Frame {
        self.view().execute(command).await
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

    /// Run one client command on the node, or nodes, that own its keys.
    pub async fn execute(&self, command: Command) -> Frame {
        let key = match &command {
            Command::Get { key }
            | Command::Set { key, .. }
            | Command::Push { key, .. }
            | Command::Llen { key }
            | Command::Lrange { key, .. } => key,
            Command::Exists { keys } => return self.exists(keys).await,
        };
        match self.owner(key) {
            Some(pool) => match pool.request(command.into_args()).await {
                Ok(reply) => reply,
                Err(_) => unavailable(),
            },
            None => unavailable(),
        }
    }

    /// EXISTS: ask each owner about its own keys, one owner after another, and
    /// add up the answers (S7). A repeated key stays repeated, so it counts
    /// each time.
    async fn exists(&self, keys: &[Bytes]) -> Frame {
        let mut by_owner: Vec<(&Arc<NodePool>, Vec<Bytes>)> = Vec::new();
        for key in keys {
            let Some(pool) = self.owner(key) else {
                return unavailable();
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
            match pool.request(command.into_args()).await {
                Ok(Frame::Integer(found)) if usize::try_from(found).is_ok_and(|n| n <= asked) => {
                    total += found;
                }
                Ok(Frame::Error(text)) => return Frame::Error(text),
                Ok(_) => {
                    // Not logged: it could hold a client's value (D6b).
                    error!(asked, "malformed EXISTS reply from a node");
                    return unavailable();
                }
                Err(_) => return unavailable(),
            }
        }
        Frame::Integer(total)
    }

    fn owner(&self, key: &[u8]) -> Option<&Arc<NodePool>> {
        self.pools.get(self.ring.owner(key)?)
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
