//! A whole cluster in the test's own process (D7b): a coordinator, nodes and
//! routers as tasks on OS-picked ports.

use std::net::SocketAddr;

use mrc_common::client::Client;
use mrc_common::logging::role_span;
use mrc_common::ring::Ring;
use mrc_common::ring_info::RingInfo;
use mrc_common::server::ServerConfig;
use mrc_common::session::Role;
use mrc_router::routing::Router;
use mrc_router::startup::fetch_ring;
use tokio::net::TcpListener;
use tracing::Instrument;

use crate::LIMIT;
use crate::proxy::Proxy;

const VNODES: u32 = 100;

/// A storage node behind a proxy.
#[derive(Debug)]
pub struct Node {
    /// The node itself, past the proxy: what a test looks inside with.
    pub addr: SocketAddr,
    /// What routers connect to. Its address is the node's ID.
    pub proxy: Proxy,
}

impl Node {
    /// The node's ID in the ring.
    pub fn id(&self) -> String {
        self.proxy.addr().to_string()
    }
}

/// A running cluster. It stops with the test's runtime.
#[derive(Debug)]
pub struct Cluster {
    pub coordinator: SocketAddr,
    pub nodes: Vec<Node>,
    pub routers: Vec<SocketAddr>,
    ring: Ring,
}

impl Cluster {
    /// Start a cluster whose ring holds all the nodes, at epoch 1. Every
    /// process is ready when this returns.
    pub async fn start(nodes: usize, routers: usize) -> Self {
        let mut started = Vec::new();
        for _ in 0..nodes {
            started.push(start_node().await);
        }
        let members = started.iter().map(|node| node.id().into()).collect();
        let info = RingInfo::new(1, VNODES, members).unwrap();
        let ring = info.ring();
        let coordinator = start_coordinator(info).await;
        // Published only once every node has the first ring (D8); routers
        // would wait for it too, but a cluster may have none.
        fetch_ring(&coordinator.to_string(), LIMIT).await.unwrap();
        let mut started_routers = Vec::new();
        for _ in 0..routers {
            started_routers.push(start_router(coordinator).await);
        }
        Self {
            coordinator,
            nodes: started,
            routers: started_routers,
            ring,
        }
    }

    /// A new client connected to router number `router`.
    pub async fn client(&self, router: usize) -> Client {
        Client::connect(self.routers[router]).await.unwrap()
    }

    /// A new client connected straight to node number `node`, past its proxy.
    pub async fn node_client(&self, node: usize) -> Client {
        Client::connect(self.nodes[node].addr).await.unwrap()
    }

    /// Which node owns `key`.
    pub fn owner(&self, key: &str) -> usize {
        let id = self.ring.owner(key.as_bytes()).unwrap();
        self.nodes.iter().position(|n| n.id() == **id).unwrap()
    }

    /// Keys owned by node number `node`, without end.
    pub fn keys_on(&self, node: usize) -> impl Iterator<Item = String> + '_ {
        (0..)
            .map(|i| format!("k{i}"))
            .filter(move |key| self.owner(key) == node)
    }
}

async fn listen() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

/// Start a fresh, empty node behind its proxy, in no ring: one to add.
pub async fn start_node() -> Node {
    let (listener, addr) = listen().await;
    let proxy = Proxy::start(addr).await;
    let id = proxy.addr().to_string();
    let span = role_span(Role::Node, &id);
    tokio::spawn(
        async move { mrc_node::server::run(listener, &id, ServerConfig::default()).await }
            .instrument(span),
    );
    Node { addr, proxy }
}

async fn start_coordinator(ring: RingInfo) -> SocketAddr {
    let (listener, addr) = listen().await;
    let id = addr.to_string();
    let span = role_span(Role::Coordinator, &id);
    tokio::spawn(
        async move {
            let config = ServerConfig::default();
            if let Err(err) = mrc_coordinator::server::run(listener, &id, ring, config).await {
                panic!("the coordinator gave up: {err}");
            }
        }
        .instrument(span),
    );
    addr
}

/// Start a router the way the binary does: fetch the ring, then listen.
async fn start_router(coordinator: SocketAddr) -> SocketAddr {
    let ring = fetch_ring(&coordinator.to_string(), LIMIT).await.unwrap();
    let (listener, addr) = listen().await;
    let id = addr.to_string();
    let span = role_span(Role::Router, &id);
    tokio::spawn(
        async move {
            let router = Router::new(&coordinator.to_string(), &ring);
            mrc_router::server::run(listener, &id, router, ServerConfig::default()).await;
        }
        .instrument(span),
    );
    addr
}
