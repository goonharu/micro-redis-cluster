//! A fake storage node for the coordinator's tests: it speaks the real
//! session rules, but its answers to `MRC.SETRING` are scripted, so tests can
//! make it do what a real node never does.
// Each test file uses a different subset of these helpers.
#![allow(dead_code)]
// Allowed in test files only (Mini 2 D3h).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use mrc_common::connection::{self, Request};
use mrc_common::resp::Frame;
use mrc_common::ring_push::RingPush;
use mrc_common::session::{Internal, Role};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

/// Decides the reply to the n-th `MRC.SETRING` (counting from 0).
pub type Script = Arc<dyn Fn(usize, &RingPush) -> Frame + Send + Sync>;

/// Acknowledge every push with its own epoch, as a fresh node does.
pub fn ack() -> Script {
    Arc::new(|_, push| Frame::Integer(push.ring().epoch()))
}

/// Always reply `reply`.
pub fn always(reply: Frame) -> Script {
    Arc::new(move |_, _| reply.clone())
}

/// A running fake node. It stops with the test's runtime.
pub struct FakeNode {
    pub addr: SocketAddr,
    /// Every `MRC.SETRING` it read, in order.
    pushes: Arc<Mutex<Vec<RingPush>>>,
    /// Replies wait for a permit; closed gates hold them.
    gate: Arc<Semaphore>,
}

impl FakeNode {
    /// Start a fake node that answers at once.
    pub async fn start(script: Script) -> Self {
        Self::start_with(0, Semaphore::MAX_PERMITS, script).await
    }

    /// Start a fake node that closes its first `drop_first` connections
    /// before reading anything, and holds every reply until `permits` allow.
    pub async fn start_with(drop_first: usize, permits: usize, script: Script) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = Self {
            addr: listener.local_addr().unwrap(),
            pushes: Arc::default(),
            gate: Arc::new(Semaphore::new(permits)),
        };
        let (pushes, gate) = (Arc::clone(&node.pushes), Arc::clone(&node.gate));
        let count = Arc::new(AtomicUsize::new(0));
        tokio::spawn(async move {
            let mut dropped = 0;
            let mut id = 0;
            while let Ok((stream, _)) = listener.accept().await {
                if dropped < drop_first {
                    dropped += 1;
                    drop(stream);
                    continue;
                }
                id += 1;
                let (pushes, gate) = (Arc::clone(&pushes), Arc::clone(&gate));
                let (script, count) = (Arc::clone(&script), Arc::clone(&count));
                tokio::spawn(connection::serve(id, stream, Role::Node, move |request| {
                    let (pushes, gate) = (Arc::clone(&pushes), Arc::clone(&gate));
                    let (script, count) = (Arc::clone(&script), Arc::clone(&count));
                    async move {
                        let Request::Internal(Internal::SetRing(push)) = request else {
                            return Frame::Error("ERR fake node: only MRC.SETRING".into());
                        };
                        pushes.lock().unwrap().push(push.clone());
                        let _permit = gate.acquire().await.unwrap();
                        script(count.fetch_add(1, Ordering::SeqCst), &push)
                    }
                }));
            }
        });
        node
    }

    /// Its ID in a ring.
    pub fn id(&self) -> String {
        self.addr.to_string()
    }

    /// Let held replies go.
    pub fn release(&self) {
        self.gate.add_permits(Semaphore::MAX_PERMITS / 2);
    }

    pub fn pushes(&self) -> Vec<RingPush> {
        self.pushes.lock().unwrap().clone()
    }
}
