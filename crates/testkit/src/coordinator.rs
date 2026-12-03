//! A fake coordinator whose `MRC.RING` reply the test sets (M3-G12): it lets
//! router tests publish a ring, or a reply no real coordinator would send,
//! exactly when they choose. It speaks the real session rules (D3).

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use mrc_common::connection::{self, Request};
use mrc_common::resp::Frame;
use mrc_common::ring_info::RingInfo;
use mrc_common::session::{Internal, Role};
use tokio::net::TcpListener;

/// A running fake coordinator. It stops with the test's runtime.
#[derive(Debug)]
pub struct FakeCoordinator {
    addr: SocketAddr,
    reply: Arc<Mutex<Frame>>,
    fetches: Arc<AtomicUsize>,
}

impl FakeCoordinator {
    /// Start one that publishes `ring`.
    pub async fn start(ring: &RingInfo) -> Self {
        crate::init_logs();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let coordinator = Self {
            addr: listener.local_addr().unwrap(),
            reply: Arc::new(Mutex::new(ring.to_frame())),
            fetches: Arc::default(),
        };
        let (reply, fetches) = (
            Arc::clone(&coordinator.reply),
            Arc::clone(&coordinator.fetches),
        );
        tokio::spawn(async move {
            let ids = AtomicU64::new(0);
            while let Ok((stream, _)) = listener.accept().await {
                let id = ids.fetch_add(1, Ordering::Relaxed);
                let (reply, fetches) = (Arc::clone(&reply), Arc::clone(&fetches));
                tokio::spawn(connection::serve(
                    id,
                    stream,
                    Role::Coordinator,
                    move |request| {
                        let answer = match request {
                            Request::Internal(Internal::Ring) => {
                                fetches.fetch_add(1, Ordering::SeqCst);
                                reply.lock().unwrap().clone()
                            }
                            _ => Frame::Error("ERR fake coordinator: only MRC.RING".into()),
                        };
                        async move { answer }
                    },
                ));
            }
        });
        coordinator
    }

    /// Where routers find it.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Publish `ring` from now on.
    pub fn publish(&self, ring: &RingInfo) {
        self.set_reply(ring.to_frame());
    }

    /// Answer `MRC.RING` with `reply` from now on, whatever it is.
    pub fn set_reply(&self, reply: Frame) {
        *self.reply.lock().unwrap() = reply;
    }

    /// How many `MRC.RING` requests it has answered or is answering.
    pub fn fetches(&self) -> usize {
        self.fetches.load(Ordering::SeqCst)
    }
}
