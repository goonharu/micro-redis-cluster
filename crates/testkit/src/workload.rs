//! A client workload with its own checker (D7d: the in-process tests' lighter
//! check of what mrc-check judges): clients write and read through routers
//! while the test changes the cluster, then every router reads every key
//! once more.
//!
//! Each key has one writer, which runs one command at a time, so what the
//! key must hold at the end is known exactly: the last acknowledged SET, and
//! every acknowledged push, once each, in order. Reads during the run may be
//! slightly stale (linearizability is not required), so only their
//! errors count. Any error reply, broken connection or timeout seen by a
//! client is a failure, as in mrc-check.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use mrc_common::client::Client;
use mrc_common::resp::Frame;
use tokio::task::JoinHandle;
use tokio::time::timeout;

/// mrc-check's per-command limit (S16).
const OP_LIMIT: Duration = Duration::from_secs(30);

/// Keys per client, of each kind.
const KEYS: usize = 25;

/// Clients writing through routers until [`Workload::finish`].
#[derive(Debug)]
pub struct Workload {
    routers: Vec<SocketAddr>,
    stop: Arc<AtomicBool>,
    clients: Vec<JoinHandle<Writer>>,
}

/// What the workload saw.
#[derive(Debug, Default)]
pub struct Report {
    /// Commands answered during the run.
    pub ops: u64,
    /// Every failure: a client-visible error, a lost or doubled write.
    pub failures: Vec<String>,
}

impl Report {
    /// Fail the test, listing every failure, unless there were none.
    pub fn assert_clean(&self) {
        assert!(
            self.failures.is_empty(),
            "{} failures:\n{}",
            self.failures.len(),
            self.failures.join("\n")
        );
    }
}

/// One client: what it got acknowledged, and what went wrong.
#[derive(Debug)]
struct Writer {
    id: usize,
    /// The last acknowledged value of each string key.
    strings: Vec<Option<String>>,
    /// Every acknowledged push of each list key, in order.
    lists: Vec<Vec<String>>,
    ops: u64,
    failures: Vec<String>,
}

impl Writer {
    fn string_key(&self, j: usize) -> String {
        format!("w{}s{j}", self.id)
    }

    fn list_key(&self, j: usize) -> String {
        format!("w{}l{j}", self.id)
    }
}

impl Workload {
    /// Start `clients` clients, spread over `routers`.
    pub fn start(routers: &[SocketAddr], clients: usize) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let clients = (0..clients)
            .map(|id| {
                let router = routers[id % routers.len()];
                tokio::spawn(run(id, router, Arc::clone(&stop)))
            })
            .collect();
        Self {
            routers: routers.to_vec(),
            stop,
            clients,
        }
    }

    /// Stop the clients, then check every key: [`Workload::stop`], then
    /// [`Stopped::check`].
    pub async fn finish(self) -> Report {
        self.stop().await.check().await
    }

    /// Stop the clients, each after its command in flight.
    pub async fn stop(self) -> Stopped {
        self.stop.store(true, Ordering::SeqCst);
        let mut writers = Vec::new();
        for client in self.clients {
            writers.push(client.await.unwrap());
        }
        Stopped {
            routers: self.routers,
            writers,
        }
    }
}

/// A workload whose clients have stopped.
#[derive(Debug)]
pub struct Stopped {
    routers: Vec<SocketAddr>,
    writers: Vec<Writer>,
}

impl Stopped {
    /// Read every key through every router (as mrc-check's final reads,
    /// S20) and check it against what was acknowledged.
    pub async fn check(self) -> Report {
        let mut report = Report::default();
        for writer in &self.writers {
            report.ops += writer.ops;
            report.failures.extend(writer.failures.iter().cloned());
        }
        let writers = &self.writers;
        for router in &self.routers {
            let mut c = Client::connect(*router).await.unwrap();
            for writer in writers {
                for j in 0..KEYS {
                    let key = writer.string_key(j);
                    let expected = writer.strings[j]
                        .as_ref()
                        .map_or(Frame::NullBulk, |v| Frame::Bulk(Bytes::from(v.clone())));
                    let got = command(&mut c, &["GET", &key]).await;
                    if got.as_ref() != Ok(&expected) {
                        report.failures.push(format!(
                            "final GET {key} via {router}: {got:?}, expected {expected:?}"
                        ));
                    }
                    let key = writer.list_key(j);
                    let expected = Frame::Array(
                        writer.lists[j]
                            .iter()
                            .map(|v| Frame::Bulk(Bytes::from(v.clone())))
                            .collect(),
                    );
                    let got = command(&mut c, &["LRANGE", &key, "0", "-1"]).await;
                    if got.as_ref() != Ok(&expected) {
                        report.failures.push(format!(
                            "final LRANGE {key} via {router}: {got:?}, expected {expected:?}"
                        ));
                    }
                }
            }
        }
        report
    }
}

/// One client's loop: a SET, a push, and a read of each kind, key after key.
async fn run(id: usize, router: SocketAddr, stop: Arc<AtomicBool>) -> Writer {
    let mut writer = Writer {
        id,
        strings: vec![None; KEYS],
        lists: vec![Vec::new(); KEYS],
        ops: 0,
        failures: Vec::new(),
    };
    let mut c = Client::connect(router).await.unwrap();
    let mut n: u64 = 0;
    while !stop.load(Ordering::SeqCst) {
        let j = usize::try_from(n).unwrap() % KEYS;
        let value = format!("{id}-{n}");
        let (s, l) = (writer.string_key(j), writer.list_key(j));
        let (args, check): (Vec<&str>, Check) = match n % 4 {
            0 => (vec!["SET", &s, &value], Check::Set),
            1 => (vec!["RPUSH", &l, &value], Check::Push),
            2 => (vec!["GET", &s], Check::Read),
            _ => (vec!["EXISTS", &s, &l, &s], Check::Read),
        };
        n += 1;
        let reply = match command(&mut c, &args).await {
            Ok(reply) => reply,
            Err(err) => {
                writer
                    .failures
                    .push(format!("{} {}: {err}", args[0], args[1]));
                // A new connection, to go on checking.
                c = Client::connect(router).await.unwrap();
                continue;
            }
        };
        writer.ops += 1;
        match (check, reply) {
            (_, Frame::Error(text)) => {
                let text = String::from_utf8_lossy(&text);
                writer
                    .failures
                    .push(format!("{} {}: -{text}", args[0], args[1]));
            }
            (Check::Set, Frame::Simple(text)) if text == "OK" => writer.strings[j] = Some(value),
            (Check::Push, Frame::Integer(len))
                if usize::try_from(len).ok() == Some(writer.lists[j].len() + 1) =>
            {
                writer.lists[j].push(value);
            }
            (Check::Set | Check::Push, other) => {
                writer.failures.push(format!(
                    "{} {}: {other:?} (pushed so far: {})",
                    args[0],
                    args[1],
                    writer.lists[j].len()
                ));
            }
            (Check::Read, _) => {}
        }
        tokio::task::yield_now().await;
    }
    writer
}

#[derive(Debug, Clone, Copy)]
enum Check {
    Set,
    Push,
    Read,
}

/// One command, within mrc-check's limit; `Err` for a broken connection or
/// a timeout.
async fn command(c: &mut Client, args: &[&str]) -> Result<Frame, String> {
    let args: Vec<Bytes> = args
        .iter()
        .map(|a| Bytes::copy_from_slice(a.as_bytes()))
        .collect();
    match timeout(OP_LIMIT, c.command(args)).await {
        Ok(Ok(reply)) => Ok(reply),
        Ok(Err(err)) => Err(format!("connection failed: {err}")),
        Err(_) => Err("timed out".into()),
    }
}
