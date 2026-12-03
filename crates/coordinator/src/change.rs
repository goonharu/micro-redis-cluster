//! One membership change at a time (D12, MIGRATION.md section 5): validate,
//! then steps 1-7, each moving on only once every node involved has acked.
//! The change runs as its own task, so a cluster-ctl that goes away does not
//! stop it (D12c), and `MRC.RING`, `MRC.STATUS` and `MRC.INFO` keep being
//! answered throughout (D12a).
//!
//! The published ring, the running change and the last result live behind
//! one mutex, never held across an `.await`.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use bytes::Bytes;
use mrc_common::advertise;
use mrc_common::resp::Frame;
use mrc_common::ring::NodeId;
use mrc_common::ring_info::RingInfo;
use mrc_common::ring_push::{PREPARE, RingPush, SETRING};
use mrc_common::status::{Change, LastChange, Op, Outcome, Phase};
use tokio::sync::oneshot;
use tracing::{Instrument, info, warn};

use crate::copy::copy_source;
use crate::link::Links;
use crate::validate::{Plan, Refused, validate};

/// The coordinator's changing state.
#[derive(Debug)]
pub struct Changes {
    inner: Mutex<Inner>,
}

#[derive(Debug)]
struct Inner {
    /// The published ring (D10e: E+1 only from step 5).
    ring: RingInfo,
    running: Option<Running>,
    last: Option<LastChange>,
}

/// The change in progress, as `status` shows it (D12f).
#[derive(Debug)]
struct Running {
    op: Op,
    addr: NodeId,
    phase: Phase,
    stuck: Option<String>,
    sources: Vec<NodeId>,
    targets: Vec<NodeId>,
    copied: u64,
    frozen: u64,
    started: Instant,
}

impl Running {
    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

impl Changes {
    pub fn new(ring: RingInfo) -> Self {
        Self {
            inner: Mutex::new(Inner {
                ring,
                running: None,
                last: None,
            }),
        }
    }

    /// The published ring.
    pub fn ring(&self) -> RingInfo {
        self.lock().ring.clone()
    }

    /// What `status` shows: the published ring, the change in progress, the
    /// last result, and the node being changed once validated (M3-G10).
    pub fn snapshot(&self) -> (RingInfo, Option<Change>, Option<LastChange>, Option<NodeId>) {
        let inner = self.lock();
        let change = inner.running.as_ref().map(|running| Change {
            op: running.op,
            addr: running.addr.clone(),
            phase: running.phase,
            stuck: running.stuck.clone(),
            sources: running.sources.clone(),
            targets: running.targets.clone(),
            copied: running.copied,
            frozen: running.frozen,
            elapsed_ms: running.elapsed_ms(),
        });
        let changing = inner
            .running
            .as_ref()
            .filter(|running| running.phase != Phase::Validating)
            .map(|running| running.addr.clone());
        (inner.ring.clone(), change, inner.last.clone(), changing)
    }

    /// `MRC.ADDNODE` / `MRC.REMOVENODE`: run the change and answer when it has
    /// finished (`+OK`) or was refused. A second change while one runs is
    /// rejected at once (D12b); so is an address that is not `host:port`
    /// (section 10), which is not a change and is not recorded as one.
    pub async fn request(self: &Arc<Self>, op: Op, addr: &[u8]) -> Frame {
        let addr = String::from_utf8_lossy(addr).into_owned();
        {
            let mut inner = self.lock();
            if let Some(running) = &inner.running {
                return Frame::Error(
                    format!("ERR change in progress: {} {}", running.op, running.addr).into(),
                );
            }
            if advertise::parse(&addr).is_err() {
                return Refused(format!("not a valid host:port: {addr}")).to_frame();
            }
            inner.running = Some(Running {
                op,
                addr: addr.as_str().into(),
                phase: Phase::Validating,
                stuck: None,
                sources: Vec::new(),
                targets: Vec::new(),
                copied: 0,
                frozen: 0,
                started: Instant::now(),
            });
        }
        info!(%op, node = %addr, "change requested");
        let (reply, answer) = oneshot::channel();
        let changes = Arc::clone(self);
        tokio::spawn(
            async move {
                // The caller may be gone (D12c): the change went on anyway.
                let _ = reply.send(changes.run(op, addr).await);
            }
            .in_current_span(),
        );
        answer
            .await
            .unwrap_or_else(|_| Frame::Error("ERR internal error: the change task is gone".into()))
    }

    /// Validate, then steps 1-7. Before step 1 the change can be refused;
    /// after it, it can only be finished (D12e).
    async fn run(&self, op: Op, addr: String) -> Frame {
        let ring = self.ring();
        let plan = match validate(op, &addr, &ring).await.and_then(|plan| {
            let pushes = Pushes::new(&plan)?;
            Ok((plan, pushes))
        }) {
            Ok(plan) => plan,
            Err(refused) => {
                warn!(%op, node = %addr, reason = %refused, "change refused");
                self.finish(Outcome::Refused(refused.0.clone()));
                return refused.to_frame();
            }
        };
        let (plan, pushes) = plan;
        let (sources, targets) = (
            plan.split.sources().iter().cloned().collect::<Vec<_>>(),
            plan.split.targets().iter().cloned().collect::<Vec<_>>(),
        );
        self.update(|running| {
            running.sources = sources.clone();
            running.targets = targets.clone();
        });
        let epoch = plan.next.epoch();
        let stuck = |reason: Option<String>| self.update(|running| running.stuck = reason);
        let mut links = Links::default();

        // 1: freeze the sources.
        self.enter(Phase::Preparing);
        for source in &sources {
            let frozen = links
                .to(source)
                .call_until(pushes.prepare(source), snapshot_size, stuck)
                .await;
            self.update(|running| running.frozen += frozen);
        }

        // 2-3: copy every frozen key to its new owner.
        self.enter(Phase::Copying);
        let copied = |n: u64| self.update(|running| running.copied += n);
        for source in &sources {
            copy_source(&mut links, source, &plan.next, &copied, &stuck).await;
        }

        // 4: targets own and serve the moved keys.
        self.enter(Phase::InstallingTargets);
        for target in &targets {
            let push = pushes.setring(target);
            let installed = |reply: &Frame| at_epoch(reply, epoch);
            links.to(target).call_until(push, installed, stuck).await;
        }

        // 5: publish (D10e).
        self.enter(Phase::Publishing);
        self.lock().ring = plan.next.clone();
        info!(epoch, members = ?plan.next.members(), "ring published");

        // 6: release the sources; each acks once its drop is done (R2).
        self.enter(Phase::ReleasingSources);
        for source in &sources {
            let push = pushes.setring(source);
            let installed = |reply: &Frame| at_epoch(reply, epoch);
            links.to(source).call_until(push, installed, stuck).await;
        }

        // 7: everyone else.
        self.enter(Phase::InstallingOthers);
        for other in plan.split.unaffected() {
            let push = pushes.setring(other);
            let installed = |reply: &Frame| at_epoch(reply, epoch);
            links.to(other).call_until(push, installed, stuck).await;
        }

        info!(%op, node = %plan.addr, epoch, "change finished");
        self.finish(Outcome::Finished);
        Frame::Simple("OK".into())
    }

    /// Move to `phase`; any earlier stuck reason no longer applies.
    fn enter(&self, phase: Phase) {
        info!(%phase, "change phase");
        self.update(|running| {
            running.phase = phase;
            running.stuck = None;
        });
    }

    fn update(&self, change: impl FnOnce(&mut Running)) {
        if let Some(running) = self.lock().running.as_mut() {
            change(running);
        }
    }

    /// The change is over: record how it ended (D12f).
    fn finish(&self, outcome: Outcome) {
        let mut inner = self.lock();
        if let Some(running) = inner.running.take() {
            inner.last = Some(LastChange {
                op: running.op,
                addr: running.addr.clone(),
                outcome,
                elapsed_ms: running.elapsed_ms(),
            });
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // Nothing panics while holding it; if something did, the state is
        // still whole (every update is a single assignment).
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Every ring push of the change, built before step 1, so that nothing after
/// step 1 can fail to be built.
struct Pushes {
    prepare: Vec<(NodeId, Vec<Bytes>)>,
    setring: Vec<(NodeId, Vec<Bytes>)>,
}

impl Pushes {
    fn new(plan: &Plan) -> Result<Self, Refused> {
        let build = |command: &'static str, node: &NodeId| {
            RingPush::new(node.clone(), plan.next.clone())
                .map(|push| (node.clone(), push.to_args(command)))
                .map_err(|err| Refused(format!("internal error: cannot push to {node}: {err}")))
        };
        let split = &plan.split;
        Ok(Self {
            prepare: split
                .sources()
                .iter()
                .map(|node| build(PREPARE, node))
                .collect::<Result<_, _>>()?,
            setring: split
                .sources()
                .iter()
                .chain(split.targets())
                .chain(split.unaffected())
                .map(|node| build(SETRING, node))
                .collect::<Result<_, _>>()?,
        })
    }

    fn prepare(&self, node: &NodeId) -> &[Bytes] {
        find(&self.prepare, node)
    }

    fn setring(&self, node: &NodeId) -> &[Bytes] {
        find(&self.setring, node)
    }
}

fn find<'a>(pushes: &'a [(NodeId, Vec<Bytes>)], node: &NodeId) -> &'a [Bytes] {
    pushes
        .iter()
        .find(|(id, _)| id == node)
        .map_or(&[], |(_, args)| args.as_slice())
}

/// The PREPARE ack: the snapshot's size.
fn snapshot_size(reply: &Frame) -> Result<u64, String> {
    match reply {
        Frame::Integer(n) => u64::try_from(*n).map_err(|_| format!("a negative size {n}")),
        Frame::Error(text) => Err(String::from_utf8_lossy(text).into_owned()),
        _ => Err("a malformed reply, not :<keys>".into()),
    }
}

/// The SETRING ack: the node is now at `epoch` (R10: drop included).
fn at_epoch(reply: &Frame, epoch: i64) -> Result<(), String> {
    match reply {
        Frame::Integer(got) if *got == epoch => Ok(()),
        Frame::Integer(got) => Err(format!("still at epoch {got}, not {epoch}")),
        Frame::Error(text) => Err(String::from_utf8_lossy(text).into_owned()),
        _ => Err(format!("a malformed reply, not :{epoch}")),
    }
}
