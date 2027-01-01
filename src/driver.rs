//! Async driver managing Bluetooth RFCOMM/SPP CSCL-02 sessions.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dtnpm_core::backoff::{BackoffConfig, ExponentialBackoff};
use dtnpm_core::bounded::BoundedVecDeque;
use dtnpm_cscl::session::BoxFuture;
use dtnpm_cscl::{CsclSession, CsclSessionConfig, CsclSessionHandler};
use hardy_async::TaskPool;
use hardy_bpa::cla::{Acceptance, ForwardBundleResult, Sink};
use hardy_bpv7::eid::NodeId;
use tokio::sync::{Mutex, Notify, RwLock, mpsc, oneshot, watch};
use tracing::{debug, info, warn};

use crate::config::{
    Config, DEFAULT_MAX_CONNECT_WAITERS_PER_DIAL, PeerEntry, mac_to_cla_address, normalize_mac,
};
use crate::error::{Error, Result};
use crate::transport::{BluetoothTransport, BtBoxStream, InboundConnection};

/// Snapshot of Bluetooth CSCL driver state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DriverSnapshot {
    pub active_sessions: usize,
    pub paused: bool,
    pub disabled: bool,
    pub connected_peers: Vec<String>,
    pub tx_frames: u64,
    pub rx_frames: u64,
}

/// Commands sent from [`crate::BluetoothCsclCla`] to [`Driver`].
pub(crate) enum DriverCommand {
    ConnectPeer {
        mac: String,
        node_id: Option<NodeId>,
        reply: oneshot::Sender<Result<()>>,
    },
    DisconnectPeer {
        mac: String,
        reply: oneshot::Sender<Result<()>>,
    },
    ForwardBundle {
        mac: String,
        data: Bytes,
        reply: oneshot::Sender<Result<ForwardBundleResult>>,
    },
    DialFinished {
        mac: String,
        generation: u64,
        node_id: Option<NodeId>,
        result: Result<BtBoxStream>,
    },
    AbortSessions {
        reply: oneshot::Sender<Result<()>>,
    },
    Pause {
        reply: oneshot::Sender<Result<()>>,
    },
    Resume {
        reply: oneshot::Sender<Result<()>>,
    },
    Disable {
        reply: oneshot::Sender<Result<()>>,
    },
    Enable {
        reply: oneshot::Sender<Result<()>>,
    },
    SessionClosed {
        mac: String,
        session_id: u64,
    },
    Shutdown,
}

struct ActivePeerSession {
    session_id: u64,
    session: Arc<CsclSession>,
    is_static: bool,
}

struct PeerBackoffState {
    backoff: ExponentialBackoff,
    next_allowed_at: Option<Instant>,
}

impl PeerBackoffState {
    fn new() -> Self {
        Self {
            backoff: ExponentialBackoff::new(BackoffConfig::default()),
            next_allowed_at: None,
        }
    }

    fn remaining(&self, now: Instant) -> Option<Duration> {
        self.next_allowed_at
            .and_then(|t| t.checked_duration_since(now))
            .filter(|d| !d.is_zero())
    }

    fn record_failure(&mut self, now: Instant) {
        if let Some(delay) = self.backoff.next_delay() {
            self.next_allowed_at = Some(now + delay);
        }
    }

    fn reset(&mut self) {
        self.backoff.reset();
        self.next_allowed_at = None;
    }
}

type DialLocksMap = Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>;

struct InFlightDial {
    generation: u64,
    connect_waiters: BoundedVecDeque<oneshot::Sender<Result<()>>>,
    pending_forwards: BoundedVecDeque<(Bytes, oneshot::Sender<Result<ForwardBundleResult>>)>,
}

struct PeerSessionHandler {
    mac: String,
    session_id: u64,
    sink: Arc<dyn Sink>,
    cmd_tx: mpsc::Sender<DriverCommand>,
    peer_nodes: Arc<RwLock<HashMap<String, NodeId>>>,
    static_peers: Arc<RwLock<HashMap<String, PeerEntry>>>,
    pinned_node_id: Option<NodeId>,
    hello_locked: AtomicBool,
}

impl CsclSessionHandler for PeerSessionHandler {
    fn on_bundle(&self, mut payload: Bytes) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let cla_addr = mac_to_cla_address(&self.mac);
            let node_id = self.peer_nodes.read().await.get(&self.mac).cloned();
            match self
                .sink
                .dispatch(node_id.as_ref(), Some(&cla_addr), &mut payload)
                .await
            {
                Ok(Acceptance::Accepted) => {
                    debug!(peer_mac = %self.mac, "Dispatched Bluetooth CSCL bundle to BPA");
                    true
                }
                Ok(Acceptance::Refused) => {
                    warn!(peer_mac = %self.mac, "BPA refused Bluetooth CSCL bundle; withholding FRAME_ACK");
                    false
                }
                Err(e) => {
                    warn!(peer_mac = %self.mac, "BPA dispatch error: {e}; withholding FRAME_ACK");
                    false
                }
            }
        })
    }

    fn on_peer_hello(&self, node_eid: Option<String>, peer_mru: u16) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            info!(
                peer_mac = %self.mac,
                peer_eid = ?node_eid,
                peer_mru,
                "Received Bluetooth CSCL FRAME_HELLO"
            );
            let static_pinned = self
                .static_peers
                .read()
                .await
                .get(&self.mac)
                .and_then(|entry| entry.node_id.clone());
            let pinned_node_id = static_pinned.or_else(|| self.pinned_node_id.clone());
            let already_locked = self.hello_locked.swap(true, Ordering::AcqRel);

            if let Some(eid_str) = node_eid {
                let nid = match eid_str.parse::<NodeId>() {
                    Ok(nid) => nid,
                    Err(e) => {
                        warn!(peer_mac = %self.mac, "Ignoring invalid Node EID '{eid_str}' in FRAME_HELLO: {e}");
                        return;
                    }
                };
                if let Some(ref pinned) = pinned_node_id {
                    if nid != *pinned {
                        warn!(
                            peer_mac = %self.mac,
                            pinned = %pinned,
                            claimed = %nid,
                            "Rejecting Bluetooth CSCL FRAME_HELLO NodeId mismatch for pinned peer"
                        );
                        return;
                    }
                    self.peer_nodes
                        .write()
                        .await
                        .insert(self.mac.clone(), pinned.clone());
                    if !already_locked {
                        let cla_addr = mac_to_cla_address(&self.mac);
                        let _ = self
                            .sink
                            .add_peer(cla_addr, std::slice::from_ref(pinned))
                            .await;
                    }
                    return;
                }
                if already_locked {
                    let current = self.peer_nodes.read().await.get(&self.mac).cloned();
                    if current.as_ref() != Some(&nid) {
                        warn!(
                            peer_mac = %self.mac,
                            current = ?current,
                            claimed = %nid,
                            "Rejecting NodeId change in subsequent Bluetooth CSCL FRAME_HELLO"
                        );
                    }
                    return;
                }
                self.peer_nodes
                    .write()
                    .await
                    .insert(self.mac.clone(), nid.clone());
                let cla_addr = mac_to_cla_address(&self.mac);
                let _ = self
                    .sink
                    .add_peer(cla_addr, std::slice::from_ref(&nid))
                    .await;
            } else if !already_locked && let Some(ref pinned) = pinned_node_id {
                self.peer_nodes
                    .write()
                    .await
                    .insert(self.mac.clone(), pinned.clone());
                let cla_addr = mac_to_cla_address(&self.mac);
                let _ = self
                    .sink
                    .add_peer(cla_addr, std::slice::from_ref(pinned))
                    .await;
            }
        })
    }

    fn on_close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let cmd = DriverCommand::SessionClosed {
                mac: self.mac.clone(),
                session_id: self.session_id,
            };
            if let Err(mpsc::error::TrySendError::Full(cmd)) = self.cmd_tx.try_send(cmd) {
                let tx = self.cmd_tx.clone();
                tokio::spawn(async move {
                    let _ = tx.send(cmd).await;
                });
            }
        })
    }
}

pub(crate) struct Driver {
    config: Config,
    effective_local_mru: u16,
    sink: Arc<dyn Sink>,
    tasks: Arc<TaskPool>,
    transport: Arc<dyn BluetoothTransport>,
    cmd_tx: mpsc::Sender<DriverCommand>,
    cmd_rx: mpsc::Receiver<DriverCommand>,
    telemetry_tx: watch::Sender<DriverSnapshot>,
    sessions: HashMap<String, ActivePeerSession>,
    next_session_id: u64,
    paused: bool,
    disabled: bool,
    dial_generation: Arc<AtomicU64>,
    dial_cancel_notify: Arc<Notify>,
    in_flight_dials: HashMap<String, InFlightDial>,
    backoffs: HashMap<String, PeerBackoffState>,
    peer_nodes: Arc<RwLock<HashMap<String, NodeId>>>,
    static_peers: Arc<RwLock<HashMap<String, PeerEntry>>>,
    dial_locks: DialLocksMap,
}

impl Driver {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        config: Config,
        effective_local_mru: u16,
        sink: Arc<dyn Sink>,
        tasks: Arc<TaskPool>,
        transport: Arc<dyn BluetoothTransport>,
        cmd_tx: mpsc::Sender<DriverCommand>,
        cmd_rx: mpsc::Receiver<DriverCommand>,
        telemetry_tx: watch::Sender<DriverSnapshot>,
        initial_disabled: bool,
    ) -> Self {
        let mut peer_nodes_map = HashMap::new();
        let mut static_peers_map = HashMap::new();
        for p in &config.peers {
            let norm = normalize_mac(&p.mac);
            if let Some(ref nid) = p.node_id {
                peer_nodes_map.insert(norm.clone(), nid.clone());
            }
            static_peers_map.insert(norm, p.clone());
        }
        Self {
            config,
            effective_local_mru,
            sink,
            tasks,
            transport,
            cmd_tx,
            cmd_rx,
            telemetry_tx,
            sessions: HashMap::new(),
            next_session_id: 1,
            paused: false,
            disabled: initial_disabled,
            dial_generation: Arc::new(AtomicU64::new(1)),
            dial_cancel_notify: Arc::new(Notify::new()),
            in_flight_dials: HashMap::new(),
            backoffs: HashMap::new(),
            peer_nodes: Arc::new(RwLock::new(peer_nodes_map)),
            static_peers: Arc::new(RwLock::new(static_peers_map)),
            dial_locks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub(crate) async fn run(mut self) {
        self.transport.set_silenced(self.is_silenced());
        if !self.is_silenced() {
            self.register_static_peers().await;
        }

        let mut inbound_rx: Option<mpsc::Receiver<InboundConnection>> =
            match self.transport.start(&self.config).await {
                Ok(rx) => Some(rx),
                Err(e) => {
                    warn!("Bluetooth transport listener failed to start: {e}");
                    None
                }
            };

        self.publish_snapshot().await;
        let mut telemetry_tick = tokio::time::interval(Duration::from_secs(2));

        loop {
            tokio::select! {
                cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = cmd else { break };
                    if !self.handle_command(cmd).await {
                        break;
                    }
                }
                inbound = async {
                    match inbound_rx.as_mut() {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    match inbound {
                        Some(conn) => self.handle_inbound(conn).await,
                        None => {
                            debug!("Inbound Bluetooth listener channel closed");
                            inbound_rx = None;
                        }
                    }
                }
                _ = telemetry_tick.tick() => {
                    self.publish_snapshot().await;
                }
            }
        }

        self.cancel_in_flight_dials();
        self.close_all_sessions().await;
        self.transport.stop().await;
    }

    fn is_silenced(&self) -> bool {
        self.paused || self.disabled
    }

    fn cancel_in_flight_dials(&mut self) {
        self.dial_generation.fetch_add(1, Ordering::AcqRel);
        self.dial_cancel_notify.notify_waiters();
        for (_, mut dial) in self.in_flight_dials.drain() {
            for w in dial.connect_waiters.drain(..) {
                let _ = w.send(Err(Error::PausedOrDisabled));
            }
            for (_, w) in dial.pending_forwards.drain(..) {
                let _ = w.send(Ok(ForwardBundleResult::NoNeighbour));
            }
        }
    }

    fn reset_all_backoffs(&mut self) {
        for state in self.backoffs.values_mut() {
            state.reset();
        }
    }

    async fn register_static_peers(&self) {
        let peers = self.static_peers.read().await.clone();
        for (mac, entry) in peers {
            if entry.enabled
                && let Some(ref nid) = entry.node_id
            {
                let cla_addr = mac_to_cla_address(&mac);
                let _ = self
                    .sink
                    .add_peer(cla_addr, std::slice::from_ref(nid))
                    .await;
            }
        }
    }

    async fn withdraw_all_peers(&self) {
        let mut set: HashSet<String> = self.sessions.keys().cloned().collect();
        for mac in self.static_peers.read().await.keys() {
            set.insert(mac.clone());
        }
        for mac in self.peer_nodes.read().await.keys() {
            set.insert(mac.clone());
        }
        for mac in set {
            let _ = self.sink.remove_peer(&mac_to_cla_address(&mac)).await;
        }
    }

    async fn close_all_sessions(&mut self) {
        let drained: Vec<(String, ActivePeerSession)> = self.sessions.drain().collect();
        for (_, active) in drained {
            active.session.close().await;
        }
        self.publish_snapshot().await;
    }

    async fn publish_snapshot(&self) {
        let mut tx_frames = 0u64;
        let mut rx_frames = 0u64;
        for active in self.sessions.values() {
            let st = active.session.stats().await;
            tx_frames = tx_frames.saturating_add(st.tx_bundles);
            rx_frames = rx_frames.saturating_add(st.rx_bundles);
        }
        let _ = self.telemetry_tx.send(DriverSnapshot {
            active_sessions: self.sessions.len(),
            paused: self.paused,
            disabled: self.disabled,
            connected_peers: self.sessions.keys().cloned().collect(),
            tx_frames,
            rx_frames,
        });
    }

    async fn handle_inbound(&mut self, conn: InboundConnection) {
        let mac = normalize_mac(&conn.peer_mac);
        if self.is_silenced() {
            debug!(peer_mac = %mac, "Rejecting inbound Bluetooth connection (CLA paused/disabled)");
            return;
        }
        {
            let static_guard = self.static_peers.read().await;
            if let Some(entry) = static_guard.get(&mac) {
                if !entry.enabled {
                    warn!(
                        peer_mac = %mac,
                        "Rejecting inbound Bluetooth connection from disabled static peer"
                    );
                    return;
                }
            } else if !static_guard.is_empty() && !self.config.allow_unknown_peers {
                warn!(
                    peer_mac = %mac,
                    "Rejecting inbound Bluetooth connection from unknown peer (set allow_unknown_peers=true to permit)"
                );
                return;
            }
        }
        let max_sessions = self.config.effective_max_sessions();
        if !self.sessions.contains_key(&mac) && self.sessions.len() >= max_sessions {
            warn!(
                peer_mac = %mac,
                max_sessions,
                "Rejecting inbound Bluetooth connection: max_sessions reached"
            );
            return;
        }
        if let Some(b) = self.backoffs.get_mut(&mac) {
            b.reset();
        }
        info!(peer_mac = %mac, "Accepted inbound Bluetooth RFCOMM connection");
        self.spawn_session(&mac, conn.stream, None).await;
    }

    async fn spawn_session(
        &mut self,
        mac: &str,
        stream: BtBoxStream,
        node_id: Option<NodeId>,
    ) -> Arc<CsclSession> {
        let norm = normalize_mac(mac);
        if let Some(prev) = self.sessions.remove(&norm) {
            prev.session.close().await;
        }

        let session_id = self.next_session_id;
        self.next_session_id = self.next_session_id.saturating_add(1);

        let mut cscl = self.config.cscl.clone();
        cscl.local_mru = self.effective_local_mru;

        let sess_cfg = CsclSessionConfig {
            cscl,
            local_node_eid: self.config.local_node_id.clone(),
            session_idle_close: self.config.session_idle_close,
            send_initial_hello: true,
        };

        let handler = Arc::new(PeerSessionHandler {
            mac: norm.clone(),
            session_id,
            sink: Arc::clone(&self.sink),
            cmd_tx: self.cmd_tx.clone(),
            peer_nodes: Arc::clone(&self.peer_nodes),
            static_peers: Arc::clone(&self.static_peers),
            pinned_node_id: node_id.clone(),
            hello_locked: AtomicBool::new(false),
        });

        let session = CsclSession::start(stream, sess_cfg, handler);
        let is_static = self.static_peers.read().await.contains_key(&norm);
        if let Some(ref nid) = node_id {
            self.peer_nodes
                .write()
                .await
                .insert(norm.clone(), nid.clone());
            let _ = self
                .sink
                .add_peer(mac_to_cla_address(&norm), std::slice::from_ref(nid))
                .await;
        }

        self.sessions.insert(
            norm,
            ActivePeerSession {
                session_id,
                session: Arc::clone(&session),
                is_static,
            },
        );
        self.publish_snapshot().await;
        session
    }

    async fn dial_lock_for(dial_locks: &DialLocksMap, mac: &str) -> Arc<Mutex<()>> {
        let mut guard = dial_locks.lock().await;
        Arc::clone(
            guard
                .entry(mac.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    fn start_background_dial(&mut self, mac: &str, node_id: Option<NodeId>) {
        let norm = normalize_mac(mac);
        let generation = self.dial_generation.load(Ordering::Acquire);
        self.in_flight_dials.insert(
            norm.clone(),
            InFlightDial {
                generation,
                connect_waiters: BoundedVecDeque::new(DEFAULT_MAX_CONNECT_WAITERS_PER_DIAL),
                pending_forwards: BoundedVecDeque::new(
                    self.config.effective_max_pending_forwards_per_dial(),
                ),
            },
        );

        let transport = Arc::clone(&self.transport);
        let cfg = self.config.clone();
        let cmd_tx = self.cmd_tx.clone();
        let dial_locks = Arc::clone(&self.dial_locks);
        let dial_generation = Arc::clone(&self.dial_generation);
        let cancel_notify = Arc::clone(&self.dial_cancel_notify);

        self.tasks.spawn(async move {
            let lock = Self::dial_lock_for(&dial_locks, &norm).await;
            let _dial_guard = lock.lock().await;

            let cancelled_fut = async {
                loop {
                    let notified = cancel_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if dial_generation.load(Ordering::Acquire) != generation {
                        return;
                    }
                    notified.await;
                }
            };

            info!(peer_mac = %norm, "Dialing Bluetooth peer via RFCOMM/SPP");
            let result = tokio::select! {
                res = transport.connect_peer(&norm, &cfg) => res,
                _ = cancelled_fut => Err(Error::PausedOrDisabled),
            };

            let _ = cmd_tx
                .send(DriverCommand::DialFinished {
                    mac: norm,
                    generation,
                    node_id,
                    result,
                })
                .await;
        });
    }

    fn spawn_send_bundle(
        &self,
        session: Arc<CsclSession>,
        mac: String,
        data: Bytes,
        reply: oneshot::Sender<Result<ForwardBundleResult>>,
    ) {
        self.tasks.spawn(async move {
            let _ = session.await_hello(Duration::from_millis(500)).await;
            match session.send_bundle(data).await {
                Ok(()) => {
                    let _ = reply.send(Ok(ForwardBundleResult::Sent));
                }
                Err(e) => {
                    warn!(peer_mac = %mac, "Bluetooth CSCL send_bundle failed: {e}");
                    let _ = reply.send(Ok(ForwardBundleResult::NoNeighbour));
                }
            }
        });
    }

    async fn handle_command(&mut self, cmd: DriverCommand) -> bool {
        match cmd {
            DriverCommand::ConnectPeer {
                mac,
                node_id,
                reply,
            } => {
                if self.is_silenced() {
                    let _ = reply.send(Err(Error::PausedOrDisabled));
                    return true;
                }
                let norm = normalize_mac(&mac);
                if self
                    .static_peers
                    .read()
                    .await
                    .get(&norm)
                    .is_some_and(|e| !e.enabled)
                {
                    let _ = reply.send(Err(Error::PausedOrDisabled));
                    return true;
                }
                if let Some(existing) = self.sessions.get(&norm)
                    && existing.session.is_active()
                {
                    let _ = reply.send(Ok(()));
                    return true;
                }
                let max_sessions = self.config.effective_max_sessions();
                if self
                    .sessions
                    .len()
                    .saturating_add(self.in_flight_dials.len())
                    >= max_sessions
                {
                    let _ = reply.send(Err(Error::MaxSessionsReached(max_sessions)));
                    return true;
                }
                if let Some(rem) = self
                    .backoffs
                    .get(&norm)
                    .and_then(|b| b.remaining(Instant::now()))
                {
                    let _ = reply.send(Err(Error::BackoffActive(rem)));
                    return true;
                }
                if !self.in_flight_dials.contains_key(&norm) {
                    self.start_background_dial(&norm, node_id);
                }
                if let Some(dial) = self.in_flight_dials.get_mut(&norm) {
                    if dial.connect_waiters.len() >= dial.connect_waiters.capacity() {
                        warn!(
                            peer_mac = %norm,
                            cap = dial.connect_waiters.capacity(),
                            "Pending connect waiter queue full during Bluetooth dial"
                        );
                        let _ = reply.send(Err(Error::Bluetooth(
                            "too many concurrent connect waiters for peer".to_string(),
                        )));
                    } else {
                        let _ = dial.connect_waiters.push_back_or_drop(reply);
                    }
                }
            }
            DriverCommand::DisconnectPeer { mac, reply } => {
                let norm = normalize_mac(&mac);
                if let Some(active) = self.sessions.remove(&norm) {
                    active.session.close().await;
                    self.cleanup_peer_after_close(&norm, active.is_static).await;
                }
                self.publish_snapshot().await;
                let _ = reply.send(Ok(()));
            }
            DriverCommand::ForwardBundle { mac, data, reply } => {
                if self.is_silenced() {
                    let _ = reply.send(Ok(ForwardBundleResult::NoNeighbour));
                    return true;
                }
                let norm = normalize_mac(&mac);
                if self
                    .static_peers
                    .read()
                    .await
                    .get(&norm)
                    .is_some_and(|e| !e.enabled)
                {
                    let _ = reply.send(Ok(ForwardBundleResult::NoNeighbour));
                    return true;
                }
                if let Some(existing) = self.sessions.get(&norm)
                    && existing.session.is_active()
                {
                    let session = Arc::clone(&existing.session);
                    self.spawn_send_bundle(session, norm, data, reply);
                    return true;
                }
                let max_sessions = self.config.effective_max_sessions();
                if self
                    .sessions
                    .len()
                    .saturating_add(self.in_flight_dials.len())
                    >= max_sessions
                {
                    warn!(peer_mac = %norm, max_sessions, "Cannot dial peer: max_sessions reached");
                    let _ = reply.send(Ok(ForwardBundleResult::NoNeighbour));
                    return true;
                }
                if let Some(rem) = self
                    .backoffs
                    .get(&norm)
                    .and_then(|b| b.remaining(Instant::now()))
                {
                    debug!(peer_mac = %norm, remaining = ?rem, "Skipping dial during exponential backoff");
                    let _ = reply.send(Ok(ForwardBundleResult::NoNeighbour));
                    return true;
                }
                if !self.in_flight_dials.contains_key(&norm) {
                    self.start_background_dial(&norm, None);
                }
                if let Some(dial) = self.in_flight_dials.get_mut(&norm) {
                    if dial.pending_forwards.len() >= dial.pending_forwards.capacity() {
                        warn!(
                            peer_mac = %norm,
                            cap = dial.pending_forwards.capacity(),
                            "Pending forward queue full during Bluetooth dial; returning NoNeighbour"
                        );
                        let _ = reply.send(Ok(ForwardBundleResult::NoNeighbour));
                    } else {
                        let _ = dial.pending_forwards.push_back_or_drop((data, reply));
                    }
                }
            }
            DriverCommand::DialFinished {
                mac,
                generation,
                node_id,
                result,
            } => {
                let mut connect_waiters = Vec::new();
                let mut pending_forwards = Vec::new();
                if let Some(mut tracked) = self.in_flight_dials.remove(&mac) {
                    if tracked.generation == generation {
                        connect_waiters.extend(tracked.connect_waiters.drain(..));
                        pending_forwards.extend(tracked.pending_forwards.drain(..));
                    } else {
                        for w in tracked.connect_waiters.drain(..) {
                            let _ = w.send(Err(Error::PausedOrDisabled));
                        }
                        for (_, w) in tracked.pending_forwards.drain(..) {
                            let _ = w.send(Ok(ForwardBundleResult::NoNeighbour));
                        }
                    }
                }
                if generation != self.dial_generation.load(Ordering::Acquire) || self.is_silenced()
                {
                    if !self.sessions.contains_key(&mac)
                        && !self.static_peers.read().await.contains_key(&mac)
                    {
                        self.dial_locks.lock().await.remove(&mac);
                    }
                    for w in connect_waiters {
                        let _ = w.send(Err(Error::PausedOrDisabled));
                    }
                    for (_, w) in pending_forwards {
                        let _ = w.send(Ok(ForwardBundleResult::NoNeighbour));
                    }
                    return true;
                }
                match result {
                    Ok(stream) => {
                        let max_sessions = self.config.effective_max_sessions();
                        if !self.sessions.contains_key(&mac) && self.sessions.len() >= max_sessions
                        {
                            if !self.static_peers.read().await.contains_key(&mac) {
                                self.dial_locks.lock().await.remove(&mac);
                            }
                            for w in connect_waiters {
                                let _ = w.send(Err(Error::MaxSessionsReached(max_sessions)));
                            }
                            for (_, w) in pending_forwards {
                                let _ = w.send(Ok(ForwardBundleResult::NoNeighbour));
                            }
                            return true;
                        }
                        if let Some(b) = self.backoffs.get_mut(&mac) {
                            b.reset();
                        }
                        let session = self.spawn_session(&mac, stream, node_id).await;
                        if !connect_waiters.is_empty() {
                            let sess = Arc::clone(&session);
                            self.tasks.spawn(async move {
                                let _ = sess.await_hello(Duration::from_millis(500)).await;
                                for w in connect_waiters {
                                    let _ = w.send(Ok(()));
                                }
                            });
                        }
                        for (data, reply) in pending_forwards {
                            self.spawn_send_bundle(Arc::clone(&session), mac.clone(), data, reply);
                        }
                    }
                    Err(e) => {
                        warn!(peer_mac = %mac, "Bluetooth dial failed: {e}");
                        let now = Instant::now();
                        let is_static = self.static_peers.read().await.contains_key(&mac);
                        if !is_static {
                            self.dial_locks.lock().await.remove(&mac);
                            let cap = self
                                .config
                                .effective_max_sessions()
                                .saturating_mul(4)
                                .max(1);
                            if !self.backoffs.contains_key(&mac) {
                                let static_keys = self.static_peers.read().await;
                                let dynamic_count = self
                                    .backoffs
                                    .keys()
                                    .filter(|k| !static_keys.contains_key(*k))
                                    .count();
                                if dynamic_count >= cap {
                                    self.backoffs.retain(|k, b| {
                                        static_keys.contains_key(k) || b.remaining(now).is_some()
                                    });
                                    let remaining_dynamic = self
                                        .backoffs
                                        .keys()
                                        .filter(|k| !static_keys.contains_key(*k))
                                        .count();
                                    if remaining_dynamic >= cap
                                        && let Some(evict_key) = self
                                            .backoffs
                                            .iter()
                                            .filter(|(k, _)| !static_keys.contains_key(*k))
                                            .min_by_key(|(_, b)| b.next_allowed_at)
                                            .map(|(k, _)| k.clone())
                                    {
                                        self.backoffs.remove(&evict_key);
                                    }
                                }
                            }
                        }
                        self.backoffs
                            .entry(mac.clone())
                            .or_insert_with(PeerBackoffState::new)
                            .record_failure(now);
                        let err_msg = e.to_string();
                        for w in connect_waiters {
                            let _ = w.send(Err(Error::Bluetooth(err_msg.clone())));
                        }
                        for (_, w) in pending_forwards {
                            let _ = w.send(Ok(ForwardBundleResult::NoNeighbour));
                        }
                    }
                }
            }
            DriverCommand::AbortSessions { reply } => {
                self.cancel_in_flight_dials();
                self.reset_all_backoffs();
                self.close_all_sessions().await;
                let _ = reply.send(Ok(()));
            }
            DriverCommand::Pause { reply } => {
                self.paused = true;
                self.transport.set_silenced(true);
                self.cancel_in_flight_dials();
                self.reset_all_backoffs();
                self.close_all_sessions().await;
                self.withdraw_all_peers().await;
                let _ = reply.send(Ok(()));
            }
            DriverCommand::Resume { reply } => {
                self.paused = false;
                self.reset_all_backoffs();
                let silenced = self.is_silenced();
                self.transport.set_silenced(silenced);
                if !silenced {
                    self.register_static_peers().await;
                }
                self.publish_snapshot().await;
                let _ = reply.send(Ok(()));
            }
            DriverCommand::Disable { reply } => {
                self.disabled = true;
                self.transport.set_silenced(true);
                self.cancel_in_flight_dials();
                self.reset_all_backoffs();
                self.close_all_sessions().await;
                self.withdraw_all_peers().await;
                let _ = reply.send(Ok(()));
            }
            DriverCommand::Enable { reply } => {
                self.disabled = false;
                self.reset_all_backoffs();
                let silenced = self.is_silenced();
                self.transport.set_silenced(silenced);
                if !silenced {
                    self.register_static_peers().await;
                }
                self.publish_snapshot().await;
                let _ = reply.send(Ok(()));
            }
            DriverCommand::SessionClosed { mac, session_id } => {
                let norm = normalize_mac(&mac);
                let should_remove = self
                    .sessions
                    .get(&norm)
                    .is_some_and(|s| s.session_id == session_id);
                if should_remove && let Some(removed) = self.sessions.remove(&norm) {
                    self.cleanup_peer_after_close(&norm, removed.is_static)
                        .await;
                    self.publish_snapshot().await;
                }
            }
            DriverCommand::Shutdown => {
                return false;
            }
        }
        true
    }

    async fn cleanup_peer_after_close(&mut self, norm: &str, is_static: bool) {
        if !is_static {
            let had_node = self.peer_nodes.write().await.remove(norm).is_some();
            if had_node {
                let _ = self.sink.remove_peer(&mac_to_cla_address(norm)).await;
            }
            self.dial_locks.lock().await.remove(norm);
            self.backoffs.remove(norm);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hardy_bpa::async_trait;
    use hardy_bpa::cla::{ClaAddress, Result as BpaResult, TransferOutcome};
    use hardy_bpa::stream::{Receiver, Segment};
    use hardy_bpv7::bundle::Id;

    struct NoopSink;

    #[async_trait]
    impl Sink for NoopSink {
        async fn unregister(&self) {}
        async fn dispatch(
            &self,
            _peer: Option<&NodeId>,
            _peer_addr: Option<&ClaAddress>,
            _bundle: &mut dyn Receiver<Segment>,
        ) -> BpaResult<Acceptance> {
            Ok(Acceptance::Accepted)
        }
        async fn add_peer(&self, _cla_addr: ClaAddress, _node_ids: &[NodeId]) -> BpaResult<bool> {
            Ok(true)
        }
        async fn remove_peer(&self, _cla_addr: &ClaAddress) -> BpaResult<bool> {
            Ok(true)
        }
        async fn transfer_outcome(
            &self,
            _bundle_id: &Id,
            _outcome: TransferOutcome,
        ) -> BpaResult<()> {
            Ok(())
        }
    }

    struct BlockingDialTransport;

    #[async_trait]
    impl BluetoothTransport for BlockingDialTransport {
        async fn start(&self, _cfg: &Config) -> Result<mpsc::Receiver<InboundConnection>> {
            let (_tx, rx) = mpsc::channel(1);
            Ok(rx)
        }
        async fn stop(&self) {}
        async fn connect_peer(&self, _mac: &str, _cfg: &Config) -> Result<BtBoxStream> {
            std::future::pending().await
        }
    }

    fn make_driver(cfg: Config) -> Driver {
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let (tel_tx, _tel_rx) = watch::channel(DriverSnapshot::default());
        Driver::new(
            cfg,
            2048,
            Arc::new(NoopSink),
            Arc::new(TaskPool::new()),
            Arc::new(BlockingDialTransport),
            cmd_tx,
            cmd_rx,
            tel_tx,
            false,
        )
    }

    #[tokio::test]
    async fn test_in_flight_dial_pending_forwards_bounded() {
        let cfg = Config {
            max_pending_forwards_per_dial: 2,
            ..Config::default()
        };
        let mut driver = make_driver(cfg);
        let mac = "AA:BB:CC:DD:EE:01".to_string();

        let mut receivers = Vec::new();
        for i in 0..4u8 {
            let (tx, rx) = oneshot::channel();
            driver
                .handle_command(DriverCommand::ForwardBundle {
                    mac: mac.clone(),
                    data: Bytes::from(vec![i]),
                    reply: tx,
                })
                .await;
            receivers.push(rx);
        }

        let dial = driver.in_flight_dials.get(&mac).expect("in-flight dial");
        assert_eq!(dial.pending_forwards.len(), 2);

        // 3rd and 4th forwards must have been immediately rejected with NoNeighbour.
        for overflow_rx in receivers.drain(2..) {
            let res = overflow_rx
                .await
                .expect("reply sent")
                .expect("ok NoNeighbour");
            assert!(matches!(res, ForwardBundleResult::NoNeighbour));
        }

        driver.cancel_in_flight_dials();
        driver.tasks.shutdown().await;
    }

    #[tokio::test]
    async fn test_dynamic_backoffs_strictly_bounded_under_rapid_failures() {
        let cfg = Config {
            max_sessions: 2, // dynamic backoff cap = 2 * 4 = 8
            ..Config::default()
        };
        let mut driver = make_driver(cfg);
        let generation = driver.dial_generation.load(Ordering::Acquire);

        for i in 0..25u8 {
            let mac = format!("00:11:22:33:44:{i:02X}");
            driver
                .handle_command(DriverCommand::DialFinished {
                    mac,
                    generation,
                    node_id: None,
                    result: Err(Error::Bluetooth("dial failed".to_string())),
                })
                .await;
            assert!(driver.backoffs.len() <= 8);
        }
        assert_eq!(driver.backoffs.len(), 8);
        assert!(driver.dial_locks.lock().await.is_empty());
    }

    #[tokio::test]
    async fn test_on_peer_hello_enforces_static_pin_and_locks_after_first_hello() {
        struct RecordingSink {
            added: std::sync::Mutex<Vec<(ClaAddress, Vec<NodeId>)>>,
        }
        #[async_trait]
        impl Sink for RecordingSink {
            async fn unregister(&self) {}
            async fn dispatch(
                &self,
                _peer: Option<&NodeId>,
                _peer_addr: Option<&ClaAddress>,
                _bundle: &mut dyn Receiver<Segment>,
            ) -> BpaResult<Acceptance> {
                Ok(Acceptance::Accepted)
            }
            async fn add_peer(&self, cla_addr: ClaAddress, node_ids: &[NodeId]) -> BpaResult<bool> {
                self.added
                    .lock()
                    .unwrap()
                    .push((cla_addr, node_ids.to_vec()));
                Ok(true)
            }
            async fn remove_peer(&self, _cla_addr: &ClaAddress) -> BpaResult<bool> {
                Ok(true)
            }
            async fn transfer_outcome(
                &self,
                _bundle_id: &Id,
                _outcome: TransferOutcome,
            ) -> BpaResult<()> {
                Ok(())
            }
        }

        let phone_nid: NodeId = "dtn://phone/".parse().expect("valid eid");
        let gateway_nid: NodeId = "dtn://gateway/".parse().expect("valid eid");
        let mac = "AA:BB:CC:DD:EE:10".to_string();

        // 1. Pinned static peer rejects mismatched FRAME_HELLO
        let sink = Arc::new(RecordingSink {
            added: std::sync::Mutex::new(Vec::new()),
        });
        let (cmd_tx, _cmd_rx) = mpsc::channel(8);
        let peer_nodes = Arc::new(RwLock::new(HashMap::from([(
            mac.clone(),
            phone_nid.clone(),
        )])));
        let static_peers = Arc::new(RwLock::new(HashMap::from([(
            mac.clone(),
            PeerEntry {
                mac: mac.clone(),
                node_id: Some(phone_nid.clone()),
                enabled: true,
            },
        )])));
        let handler = PeerSessionHandler {
            mac: mac.clone(),
            session_id: 1,
            sink: Arc::clone(&sink) as Arc<dyn Sink>,
            cmd_tx: cmd_tx.clone(),
            peer_nodes: Arc::clone(&peer_nodes),
            static_peers,
            pinned_node_id: None,
            hello_locked: AtomicBool::new(false),
        };
        handler
            .on_peer_hello(Some("dtn://gateway/".to_string()), 2048)
            .await;
        assert_eq!(peer_nodes.read().await.get(&mac), Some(&phone_nid));
        assert!(sink.added.lock().unwrap().is_empty());

        // 2. Unpinned dynamic peer locks NodeId after first FRAME_HELLO
        let dyn_mac = "AA:BB:CC:DD:EE:20".to_string();
        let dyn_sink = Arc::new(RecordingSink {
            added: std::sync::Mutex::new(Vec::new()),
        });
        let dyn_peer_nodes = Arc::new(RwLock::new(HashMap::new()));
        let dyn_handler = PeerSessionHandler {
            mac: dyn_mac.clone(),
            session_id: 2,
            sink: Arc::clone(&dyn_sink) as Arc<dyn Sink>,
            cmd_tx,
            peer_nodes: Arc::clone(&dyn_peer_nodes),
            static_peers: Arc::new(RwLock::new(HashMap::new())),
            pinned_node_id: None,
            hello_locked: AtomicBool::new(false),
        };
        dyn_handler
            .on_peer_hello(Some("dtn://phone/".to_string()), 2048)
            .await;
        assert_eq!(dyn_peer_nodes.read().await.get(&dyn_mac), Some(&phone_nid));
        assert_eq!(dyn_sink.added.lock().unwrap().len(), 1);

        // Second FRAME_HELLO attempting to switch to dtn://gateway/ must be ignored
        dyn_handler
            .on_peer_hello(Some("dtn://gateway/".to_string()), 2048)
            .await;
        assert_eq!(dyn_peer_nodes.read().await.get(&dyn_mac), Some(&phone_nid));
        let added = dyn_sink.added.lock().unwrap();
        assert!(!added.iter().any(|(_, nids)| nids.contains(&gateway_nid)));
    }
}
