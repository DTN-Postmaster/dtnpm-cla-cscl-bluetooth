//! BPA Convergence Layer Adapter implementation for Bluetooth RFCOMM/SPP CSCL-02.

use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use hardy_async::TaskPool;
use hardy_bpa::async_trait;
use hardy_bpa::cla::{Cla, ClaAddress, ClaInit, ForwardBundleResult, Result as ClaResult, Sink};
use hardy_bpa::stream::{Receiver, Segment, buffer_stream};
use hardy_bpv7::bundle::Id;
use hardy_bpv7::eid::NodeId;
use tokio::sync::{RwLock, mpsc, oneshot, watch};
use tracing::{debug, info};

use crate::config::{Config, cla_address_to_mac, is_valid_mac, normalize_mac};
use crate::driver::{Driver, DriverCommand, DriverSnapshot};
use crate::error::{Error, Result};
use crate::transport::{BluerTransport, BluetoothTransport};

struct ClaInner {
    sink: Arc<dyn Sink>,
    tasks: Arc<TaskPool>,
    cmd_tx: mpsc::Sender<DriverCommand>,
    telemetry_rx: watch::Receiver<DriverSnapshot>,
    driver_handle: tokio::task::JoinHandle<()>,
}

/// Bluetooth RFCOMM/SPP CSCL-02 Convergence Layer Adapter.
#[derive(Clone)]
pub struct BluetoothCsclCla {
    config: Config,
    transport: Arc<dyn BluetoothTransport>,
    inner: Arc<RwLock<Option<ClaInner>>>,
    initial_disabled: Arc<AtomicBool>,
}

impl BluetoothCsclCla {
    /// Creates a new [`BluetoothCsclCla`] using the BlueZ [`BluerTransport`].
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self::with_transport(config, Arc::new(BluerTransport::new()))
    }

    /// Creates a new [`BluetoothCsclCla`] with a custom [`BluetoothTransport`] (e.g. for testing).
    #[must_use]
    pub fn with_transport(config: Config, transport: Arc<dyn BluetoothTransport>) -> Self {
        Self {
            config,
            transport,
            inner: Arc::new(RwLock::new(None)),
            initial_disabled: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Configures whether the driver starts dormant/disabled before `on_register` is called.
    pub fn set_initial_paused(&self, disabled: bool) {
        self.initial_disabled.store(disabled, Ordering::Release);
    }

    /// Enables or disables accepting inbound RFCOMM connections from MAC addresses not listed
    /// in [`Config::peers`]. Disabled by default (`false`) whenever static peers are configured.
    #[must_use]
    pub fn with_allow_unknown_peers(mut self, allow: bool) -> Self {
        self.config.allow_unknown_peers = allow;
        self
    }

    /// Returns enabled static peer MAC addresses.
    #[must_use]
    pub fn enabled_peer_macs(&self) -> Vec<String> {
        self.config
            .peers
            .iter()
            .filter(|p| p.enabled)
            .map(|p| normalize_mac(&p.mac))
            .collect()
    }

    /// Returns initialisation parameters for registering this CLA with the BPA.
    #[must_use]
    pub fn cla_init(&self) -> ClaInit {
        ClaInit {
            address_type: None,
            lane_count: NonZeroU32::new(1),
            max_bundle_size: NonZeroU64::new(u64::from(self.config.cscl.effective_local_mru())),
        }
    }

    async fn cmd_tx(&self) -> Result<mpsc::Sender<DriverCommand>> {
        let guard = self.inner.read().await;
        guard
            .as_ref()
            .map(|i| i.cmd_tx.clone())
            .ok_or(Error::NotRegistered)
    }

    async fn send_unit_cmd<F>(&self, build: F) -> Result<()>
    where
        F: FnOnce(oneshot::Sender<Result<()>>) -> DriverCommand,
    {
        let cmd_tx = self.cmd_tx().await?;
        let (reply_tx, reply_rx) = oneshot::channel();
        cmd_tx
            .send(build(reply_tx))
            .await
            .map_err(|_| Error::DriverClosed)?;
        tokio::time::timeout(self.config.connect_timeout, reply_rx)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::DriverClosed)?
    }

    /// Proactively dials a Bluetooth peer MAC address.
    pub async fn connect_peer(&self, mac: &str, node_id: Option<NodeId>) -> Result<()> {
        let norm = normalize_mac(mac);
        if !is_valid_mac(&norm) {
            return Err(Error::InvalidMacAddress(mac.to_string()));
        }
        self.send_unit_cmd(|reply| DriverCommand::ConnectPeer {
            mac: norm,
            node_id,
            reply,
        })
        .await
    }

    /// Disconnects any active RFCOMM session for `mac`.
    pub async fn disconnect_peer(&self, mac: &str) -> Result<()> {
        let norm = normalize_mac(mac);
        if !is_valid_mac(&norm) {
            return Err(Error::InvalidMacAddress(mac.to_string()));
        }
        self.send_unit_cmd(|reply| DriverCommand::DisconnectPeer { mac: norm, reply })
            .await
    }

    /// Aborts active sessions and in-flight dials without setting persistent `paused`.
    pub async fn abort_active_sessions(&self) -> Result<()> {
        self.send_unit_cmd(|reply| DriverCommand::AbortSessions { reply })
            .await
    }

    /// Pauses the CLA in-place (aborts active sessions, rejects inbound connections).
    pub async fn pause(&self) -> Result<()> {
        self.send_unit_cmd(|reply| DriverCommand::Pause { reply })
            .await
    }

    /// Resumes the CLA in-place.
    pub async fn resume(&self) -> Result<()> {
        self.send_unit_cmd(|reply| DriverCommand::Resume { reply })
            .await
    }

    /// Disables the CLA in-place.
    pub async fn disable(&self) -> Result<()> {
        self.send_unit_cmd(|reply| DriverCommand::Disable { reply })
            .await
    }

    /// Enables the CLA in-place.
    pub async fn enable(&self) -> Result<()> {
        self.send_unit_cmd(|reply| DriverCommand::Enable { reply })
            .await
    }

    /// Returns the latest driver snapshot, if registered.
    pub async fn snapshot(&self) -> Option<DriverSnapshot> {
        let guard = self.inner.read().await;
        guard.as_ref().map(|i| i.telemetry_rx.borrow().clone())
    }

    async fn shutdown_inner(inner: ClaInner) {
        let _ = inner.cmd_tx.send(DriverCommand::Shutdown).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), inner.driver_handle).await;
        inner.tasks.shutdown().await;
        inner.sink.unregister().await;
    }
}

#[async_trait]
impl Cla for BluetoothCsclCla {
    async fn on_register(
        &self,
        sink: Box<dyn Sink>,
        node_ids: &[NodeId],
        max_bundle_size: Option<NonZeroU64>,
    ) {
        let previous = self.inner.write().await.take();
        if let Some(prev) = previous {
            Self::shutdown_inner(prev).await;
        }

        let mut cfg = self.config.clone();
        if cfg.local_node_id.is_none()
            && let Some(first) = node_ids.first()
        {
            cfg.local_node_id = Some(first.to_string());
        }

        let configured_local = cfg.cscl.effective_local_mru();
        let effective_local_mru = max_bundle_size
            .and_then(|n| u16::try_from(n.get()).ok())
            .map_or(configured_local, |cap| configured_local.min(cap).max(1));

        let sink_arc: Arc<dyn Sink> = Arc::from(sink);
        let tasks = Arc::new(TaskPool::new());
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (telemetry_tx, telemetry_rx) = watch::channel(DriverSnapshot::default());
        let initial_disabled = self.initial_disabled.load(Ordering::Acquire);

        let driver = Driver::new(
            cfg,
            effective_local_mru,
            Arc::clone(&sink_arc),
            Arc::clone(&tasks),
            Arc::clone(&self.transport),
            cmd_tx.clone(),
            cmd_rx,
            telemetry_tx,
            initial_disabled,
        );

        let driver_handle = tokio::spawn(driver.run());

        let mut guard = self.inner.write().await;
        *guard = Some(ClaInner {
            sink: sink_arc,
            tasks,
            cmd_tx,
            telemetry_rx,
            driver_handle,
        });

        info!(
            effective_local_mru,
            initial_disabled, "BluetoothCsclCla registered with BPA"
        );
    }

    async fn on_unregister(&self) {
        let inner = self.inner.write().await.take();
        if let Some(inner) = inner {
            Self::shutdown_inner(inner).await;
            info!("BluetoothCsclCla unregistered from BPA");
        }
    }

    async fn forward(
        &self,
        _queue: Option<u32>,
        cla_addr: &ClaAddress,
        _bundle_id: &Id,
        total_len: u64,
        stream: &mut (dyn Receiver<Segment> + '_),
    ) -> ClaResult<ForwardBundleResult> {
        let max_tx = u64::from(self.config.cscl.effective_max_tx_mru());
        if total_len > max_tx {
            debug!(
                total_len,
                max_tx, "Bundle exceeds Bluetooth CSCL max_tx_mru; rejecting forward"
            );
            return Ok(ForwardBundleResult::NoNeighbour);
        }

        let Some(mac) = cla_address_to_mac(cla_addr) else {
            return Ok(ForwardBundleResult::NoNeighbour);
        };

        let bundle_bytes = buffer_stream(stream, total_len)
            .await
            .map_err(Error::Buffer)?;

        let cmd_tx = self.cmd_tx().await?;
        let (reply_tx, reply_rx) = oneshot::channel();
        cmd_tx
            .send(DriverCommand::ForwardBundle {
                mac,
                data: bundle_bytes,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::DriverClosed)?;

        let ack_budget = if self.config.cscl.ack_enabled {
            self.config
                .cscl
                .ack_rto
                .saturating_mul(u32::from(self.config.cscl.ack_max_retries).saturating_add(1))
        } else {
            Duration::ZERO
        };
        let timeout = self
            .config
            .connect_timeout
            .saturating_add(ack_budget)
            .saturating_add(Duration::from_secs(2));
        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(res)) => Ok(res?),
            Ok(Err(_)) => Err(Error::DriverClosed.into()),
            Err(_) => Err(Error::Timeout.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{DEFAULT_BT_CSCL_MRU, PeerEntry, mac_to_cla_address};
    use crate::transport::{BtBoxStream, InboundConnection};
    use bytes::Bytes;
    use dtnpm_cscl::{CsclSession, CsclSessionConfig, CsclSessionHandler};
    use hardy_bpa::cla::{Acceptance, Result as BpaResult, TransferOutcome};
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::Mutex;

    struct MockTransport {
        inbound_rx: Mutex<Option<mpsc::Receiver<InboundConnection>>>,
        outbound_streams: Mutex<Vec<BtBoxStream>>,
        fail_dials: AtomicBool,
        silenced: AtomicBool,
        stopped: AtomicBool,
        dial_count: AtomicUsize,
    }

    impl MockTransport {
        fn new(inbound_rx: mpsc::Receiver<InboundConnection>, outbound: Vec<BtBoxStream>) -> Self {
            Self {
                inbound_rx: Mutex::new(Some(inbound_rx)),
                outbound_streams: Mutex::new(outbound),
                fail_dials: AtomicBool::new(false),
                silenced: AtomicBool::new(false),
                stopped: AtomicBool::new(false),
                dial_count: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl BluetoothTransport for MockTransport {
        async fn start(&self, _cfg: &Config) -> Result<mpsc::Receiver<InboundConnection>> {
            self.inbound_rx
                .lock()
                .await
                .take()
                .ok_or_else(|| Error::Bluetooth("already started".to_string()))
        }

        async fn stop(&self) {
            self.stopped.store(true, Ordering::Release);
        }

        fn set_silenced(&self, silenced: bool) {
            self.silenced.store(silenced, Ordering::Release);
        }

        async fn connect_peer(&self, _mac: &str, _cfg: &Config) -> Result<BtBoxStream> {
            self.dial_count.fetch_add(1, Ordering::AcqRel);
            if self.fail_dials.load(Ordering::Acquire) {
                return Err(Error::Bluetooth("mock dial failure".to_string()));
            }
            let mut guard = self.outbound_streams.lock().await;
            if guard.is_empty() {
                Err(Error::Bluetooth("no mock outbound stream".to_string()))
            } else {
                Ok(guard.remove(0))
            }
        }
    }

    struct MockSink {
        dispatched: Mutex<Vec<Bytes>>,
        added_peers: Mutex<Vec<(ClaAddress, Vec<NodeId>)>>,
        removed_peers: Mutex<Vec<ClaAddress>>,
    }

    impl MockSink {
        fn new() -> Self {
            Self {
                dispatched: Mutex::new(Vec::new()),
                added_peers: Mutex::new(Vec::new()),
                removed_peers: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl Sink for MockSink {
        async fn unregister(&self) {}

        async fn dispatch(
            &self,
            _peer: Option<&NodeId>,
            _peer_addr: Option<&ClaAddress>,
            bundle: &mut dyn Receiver<Segment>,
        ) -> BpaResult<Acceptance> {
            let mut buf = Vec::new();
            while let Ok(seg) = bundle.recv().await {
                match seg {
                    Segment::Next(chunk) => buf.extend_from_slice(&chunk),
                    Segment::Final(chunk) => {
                        buf.extend_from_slice(&chunk);
                        break;
                    }
                }
            }
            self.dispatched.lock().await.push(Bytes::from(buf));
            Ok(Acceptance::Accepted)
        }

        async fn add_peer(&self, cla_addr: ClaAddress, node_ids: &[NodeId]) -> BpaResult<bool> {
            self.added_peers
                .lock()
                .await
                .push((cla_addr, node_ids.to_vec()));
            Ok(true)
        }

        async fn remove_peer(&self, cla_addr: &ClaAddress) -> BpaResult<bool> {
            self.removed_peers.lock().await.push(cla_addr.clone());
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

    struct DummyPeerHandler {
        received: Mutex<Vec<Bytes>>,
    }

    impl CsclSessionHandler for DummyPeerHandler {
        fn on_bundle(&self, payload: Bytes) -> dtnpm_cscl::session::BoxFuture<'_, bool> {
            Box::pin(async move {
                self.received.lock().await.push(payload);
                true
            })
        }
    }

    fn test_bundle_id() -> Id {
        Id {
            source: "dtn://pc/".parse().expect("valid eid"),
            timestamp: hardy_bpv7::creation_timestamp::CreationTimestamp::now(),
            fragment_info: None,
        }
    }

    #[tokio::test]
    async fn test_bluetooth_cla_bidirectional_with_mock_transport() {
        let (cla_stream, peer_stream) = tokio::io::duplex(64 * 1024);
        let (_inbound_tx, inbound_rx) = mpsc::channel(4);

        let transport = Arc::new(MockTransport::new(inbound_rx, vec![Box::new(cla_stream)]));

        let peer_mac = "04:29:2E:CF:DF:B4";
        let peer_node: NodeId = "dtn://phone/".parse().expect("valid node id");
        let cfg = Config {
            local_node_id: Some("dtn://pc/".to_string()),
            session_idle_close: None,
            peers: vec![PeerEntry {
                mac: peer_mac.to_string(),
                node_id: Some(peer_node.clone()),
                enabled: true,
            }],
            ..Default::default()
        };

        let cla = BluetoothCsclCla::with_transport(
            cfg,
            Arc::clone(&transport) as Arc<dyn BluetoothTransport>,
        );
        let sink = Arc::new(MockSink::new());
        let sink_box: Box<dyn Sink> = Box::new(SinkForwarder(Arc::clone(&sink)));
        let local_node: NodeId = "dtn://pc/".parse().expect("valid node id");

        cla.on_register(sink_box, &[local_node], None).await;

        let peer_handler = Arc::new(DummyPeerHandler {
            received: Mutex::new(Vec::new()),
        });
        let peer_sess = CsclSession::start(
            peer_stream,
            CsclSessionConfig {
                local_node_eid: Some("dtn://phone/".to_string()),
                ..Default::default()
            },
            Arc::clone(&peer_handler) as Arc<dyn CsclSessionHandler>,
        );

        let cla_addr = mac_to_cla_address(peer_mac);
        let payload = Bytes::from_static(b"bundle-pc-to-phone");
        let mut stream = payload.clone();
        let res = cla
            .forward(
                None,
                &cla_addr,
                &test_bundle_id(),
                u64::try_from(payload.len()).expect("len fits u64"),
                &mut stream,
            )
            .await
            .expect("forward should succeed");
        assert!(matches!(res, ForwardBundleResult::Sent));
        assert_eq!(peer_handler.received.lock().await.as_slice(), &[payload]);

        let inbound_payload = Bytes::from_static(b"bundle-phone-to-pc");
        peer_sess
            .send_bundle(inbound_payload.clone())
            .await
            .expect("phone to pc send should succeed");

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(sink.dispatched.lock().await.as_slice(), &[inbound_payload]);

        peer_sess.close().await;
        cla.on_unregister().await;
        assert!(transport.stopped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn test_inbound_dynamic_peer_discovery_and_removal_on_close() {
        let (cla_stream, peer_stream) = tokio::io::duplex(64 * 1024);
        let (inbound_tx, inbound_rx) = mpsc::channel(4);
        let transport = Arc::new(MockTransport::new(inbound_rx, vec![]));

        let cfg = Config {
            local_node_id: Some("dtn://pc/".to_string()),
            session_idle_close: None,
            ..Default::default()
        };
        let cla = BluetoothCsclCla::with_transport(cfg, transport);
        let sink = Arc::new(MockSink::new());
        let local_node: NodeId = "dtn://pc/".parse().expect("valid node id");
        cla.on_register(
            Box::new(SinkForwarder(Arc::clone(&sink))),
            &[local_node],
            None,
        )
        .await;

        inbound_tx
            .send(InboundConnection {
                peer_mac: "11:22:33:44:55:66".to_string(),
                stream: Box::new(cla_stream),
            })
            .await
            .expect("send inbound");

        let peer_sess = CsclSession::start(
            peer_stream,
            CsclSessionConfig {
                local_node_eid: Some("dtn://dynamic-phone/".to_string()),
                ..Default::default()
            },
            Arc::new(DummyPeerHandler {
                received: Mutex::new(Vec::new()),
            }),
        );

        tokio::time::sleep(Duration::from_millis(100)).await;
        let added = sink.added_peers.lock().await;
        assert!(!added.is_empty());
        assert_eq!(added[0].0, mac_to_cla_address("11:22:33:44:55:66"));
        drop(added);

        peer_sess.close().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            sink.removed_peers.lock().await.as_slice(),
            &[mac_to_cla_address("11:22:33:44:55:66")]
        );

        cla.on_unregister().await;
    }

    #[tokio::test]
    async fn test_lifecycle_boot_disabled_enable_pause_resume_and_backoff() {
        let (_inbound_tx, inbound_rx) = mpsc::channel(4);
        let transport = Arc::new(MockTransport::new(inbound_rx, vec![]));
        transport.fail_dials.store(true, Ordering::Release);

        let peer_mac = "AA:BB:CC:DD:EE:FF";
        let cfg = Config {
            local_node_id: Some("dtn://pc/".to_string()),
            session_idle_close: None,
            peers: vec![PeerEntry {
                mac: peer_mac.to_string(),
                node_id: Some("dtn://peer/".parse().expect("valid eid")),
                enabled: true,
            }],
            ..Default::default()
        };

        let cla = BluetoothCsclCla::with_transport(
            cfg,
            Arc::clone(&transport) as Arc<dyn BluetoothTransport>,
        );
        cla.set_initial_paused(true);

        let sink = Arc::new(MockSink::new());
        let local_node: NodeId = "dtn://pc/".parse().expect("valid node id");
        cla.on_register(
            Box::new(SinkForwarder(Arc::clone(&sink))),
            &[local_node],
            None,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        assert!(transport.silenced.load(Ordering::Acquire));
        assert!(matches!(
            cla.connect_peer(peer_mac, None).await,
            Err(Error::PausedOrDisabled)
        ));

        // Enabling alone must activate a CLA that booted disabled.
        cla.enable().await.expect("enable should succeed");
        assert!(!transport.silenced.load(Ordering::Acquire));

        // First failed dial triggers exponential backoff; second immediate dial is skipped.
        assert!(cla.connect_peer(peer_mac, None).await.is_err());
        assert_eq!(transport.dial_count.load(Ordering::Acquire), 1);
        assert!(matches!(
            cla.connect_peer(peer_mac, None).await,
            Err(Error::BackoffActive(_))
        ));
        assert_eq!(transport.dial_count.load(Ordering::Acquire), 1);

        // Pause resets backoff and silences transport; resume un-silences.
        cla.pause().await.expect("pause ok");
        assert!(transport.silenced.load(Ordering::Acquire));
        cla.resume().await.expect("resume ok");
        assert!(!transport.silenced.load(Ordering::Acquire));
        assert!(cla.connect_peer(peer_mac, None).await.is_err());
        assert_eq!(transport.dial_count.load(Ordering::Acquire), 2);

        // Oversized bundle and invalid MAC return NoNeighbour.
        let mut big = Bytes::from(vec![0x11; 32]);
        let over_res = cla
            .forward(
                None,
                &mac_to_cla_address(peer_mac),
                &test_bundle_id(),
                u64::from(DEFAULT_BT_CSCL_MRU) + 1,
                &mut big,
            )
            .await
            .expect("oversized forward returns Ok(NoNeighbour)");
        assert!(matches!(over_res, ForwardBundleResult::NoNeighbour));

        let mut small = Bytes::from_static(b"hi");
        let bad_addr = ClaAddress::Private(Bytes::from_static(b"not-a-mac"));
        let bad_res = cla
            .forward(None, &bad_addr, &test_bundle_id(), 2, &mut small)
            .await
            .expect("invalid mac returns Ok(NoNeighbour)");
        assert!(matches!(over_res, ForwardBundleResult::NoNeighbour));
        assert!(matches!(bad_res, ForwardBundleResult::NoNeighbour));

        cla.on_unregister().await;
    }

    #[tokio::test]
    async fn test_disabled_static_peer_rejected_inbound_and_hello_cannot_spoof_node_id() {
        let disabled_mac = "AA:BB:CC:DD:EE:01";
        let pinned_mac = "AA:BB:CC:DD:EE:02";
        let unknown_mac = "AA:BB:CC:DD:EE:99";
        let phone_node: NodeId = "dtn://phone/".parse().expect("valid eid");
        let gateway_node: NodeId = "dtn://gateway/".parse().expect("valid eid");

        let (inbound_tx, inbound_rx) = mpsc::channel(8);
        let transport = Arc::new(MockTransport::new(inbound_rx, vec![]));

        let cfg = Config {
            local_node_id: Some("dtn://pc/".to_string()),
            session_idle_close: None,
            peers: vec![
                PeerEntry {
                    mac: disabled_mac.to_string(),
                    node_id: Some("dtn://disabled/".parse().expect("valid eid")),
                    enabled: false,
                },
                PeerEntry {
                    mac: pinned_mac.to_string(),
                    node_id: Some(phone_node.clone()),
                    enabled: true,
                },
            ],
            ..Default::default()
        };

        let cla = BluetoothCsclCla::with_transport(cfg, transport);
        let sink = Arc::new(MockSink::new());
        let local_node: NodeId = "dtn://pc/".parse().expect("valid eid");
        cla.on_register(
            Box::new(SinkForwarder(Arc::clone(&sink))),
            &[local_node],
            None,
        )
        .await;

        // 1. Disabled static peer (enabled: false) must be rejected on inbound connection
        let (cla_stream_dis, peer_stream_dis) = tokio::io::duplex(16 * 1024);
        inbound_tx
            .send(InboundConnection {
                peer_mac: disabled_mac.to_string(),
                stream: Box::new(cla_stream_dis),
            })
            .await
            .expect("send disabled inbound");
        let _dis_sess = CsclSession::start(
            peer_stream_dis,
            CsclSessionConfig {
                local_node_eid: Some("dtn://disabled/".to_string()),
                ..Default::default()
            },
            Arc::new(DummyPeerHandler {
                received: Mutex::new(Vec::new()),
            }),
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
        let snap = cla.snapshot().await.expect("snapshot available");
        assert!(
            !snap.connected_peers.contains(&disabled_mac.to_string()),
            "disabled static peer must be rejected inbound; connected={:?}",
            snap.connected_peers
        );

        // 2. Unknown peer must be rejected inbound by default when static peers are configured
        let (cla_stream_unk, _peer_stream_unk) = tokio::io::duplex(16 * 1024);
        inbound_tx
            .send(InboundConnection {
                peer_mac: unknown_mac.to_string(),
                stream: Box::new(cla_stream_unk),
            })
            .await
            .expect("send unknown inbound");
        tokio::time::sleep(Duration::from_millis(80)).await;
        let snap = cla.snapshot().await.expect("snapshot available");
        assert!(
            !snap.connected_peers.contains(&unknown_mac.to_string()),
            "unknown peer must be rejected when static peers are configured; connected={:?}",
            snap.connected_peers
        );

        // 3. Enabled pinned peer (node_id = dtn://phone/) sending FRAME_HELLO("dtn://gateway/")
        //    must NOT register dtn://gateway/ with the BPA sink!
        let (cla_stream_pin, peer_stream_pin) = tokio::io::duplex(16 * 1024);
        inbound_tx
            .send(InboundConnection {
                peer_mac: pinned_mac.to_string(),
                stream: Box::new(cla_stream_pin),
            })
            .await
            .expect("send pinned inbound");
        let pin_sess = CsclSession::start(
            peer_stream_pin,
            CsclSessionConfig {
                local_node_eid: Some("dtn://gateway/".to_string()),
                ..Default::default()
            },
            Arc::new(DummyPeerHandler {
                received: Mutex::new(Vec::new()),
            }),
        );
        tokio::time::sleep(Duration::from_millis(120)).await;

        let added = sink.added_peers.lock().await.clone();
        assert!(
            !added.iter().any(|(_, nids)| nids.contains(&gateway_node)),
            "pinned peer sending FRAME_HELLO(\"dtn://gateway/\") must NOT register dtn://gateway/; added={added:?}"
        );

        pin_sess.close().await;
        cla.on_unregister().await;

        // 4. With explicit allow_unknown_peers=true, unknown MAC is accepted while disabled
        //    static peer remains rejected.
        let (inbound_tx2, inbound_rx2) = mpsc::channel(8);
        let transport2 = Arc::new(MockTransport::new(inbound_rx2, vec![]));
        let cfg2 = Config {
            local_node_id: Some("dtn://pc/".to_string()),
            session_idle_close: None,
            peers: vec![PeerEntry {
                mac: disabled_mac.to_string(),
                node_id: Some("dtn://disabled/".parse().expect("valid eid")),
                enabled: false,
            }],
            ..Default::default()
        };
        let cla2 =
            BluetoothCsclCla::with_transport(cfg2, transport2).with_allow_unknown_peers(true);
        let sink2 = Arc::new(MockSink::new());
        let local_node2: NodeId = "dtn://pc/".parse().expect("valid eid");
        cla2.on_register(
            Box::new(SinkForwarder(Arc::clone(&sink2))),
            &[local_node2],
            None,
        )
        .await;

        let (cla_dis2, _peer_dis2) = tokio::io::duplex(16 * 1024);
        inbound_tx2
            .send(InboundConnection {
                peer_mac: disabled_mac.to_string(),
                stream: Box::new(cla_dis2),
            })
            .await
            .expect("send disabled inbound 2");

        let (cla_unk2, peer_unk2) = tokio::io::duplex(16 * 1024);
        inbound_tx2
            .send(InboundConnection {
                peer_mac: unknown_mac.to_string(),
                stream: Box::new(cla_unk2),
            })
            .await
            .expect("send unknown inbound 2");
        let unk_sess = CsclSession::start(
            peer_unk2,
            CsclSessionConfig {
                local_node_eid: Some("dtn://visitor/".to_string()),
                ..Default::default()
            },
            Arc::new(DummyPeerHandler {
                received: Mutex::new(Vec::new()),
            }),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        let snap2 = cla2.snapshot().await.expect("snapshot available");
        assert!(!snap2.connected_peers.contains(&disabled_mac.to_string()));
        assert!(snap2.connected_peers.contains(&unknown_mac.to_string()));

        unk_sess.close().await;
        cla2.on_unregister().await;
    }

    struct SinkForwarder(Arc<MockSink>);

    #[async_trait]
    impl Sink for SinkForwarder {
        async fn unregister(&self) {
            self.0.unregister().await;
        }
        async fn dispatch(
            &self,
            peer: Option<&NodeId>,
            peer_addr: Option<&ClaAddress>,
            bundle: &mut dyn Receiver<Segment>,
        ) -> BpaResult<Acceptance> {
            self.0.dispatch(peer, peer_addr, bundle).await
        }
        async fn add_peer(&self, cla_addr: ClaAddress, node_ids: &[NodeId]) -> BpaResult<bool> {
            self.0.add_peer(cla_addr, node_ids).await
        }
        async fn remove_peer(&self, cla_addr: &ClaAddress) -> BpaResult<bool> {
            self.0.remove_peer(cla_addr).await
        }
        async fn transfer_outcome(
            &self,
            bundle_id: &Id,
            outcome: TransferOutcome,
        ) -> BpaResult<()> {
            self.0.transfer_outcome(bundle_id, outcome).await
        }
    }
}
