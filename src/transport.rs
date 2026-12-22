//! Bluetooth RFCOMM/SPP transport abstraction and BlueZ (`bluer`) implementation.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use futures::StreamExt;
use hardy_bpa::async_trait;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Mutex, mpsc, oneshot};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::config::{Config, normalize_mac};
use crate::error::{Error, Result};

/// Trait alias for a bidirectional async byte stream.
pub trait BtStream: AsyncRead + AsyncWrite + Unpin + Send + 'static {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> BtStream for T {}

/// Boxed bidirectional Bluetooth stream.
pub type BtBoxStream = Box<dyn BtStream>;

/// An accepted inbound RFCOMM connection.
pub struct InboundConnection {
    pub peer_mac: String,
    pub stream: BtBoxStream,
}

/// Abstract Bluetooth RFCOMM transport (BlueZ in production, `tokio::io::duplex` in tests).
#[async_trait]
pub trait BluetoothTransport: Send + Sync + 'static {
    /// Starts the transport (e.g. registers BlueZ SPP profile) and returns a bounded receiver
    /// for incoming RFCOMM connections.
    async fn start(&self, cfg: &Config) -> Result<mpsc::Receiver<InboundConnection>>;

    /// Stops the transport and releases any registered BlueZ profile/listener handles.
    async fn stop(&self);

    /// Updates whether inbound connections should be rejected at the transport layer.
    fn set_silenced(&self, _silenced: bool) {}

    /// Dials a remote Bluetooth device by MAC address and returns an RFCOMM stream.
    async fn connect_peer(&self, mac: &str, cfg: &Config) -> Result<BtBoxStream>;
}

/// Production BlueZ RFCOMM/SPP transport powered by `bluer`.
#[derive(Default)]
pub struct BluerTransport {
    state: Mutex<Option<BluerState>>,
    silenced: Arc<AtomicBool>,
    next_dial_id: AtomicU64,
}

struct PendingDial {
    id: u64,
    tx: oneshot::Sender<BtBoxStream>,
}

struct BluerState {
    session: bluer::Session,
    pending_dials: Arc<Mutex<HashMap<String, PendingDial>>>,
    profile_task: tokio::task::JoinHandle<()>,
}

impl BluerTransport {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl BluetoothTransport for BluerTransport {
    async fn start(&self, cfg: &Config) -> Result<mpsc::Receiver<InboundConnection>> {
        let mut guard = self.state.lock().await;
        if let Some(existing) = guard.take() {
            existing.profile_task.abort();
        }

        let uuid: Uuid = cfg.spp_uuid.parse().map_err(|e| {
            Error::InvalidConfig(format!("invalid spp_uuid '{}': {e}", cfg.spp_uuid))
        })?;

        let session = bluer::Session::new()
            .await
            .map_err(|e| Error::Bluetooth(format!("failed to connect to BlueZ D-Bus: {e}")))?;

        let profile = bluer::rfcomm::Profile {
            uuid,
            name: Some(cfg.service_name.clone()),
            require_authentication: Some(cfg.require_authentication),
            require_authorization: Some(false),
            auto_connect: Some(true),
            ..Default::default()
        };

        let mut handle = session
            .register_profile(profile)
            .await
            .map_err(|e| Error::Bluetooth(format!("failed to register SPP profile: {e}")))?;

        info!(
            uuid = %uuid,
            service_name = %cfg.service_name,
            "Registered BlueZ SPP RFCOMM profile"
        );

        let (inbound_tx, inbound_rx) = mpsc::channel::<InboundConnection>(16);
        let pending_dials: Arc<Mutex<HashMap<String, PendingDial>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let dials_clone = Arc::clone(&pending_dials);
        let listen_enabled = cfg.listen;
        let silenced = Arc::clone(&self.silenced);

        let profile_task = tokio::spawn(async move {
            while let Some(req) = handle.next().await {
                let mac = normalize_mac(&req.device().to_string());
                debug!(peer_mac = %mac, "BlueZ SPP NewConnection request");

                if silenced.load(Ordering::Acquire) {
                    debug!(peer_mac = %mac, "Rejecting RFCOMM connection (CLA paused/disabled)");
                    req.reject(bluer::rfcomm::ReqError::Rejected);
                    continue;
                }

                let waiter = {
                    let mut d = dials_clone.lock().await;
                    d.remove(&mac)
                };

                if waiter.is_none() && !listen_enabled {
                    debug!(peer_mac = %mac, "Rejecting inbound RFCOMM connection (listen=false)");
                    req.reject(bluer::rfcomm::ReqError::Rejected);
                    continue;
                }

                match req.accept() {
                    Ok(stream) => {
                        let boxed: BtBoxStream = Box::new(stream);
                        if let Some(pending) = waiter {
                            if pending.tx.send(boxed).is_err() {
                                debug!(peer_mac = %mac, "Outbound dial waiter dropped before stream delivery");
                            }
                        } else if inbound_tx
                            .send(InboundConnection {
                                peer_mac: mac.clone(),
                                stream: boxed,
                            })
                            .await
                            .is_err()
                        {
                            debug!("Inbound RFCOMM channel closed; stopping profile loop");
                            break;
                        }
                    }
                    Err(e) => {
                        warn!(peer_mac = %mac, "Failed to accept RFCOMM stream: {e}");
                    }
                }
            }
            debug!("BlueZ SPP profile loop exited");
        });

        *guard = Some(BluerState {
            session,
            pending_dials,
            profile_task,
        });

        Ok(inbound_rx)
    }

    async fn stop(&self) {
        let existing = self.state.lock().await.take();
        if let Some(state) = existing {
            state.profile_task.abort();
            let mut dials = state.pending_dials.lock().await;
            dials.clear();
        }
    }

    fn set_silenced(&self, silenced: bool) {
        self.silenced.store(silenced, Ordering::Release);
    }

    async fn connect_peer(&self, mac: &str, cfg: &Config) -> Result<BtBoxStream> {
        let norm_mac = normalize_mac(mac);
        let addr: bluer::Address = norm_mac
            .parse()
            .map_err(|_| Error::InvalidMacAddress(mac.to_string()))?;
        let uuid: Uuid = cfg.spp_uuid.parse().map_err(|e| {
            Error::InvalidConfig(format!("invalid spp_uuid '{}': {e}", cfg.spp_uuid))
        })?;

        let (session, pending_dials) = {
            let guard = self.state.lock().await;
            let state = guard.as_ref().ok_or(Error::NotRegistered)?;
            (state.session.clone(), Arc::clone(&state.pending_dials))
        };

        let adapter = match cfg.adapter {
            Some(ref name) => session
                .adapter(name)
                .map_err(|e| Error::Bluetooth(format!("adapter '{name}' error: {e}")))?,
            None => session
                .default_adapter()
                .await
                .map_err(|e| Error::Bluetooth(format!("default Bluetooth adapter error: {e}")))?,
        };

        let device = adapter
            .device(addr)
            .map_err(|e| Error::Bluetooth(format!("device '{norm_mac}' error: {e}")))?;

        let dial_id = self.next_dial_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut d = pending_dials.lock().await;
            if d.get(&norm_mac).is_some_and(|p| !p.tx.is_closed()) {
                return Err(Error::Bluetooth(format!(
                    "dial already in progress for {norm_mac}"
                )));
            }
            d.insert(norm_mac.clone(), PendingDial { id: dial_id, tx });
        }

        struct PendingDialGuard {
            pending_dials: Arc<Mutex<HashMap<String, PendingDial>>>,
            mac: String,
            dial_id: u64,
        }

        impl Drop for PendingDialGuard {
            fn drop(&mut self) {
                if let Ok(mut d) = self.pending_dials.try_lock() {
                    if d.get(&self.mac).is_some_and(|p| p.id == self.dial_id) {
                        d.remove(&self.mac);
                    }
                } else {
                    let pending_dials = Arc::clone(&self.pending_dials);
                    let mac = self.mac.clone();
                    let dial_id = self.dial_id;
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        handle.spawn(async move {
                            let mut d = pending_dials.lock().await;
                            if d.get(&mac).is_some_and(|p| p.id == dial_id) {
                                d.remove(&mac);
                            }
                        });
                    }
                }
            }
        }

        let _guard = PendingDialGuard {
            pending_dials: Arc::clone(&pending_dials),
            mac: norm_mac.clone(),
            dial_id,
        };

        let connect_fut = device.connect_profile(&uuid);
        let res = tokio::time::timeout(cfg.connect_timeout, async {
            connect_fut.await.map_err(|e| {
                Error::Bluetooth(format!("connect_profile({norm_mac}) failed: {e}"))
            })?;
            rx.await.map_err(|_| {
                Error::Bluetooth(format!("profile stream channel closed for {norm_mac}"))
            })
        })
        .await;

        match res {
            Ok(inner) => inner,
            Err(_) => Err(Error::Timeout),
        }
    }
}
