//! Configuration schema and MAC address helpers for `dtnpm-cla-cscl-bluetooth`.

use std::time::Duration;

use bytes::Bytes;
use hardy_bpa::cla::ClaAddress;
use hardy_bpv7::eid::NodeId;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

pub use dtnpm_cscl::{CsclConfig, DEFAULT_BT_CSCL_MRU};

/// Standard Bluetooth Serial Port Profile (SPP) UUID.
pub const DEFAULT_SPP_UUID: &str = "00001101-0000-1000-8000-00805f9b34fb";

/// Default SDP service name advertised by the Bluetooth listener.
pub const DEFAULT_SERVICE_NAME: &str = "DtnPostmaster";

/// Default connect timeout for outbound RFCOMM dials.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Default session idle-close timeout (matches `BluetoothClassicAdapter.DEFAULT_SESSION_IDLE_CLOSE_MS`).
pub const DEFAULT_SESSION_IDLE_CLOSE: Duration = Duration::from_secs(25);

/// Normalizes a Bluetooth MAC address by trimming whitespace and uppercasing ASCII hex digits.
#[must_use]
pub fn normalize_mac(mac: &str) -> String {
    mac.trim().to_ascii_uppercase()
}

/// Validates a Bluetooth MAC address in `AA:BB:CC:DD:EE:FF` format.
#[must_use]
pub fn is_valid_mac(mac: &str) -> bool {
    let norm = normalize_mac(mac);
    let mut parts = norm.split(':');
    let mut count = 0usize;
    for part in &mut parts {
        count += 1;
        if part.len() != 2 || !part.chars().all(|c| c.is_ascii_hexdigit()) {
            return false;
        }
    }
    count == 6
}

/// Converts a Bluetooth MAC address into a [`ClaAddress`].
#[must_use]
pub fn mac_to_cla_address(mac: &str) -> ClaAddress {
    ClaAddress::Private(Bytes::from(normalize_mac(mac).into_bytes()))
}

/// Extracts a normalized Bluetooth MAC address from a [`ClaAddress`], if valid.
#[must_use]
pub fn cla_address_to_mac(addr: &ClaAddress) -> Option<String> {
    match addr {
        ClaAddress::Private(bytes) => std::str::from_utf8(bytes)
            .ok()
            .map(normalize_mac)
            .filter(|s| is_valid_mac(s)),
        _ => None,
    }
}

/// Default maximum concurrent RFCOMM sessions.
pub const DEFAULT_MAX_SESSIONS: usize = 16;

/// Default maximum outbound bundle forwards queued per peer while an RFCOMM dial is in flight.
pub const DEFAULT_MAX_PENDING_FORWARDS_PER_DIAL: usize = 32;

/// Default maximum concurrent connect waiters coalesced per in-flight RFCOMM dial.
pub const DEFAULT_MAX_CONNECT_WAITERS_PER_DIAL: usize = 16;

fn default_spp_uuid() -> String {
    DEFAULT_SPP_UUID.to_string()
}

fn default_max_sessions() -> usize {
    DEFAULT_MAX_SESSIONS
}

fn default_max_pending_forwards_per_dial() -> usize {
    DEFAULT_MAX_PENDING_FORWARDS_PER_DIAL
}

fn default_service_name() -> String {
    DEFAULT_SERVICE_NAME.to_string()
}

fn default_true() -> bool {
    true
}

fn default_connect_timeout() -> Duration {
    DEFAULT_CONNECT_TIMEOUT
}

fn default_session_idle_close() -> Option<Duration> {
    Some(DEFAULT_SESSION_IDLE_CLOSE)
}

fn default_bt_cscl_config() -> CsclConfig {
    CsclConfig {
        local_mru: DEFAULT_BT_CSCL_MRU,
        ack_rto: Duration::from_secs(15),
        keepalive_idle: Some(Duration::from_secs(15)),
        ..CsclConfig::default()
    }
}

/// Configured Bluetooth peer mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(Serialize, Deserialize),
    serde(rename_all = "kebab-case")
)]
pub struct PeerEntry {
    /// Bluetooth MAC address (`AA:BB:CC:DD:EE:FF`).
    pub mac: String,

    /// Optional BPv7 Node ID of the peer (e.g. `dtn://phone/`).
    /// When omitted, learned dynamically from `FRAME_HELLO`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub node_id: Option<NodeId>,

    /// Whether this peer is enabled for inbound and outbound connections (default: true).
    #[cfg_attr(feature = "serde", serde(default = "default_true"))]
    pub enabled: bool,
}

/// Configuration for [`crate::BluetoothCsclCla`].
#[derive(Debug, Clone)]
#[cfg_attr(
    feature = "serde",
    derive(Serialize, Deserialize),
    serde(default, rename_all = "kebab-case")
)]
pub struct Config {
    /// Optional BlueZ adapter name (e.g. `"hci0"`). Uses the default adapter when `None`.
    pub adapter: Option<String>,

    /// SPP profile UUID (default: `00001101-0000-1000-8000-00805f9b34fb`).
    #[cfg_attr(feature = "serde", serde(default = "default_spp_uuid"))]
    pub spp_uuid: String,

    /// SDP service name advertised by the listener (default: `DtnPostmaster`).
    #[cfg_attr(feature = "serde", serde(default = "default_service_name"))]
    pub service_name: String,

    /// Whether to accept inbound RFCOMM connections (default: true).
    #[cfg_attr(feature = "serde", serde(default = "default_true"))]
    pub listen: bool,

    /// Require Bluetooth link-layer authentication/pairing (default: true).
    #[cfg_attr(feature = "serde", serde(default = "default_true"))]
    pub require_authentication: bool,

    /// Allow inbound RFCOMM connections from MAC addresses not listed in [`Self::peers`]
    /// (default: `false` when static peers are configured).
    ///
    /// Static peers explicitly marked `enabled: false` are always rejected regardless of this setting.
    #[cfg_attr(feature = "serde", serde(default))]
    pub allow_unknown_peers: bool,

    /// Local BPv7 Node EID URI advertised in `FRAME_HELLO`.
    pub local_node_id: Option<String>,

    /// Outbound RFCOMM dial timeout (default: 30s).
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "dtnpm_core::duration::serde_duration",
            default = "default_connect_timeout"
        )
    )]
    pub connect_timeout: Duration,

    /// Idle close timeout for inactive RFCOMM sessions (default: 25s; `None` disables).
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "dtnpm_core::duration::serde_duration_opt",
            default = "default_session_idle_close"
        )
    )]
    pub session_idle_close: Option<Duration>,

    /// Maximum concurrent active Bluetooth RFCOMM sessions (default: 16).
    #[cfg_attr(feature = "serde", serde(default = "default_max_sessions"))]
    pub max_sessions: usize,

    /// Maximum outbound forwards queued per peer while an RFCOMM dial is in flight (default: 32).
    #[cfg_attr(
        feature = "serde",
        serde(default = "default_max_pending_forwards_per_dial")
    )]
    pub max_pending_forwards_per_dial: usize,

    /// CSCL-02 framing and ARQ settings.
    #[cfg_attr(feature = "serde", serde(default = "default_bt_cscl_config"))]
    pub cscl: CsclConfig,

    /// Static Bluetooth peers.
    #[cfg_attr(feature = "serde", serde(default))]
    pub peers: Vec<PeerEntry>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            adapter: None,
            spp_uuid: default_spp_uuid(),
            service_name: default_service_name(),
            listen: true,
            require_authentication: true,
            allow_unknown_peers: false,
            local_node_id: None,
            connect_timeout: default_connect_timeout(),
            session_idle_close: default_session_idle_close(),
            max_sessions: default_max_sessions(),
            max_pending_forwards_per_dial: default_max_pending_forwards_per_dial(),
            cscl: default_bt_cscl_config(),
            peers: Vec::new(),
        }
    }
}

impl Config {
    /// Returns the effective maximum concurrent sessions (clamped to `>= 1`).
    #[must_use]
    pub const fn effective_max_sessions(&self) -> usize {
        if self.max_sessions == 0 {
            1
        } else {
            self.max_sessions
        }
    }

    /// Returns the effective maximum pending forwards queued per in-flight dial (clamped to `>= 1`).
    #[must_use]
    pub const fn effective_max_pending_forwards_per_dial(&self) -> usize {
        if self.max_pending_forwards_per_dial == 0 {
            1
        } else {
            self.max_pending_forwards_per_dial
        }
    }

    /// Validates configuration fields (`spp_uuid` and static peer MAC addresses).
    pub fn validate(&self) -> crate::error::Result<()> {
        if self.spp_uuid.parse::<uuid::Uuid>().is_err() {
            return Err(crate::error::Error::InvalidConfig(format!(
                "invalid spp_uuid '{}'",
                self.spp_uuid
            )));
        }
        for peer in &self.peers {
            if !is_valid_mac(&peer.mac) {
                return Err(crate::error::Error::InvalidMacAddress(peer.mac.clone()));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mac_normalization_and_validation() {
        assert!(is_valid_mac("04:29:2e:cf:df:b4"));
        assert!(is_valid_mac(" 04:29:2E:CF:DF:B4 "));
        assert!(!is_valid_mac("04:29:2E:CF:DF"));
        assert!(!is_valid_mac("04:29:2E:CF:DF:ZZ"));
        assert_eq!(normalize_mac(" 04:29:2e:cf:df:b4 "), "04:29:2E:CF:DF:B4");

        let addr = mac_to_cla_address("04:29:2e:cf:df:b4");
        assert_eq!(
            cla_address_to_mac(&addr).as_deref(),
            Some("04:29:2E:CF:DF:B4")
        );
    }
}
