//! Bluetooth RFCOMM/SPP CSCL-02 Convergence Layer Adapter for DTN Postmaster.

pub mod cla;
pub mod config;
pub mod driver;
pub mod error;
pub mod transport;

pub use cla::BluetoothCsclCla;
pub use config::{
    Config, CsclConfig, DEFAULT_BT_CSCL_MRU, DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_MAX_CONNECT_WAITERS_PER_DIAL, DEFAULT_MAX_PENDING_FORWARDS_PER_DIAL,
    DEFAULT_MAX_SESSIONS, DEFAULT_SERVICE_NAME, DEFAULT_SESSION_IDLE_CLOSE, DEFAULT_SPP_UUID,
    PeerEntry, cla_address_to_mac, is_valid_mac, mac_to_cla_address, normalize_mac,
};
pub use driver::DriverSnapshot;
pub use error::{Error, Result};
pub use transport::{BluerTransport, BluetoothTransport, BtBoxStream, BtStream, InboundConnection};
