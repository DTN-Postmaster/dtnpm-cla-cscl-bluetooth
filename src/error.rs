//! Typed errors for `dtnpm-cla-cscl-bluetooth`.

use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("CLA is not registered with BPA")]
    NotRegistered,
    #[error("CLA driver task has closed")]
    DriverClosed,
    #[error("CLA is paused or disabled")]
    PausedOrDisabled,
    #[error("invalid Bluetooth MAC address: {0}")]
    InvalidMacAddress(String),
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("operation timed out")]
    Timeout,
    #[error("peer dial in backoff for {0:?}")]
    BackoffActive(std::time::Duration),
    #[error("maximum active sessions ({0}) reached")]
    MaxSessionsReached(usize),
    #[error("CSCL session error: {0}")]
    Cscl(#[from] dtnpm_cscl::SessionError),
    #[error("Bluetooth error: {0}")]
    Bluetooth(String),
    #[error("buffer error: {0}")]
    Buffer(#[from] hardy_bpa::stream::BufferError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl From<Error> for hardy_bpa::cla::Error {
    fn from(err: Error) -> Self {
        match err {
            Error::Buffer(e) => Self::from(e),
            other => Self::Internal(Box::new(other)),
        }
    }
}
