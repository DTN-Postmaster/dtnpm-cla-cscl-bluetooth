# dtnpm-cla-cscl-bluetooth

Bluetooth RFCOMM/SPP Convergence Layer Adapter (CLA) implementing CSCL-02 (`draft-f4jxq-dtn-cscl-02`) for Hardy DTN BPv7 and DTN Postmaster (`dtnpm`).

## Features

- Symmetric COBS-framed CSCL-02 session state machine via [`dtnpm-cscl`](https://github.com/DTN-Postmaster/dtnpm-cscl) (`FRAME_HELLO`, `FRAME_DATA`/`FRAME_ACK`, `FRAME_PING`/`FRAME_PONG`, `FRAME_BACKPRESSURE`).
- BlueZ SPP (`00001101-0000-1000-8000-00805f9b34fb`) RFCOMM listener and on-demand peer dialer via `bluer`.
- Fail-closed Bluetooth pairing authentication (`require-authentication = true` by default).
- Bounded session limits (`max-sessions`), non-blocking actor loop, and exponential backoff with jitter on failed dials.
- Embedded in `dtnpm` under the `cla-bluetooth` feature (`type = "cscl-bluetooth"` in `config.toml`).

## Verification

```bash
cargo fmt --all -- --check
cargo clippy --workspace --lib -- -D warnings -D clippy::unwrap_used -D clippy::panic
cargo test --all-targets
```
