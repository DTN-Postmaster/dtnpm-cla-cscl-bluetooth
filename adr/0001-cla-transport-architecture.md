# ADR 0001: Bluetooth RFCOMM/SPP CSCL-02 CLA Architecture

## Status
Accepted (Aligned with `dtnpm/adr/0026-cla-lifecycle-invariants-and-lossless-config-persistence.md`)

## Context
DTN Postmaster (`dtnpm`) needs to exchange BPv7 bundles directly over Bluetooth Classic (RFCOMM/SPP) with mobile nodes such as `DTN-Android-Messenger`, using the symmetric CSCL-02 (`draft-f4jxq-dtn-cscl-02`) framing and link-control protocol shared with `dtnpm-cla-mercury-arq`.

## Decision
1. **Library-Only Embedded CLA**: `dtnpm-cla-cscl-bluetooth` is a library crate (`BluetoothCsclCla`) embedded directly into `dtnpm` under the `cla-bluetooth` feature (`type = "cscl-bluetooth"`).
2. **Shared CSCL-02 Layer**: Framing, configuration (`CsclConfig`), and the async `CsclSession` state machine live in the shared `dtnpm-cscl` crate (`DEFAULT_BT_CSCL_MRU = 16384`).
3. **Mockable Transport Abstraction**: `BluetoothTransport` decouples the driver from BlueZ (`BluerTransport` using `bluer` SPP profile `00001101-0000-1000-8000-00805f9b34fb`), enabling deterministic unit testing over `tokio::io::duplex`.
4. **Non-Blocking Driver & Dynamic Peer Discovery**: `Driver` processes commands and inbound RFCOMM connections on a bounded `mpsc` loop, offloads outbound dials to background tasks on `TaskPool`, registers dynamic peers learned from `FRAME_HELLO` via `sink.add_peer()`, and removes non-static peers on `SessionClosed` via `sink.remove_peer()`.
5. **In-Place Lifecycle Reuse (ADR 0026)**: `Driver` and BPA `Sink` registrations are pre-instantiated once (dormant when `enabled = false`) and transitioned in-place on `pause`/`resume`/`disable`/`enable`/`abort`, immediately aborting active sessions, cancelling in-flight dials, and rejecting inbound BlueZ connections when silenced.

## Consequences
- Code duplication with `dtnpm-cla-mercury-arq` is eliminated via `dtnpm-cscl`.
- An unreachable Bluetooth peer dial never stalls inbound connections or other peers.
