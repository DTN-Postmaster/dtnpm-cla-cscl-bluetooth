# ADR 0002: Bluetooth Transport Timeouts, Backoff, and Session Security

## Status
Accepted (Aligned with `dtnpm/adr/0026-cla-lifecycle-invariants-and-lossless-config-persistence.md`)

## Context
Bluetooth RFCOMM/SPP links on mobile devices are intermittent and subject to pairing requirements, out-of-range stalls, and idle battery constraints.

## Decision
1. **Fail-Closed Link Authentication**: `require-authentication` defaults to `true`, requiring Bluetooth link-layer pairing before BlueZ accepts RFCOMM/SPP sessions.
2. **Bounded Channels & Session Capacity**: Driver command channels (`64`), inbound listener queues (`16`), CSCL dispatch channels (`32`), and concurrent active sessions (`max-sessions`, default `16`) are strictly bounded; non-static peer state, dial locks, and backoff entries are evicted on session close.
3. **Strict Timeouts & Idle Teardown**: Outbound RFCOMM dials are bounded by `connect-timeout` (default `30s`), `forward()` waits up to `connect_timeout + ack_rto * (ack_max_retries + 1) + 2s`, and inactive RFCOMM sessions close after `session-idle-close` (default `25s`).
4. **Exponential Backoff with Jitter**: Failed outbound Bluetooth dials record per-peer exponential backoff with jitter (`dtnpm_core::backoff::ExponentialBackoff`), reset on successful connect or on `pause`/`disable`/`resume`/`enable`/`abort`.
5. **Zero-Panic Policy**: All library code forbids `unwrap()` and `panic!()`.

## Consequences
- Unpaired devices cannot inject CSCL frames into the BPA.
- Unreachable peers cannot trigger dial storms or unbounded memory growth.
