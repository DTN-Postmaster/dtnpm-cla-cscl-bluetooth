# Security Policy — `dtnpm-cla-cscl-bluetooth`

## Defaults & Hardening

- **Link Authentication**: `require-authentication` defaults to `true`, requiring Bluetooth link-layer pairing before RFCOMM/SPP sessions are accepted.
- **Bounded Resources**: Active sessions are capped by `max-sessions` (default `16`), and CSCL frame/buffer sizes are bounded by `cscl.local-mru` (`DEFAULT_BT_CSCL_MRU = 16384`).
- **No Unchecked Wire Allocations**: All incoming frames are decoded through `dtnpm_cscl::CsclStreamDecoder` with strict COBS, CRC-16/CCITT-FALSE, and BPv7 `NodeId` validation.
- **Zero-Panic Policy**: Production code forbids `unwrap()` and `panic!()`.

## Reporting a Vulnerability

Please report security issues privately to the `dtn-postmaster` maintainers before public disclosure.
