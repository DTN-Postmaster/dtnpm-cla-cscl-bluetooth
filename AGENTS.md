# Agent Guidelines — `dtnpm-cla-cscl-bluetooth`

- Follow `dtnpm-cla-cscl-bluetooth` ADR decisions in `adr/`.
- Library-only crate embedded in `dtnpm` (`cla-bluetooth` feature); do not add an unrequested binary target.
- Zero `unwrap()` or `panic!()` in library code (`-D clippy::unwrap_used -D clippy::panic`).
- Keep `BluetoothTransport` mockable (`tokio::io::duplex`) and run `cargo fmt --all -- --check`, `cargo clippy --workspace --lib -- -D warnings -D clippy::unwrap_used -D clippy::panic`, and `cargo test --all-targets` before finishing changes.
