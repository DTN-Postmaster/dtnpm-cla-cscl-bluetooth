# Contributing to `dtnpm-cla-cscl-bluetooth`

Please run formatting, strict Clippy lints, and all tests before opening a pull request:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --lib -- -D warnings -D clippy::unwrap_used -D clippy::panic
cargo test --all-targets
```
