# Contributing

Open an issue with a minimal synthetic example. Keep cluster identifiers, environment dumps and real records out of issues and pull requests. Report vulnerabilities [privately](SECURITY.md).

Run these checks on stable Rust before opening a pull request.

```sh
cargo fmt --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-features
cargo build --release --locked
python3 scripts/terminal_test.py target/release/offsetlens
```

For changes to sampling or measurement, [run the disposable broker](docs/reproduce.md) and include the comparison results. Keep all producers and consumers in the fixture. Include a regression test and explain changes to public output or dependencies.
