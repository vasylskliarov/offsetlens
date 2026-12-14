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

The terminal test above uses a Unix PTY. On Windows x64, use CPython 3.12 and the ConPTY test instead.

```powershell
python -m pip install --only-binary=:all: --require-hashes -r scripts/windows-test.txt
python scripts/windows_terminal.py .\target\release\offsetlens.exe
```

For changes to sampling or measurement, [run the disposable broker](docs/reproduce.md) and include the comparison results. Keep all producers and consumers in the fixture. Include a regression test and explain changes to public output or dependencies.

## Maintainer

[Vasyl Skliarov](https://github.com/vasylskliarov) develops OffsetLens. For collaboration, email [skliarov.dev@gmail.com](mailto:skliarov.dev@gmail.com). Please use the [private reporting channel](SECURITY.md) for security issues.
