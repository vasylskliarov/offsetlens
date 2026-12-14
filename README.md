# OffsetLens
A Rust terminal prototype for narrowing down Kafka consumer lag. It finds where backlog is growing and shows the measured signal without guessing its cause.

## Try it
Requires a current stable Rust toolchain.
```sh
cargo run --locked -- demo
cargo run --locked -- demo --text
cargo test --locked
```
The TUI works best at 80×22 or larger. One second of playback represents ten seconds of sampled time. Use the arrow keys to select or step, Space to pause, r to restart and q to quit. Orders partition 7 stops advancing its commits, then starts draining its backlog.

This release contains a synthetic, deterministic incident; it does not connect to Kafka or read messages. Lag and rates are in offsets, not exact message counts. A flat commit offset doesn't by itself prove a stuck consumer.

See [DESIGN.md](DESIGN.md) for the calculation contract and live integration roadmap.
