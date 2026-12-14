# Reproduce one stalled partition

Developed by [**Vasyl Skliarov**](https://github.com/vasylskliarov) · [OffsetLens](https://vasylskliarov.github.io/offsetlens/)

Use a local machine with Python 3.9+, curl, tar, a JDK (17 in CI) and the Rust toolchain described in the [README](../README.md). Run commands from the source directory. On Windows, use PowerShell with the JDK's `java` and `javac` on your path.

```powershell
cargo build --release --locked
python scripts/kafka_test.py .\target\release\offsetlens.exe --pause
```

On macOS and Linux use the following commands.

```sh
cargo build --release --locked
python3 scripts/kafka_test.py target/release/offsetlens --pause
```

On Windows the harness calls the Kafka CLI's Java classes directly. This avoids expanding long classpaths in batch scripts. The script verifies the pinned [Apache Kafka 3.9.1 archive](https://archive.apache.org/dist/kafka/3.9.1/) with SHA-512. To reuse an existing download, set `KAFKA_TGZ` to the full path of `kafka_2.13-3.9.1.tgz`. It creates a single KRaft broker with fresh storage on random loopback ports. There is no option to target another cluster.

1. The separate Java test fixture creates eight partitions, assigns a consumer and commits zero. It pauses partition 7, produces 100 records there and ten on each other partition. It processes and commits the other 70.
2. OffsetLens sees 100% of measured positive growth on `orders/7`. With writes frozen, the script compares every committed offset, log end and lag across three snapshots with `kafka-consumer-groups.sh --describe` before and after. Partition 7 should read `0 / 100 / 100`. Each other partition should read `10 / 10 / 0`. The fixture uses direct assignment, so the CLI can report no active members.
3. At the prompt, run the printed command in another terminal. The backlog is now stationary. Rates settle at zero while lag remains 100. Press Enter in the first terminal to resume. Watch the second terminal for negative growth and lag returning to zero. Press q to quit.
4. The harness adds a ninth partition to verify missing commits, checks an absent group and denied group access, then stops Kafka during sampling and checks stale values and the unreachable-broker error. Temporary storage is removed on exit.

Omit `--pause` for the automated version. The measured rate depends on the actual interval. The test checks direction and share instead of a fixed offsets/s value.

## Record the offline replay

```sh
python3 scripts/terminal_test.py target/release/offsetlens
env -u NO_COLOR python3 scripts/terminal_test.py target/release/offsetlens docs/demo.cast
agg --theme github-dark --last-frame-duration 0.1 --font-size 18 --line-height 1.26 docs/demo.cast docs/demo.gif
```

The PTY script checks terminal restoration, then recording mode captures only demo output in asciicast v2. [agg 1.9.0](https://github.com/asciinema/agg/releases/tag/v1.9.0) renders the [GIF](demo.gif). The recording includes pause, step, resume and recovery.
