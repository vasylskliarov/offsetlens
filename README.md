# OffsetLens — Kafka consumer lag monitor

Created by [**Vasyl Skliarov**](https://github.com/vasylskliarov) · [LinkedIn](https://www.linkedin.com/in/skliarov/) · [X](https://x.com/VasylSkliarov) · [Dev email](mailto:skliarov.dev@gmail.com)

**Is one partition falling behind or is lag growing across the whole consumer group?** OffsetLens is a read-only Rust CLI and terminal UI (TUI) for Apache Kafka. It ranks partitions by how fast their lag is growing.

In this 23-second replay, the committed offset on `orders/7` stops moving while the log end advances by **320 offsets/s**. That one partition accounts for **100% of the group's lag growth**. Watch it catch up when commits resume.

[Interactive demo](https://vasylskliarov.github.io/offsetlens/#demo) · [Try it in 60 seconds](#try-it-in-60-seconds) · [Read the numbers](#how-to-read-kafka-consumer-lag-by-partition) · [Connect to Kafka](#connect-to-kafka) · [Download v0.1.1](https://github.com/vasylskliarov/offsetlens/releases/tag/v0.1.1)

![OffsetLens terminal replay showing lag growing on orders/7 while seven other partitions hold steady, then draining](docs/demo.gif)

## Try it in 60 seconds

The demo runs offline without Rust, Docker, a Kafka broker or a login. Pick your platform and save both the archive and [SHA256SUMS](https://github.com/vasylskliarov/offsetlens/releases/download/v0.1.1/SHA256SUMS) to Downloads. Keep the original filenames. Stop if the checksum fails.

[Windows x64](#windows-x64--powershell) · [macOS on Apple silicon](#macos-on-apple-silicon--darwin-arm64) · [Linux x86_64](#ubuntu-2404--linux-x86_64) · [Demo controls](#demo-controls)

### Windows x64 · PowerShell

Open Windows Terminal with a PowerShell tab. Run `[System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture` and look for `X64`. Download [offsetlens-v0.1.1-x86_64-pc-windows-msvc.zip](https://github.com/vasylskliarov/offsetlens/releases/download/v0.1.1/offsetlens-v0.1.1-x86_64-pc-windows-msvc.zip). The executable runs natively, without WSL or a Rust installation.

```powershell
Set-Location "$HOME\Downloads"
$zip = 'offsetlens-v0.1.1-x86_64-pc-windows-msvc.zip'
$hash = (Get-FileHash $zip -Algorithm SHA256).Hash
if ("$hash  $zip" -notin (Get-Content .\SHA256SUMS)) { throw 'Checksum mismatch' }
Expand-Archive -LiteralPath $zip -DestinationPath .\offsetlens-v0.1.1
Set-Location .\offsetlens-v0.1.1
.\offsetlens.exe demo
```

Press **q** to quit. Run `.\offsetlens.exe demo --text` to print the incident without opening the interactive display. The executable is unsigned. If your machine blocks it, follow your organization's software policy or [build from source](#build-from-source).

### macOS on Apple silicon · Darwin arm64

Open Terminal with Spotlight. Check `uname -sm` for `Darwin arm64`. Download [offsetlens-v0.1.1-aarch64-apple-darwin.tar.gz](https://github.com/vasylskliarov/offsetlens/releases/download/v0.1.1/offsetlens-v0.1.1-aarch64-apple-darwin.tar.gz). This build is not notarized. If macOS blocks it, see [Troubleshooting](#troubleshooting).

```sh
cd ~/Downloads
grep 'aarch64-apple-darwin.tar.gz$' SHA256SUMS | shasum -a 256 -c -
tar -xzf offsetlens-v0.1.1-aarch64-apple-darwin.tar.gz
cd offsetlens-v0.1.1-aarch64-apple-darwin
./offsetlens demo
```

### Ubuntu 24.04 · Linux x86_64

Open Terminal with Ctrl+Alt+T. Check `uname -sm` for `Linux x86_64`. Download [offsetlens-v0.1.1-x86_64-unknown-linux-gnu.tar.gz](https://github.com/vasylskliarov/offsetlens/releases/download/v0.1.1/offsetlens-v0.1.1-x86_64-unknown-linux-gnu.tar.gz).

```sh
cd ~/Downloads
grep 'x86_64-unknown-linux-gnu.tar.gz$' SHA256SUMS | sha256sum -c -
tar -xzf offsetlens-v0.1.1-x86_64-unknown-linux-gnu.tar.gz
cd offsetlens-v0.1.1-x86_64-unknown-linux-gnu
./offsetlens demo
```

### Demo controls

Look for the `*` beside the fastest-growing partition. The selected row (`>`) starts on `orders/7` and follows it through each sort. The bottom chart tracks the selection. Each replay step represents ten seconds of sampled time.

| Key | Action |
| --- | --- |
| ↑ / ↓ | Select the row above or below |
| Space | Pause or resume the display |
| ← / → | Step through the paused replay |
| r | Restart the replay |
| q, Esc or Ctrl+C | Quit |

For a plain report, run `./offsetlens demo --text`. It prints baseline, buildup, recovery and final snapshots. Redirecting input or output automatically selects text mode. Run `./offsetlens --help` for all options.

## How to read Kafka consumer lag by partition

Press **Space** and step to **t=40s**. The group has 8,000 offsets of lag, including 6,600 on `orders/7`. Why does that row show **100%**? The other seven partitions each have 200 offsets of lag, but none of them fell further behind during the last interval.

| Replay time | Lag on `orders/7` | End/s | Commit/s | Δlag/s | What changed |
| --- | ---: | ---: | ---: | ---: | --- |
| 40s | 6,600 | 320 | 0 | +320 | The committed offset stayed flat |
| 90s | 16,900 | 320 | 570 | −250 | Commits are catching up |

At 90s the backlog is larger, yet it is shrinking. Check **Lag** for the size of the backlog and **Δlag/s** for its direction.

### Can a partition fall behind while group lag drops?

Yes. Suppose three partitions change by +200, +50 and −500 offsets/s. The group is catching up by 250 offsets/s, but two partitions are falling behind. The first contributes **80%** of the growth (`200 / (200 + 50)`). The **Share** column counts only positive changes so the draining partition cannot hide the other two.

To check the numbers against Kafka's own CLI, [reproduce a stalled partition on a local broker](docs/reproduce.md). The test pauses writes and compares each partition's committed offset, log end and lag with `kafka-consumer-groups.sh --describe`.

## Connect to Kafka

Use a **trusted, isolated PLAINTEXT test broker**. This version has no TLS or SASL. Never put credentials in the command. The example assumes `order-worker` has already committed offsets on the local broker. For a self-contained setup, [start a disposable incident](docs/reproduce.md) and use its printed port.

In PowerShell, run the following command from the extracted folder.

```powershell
.\offsetlens.exe live --brokers 127.0.0.1:9092 --group order-worker --interval-ms 2000 --timeout-ms 5000
```

In a macOS or Linux terminal, use either form.

```sh
./offsetlens live --brokers 127.0.0.1:9092 --group order-worker --interval-ms 2000 --timeout-ms 5000
./offsetlens live --brokers 127.0.0.1:9092 --group order-worker --text --samples 3
```

Pass one group ID and one or more comma-separated bootstrap addresses for the **same cluster**. The interval is the delay after each sample. The timeout covers the entire snapshot. One snapshot shows lag, two are needed for rates. Live text defaults to two snapshots. Space freezes the display while sampling continues. Resume starts a fresh baseline.

The broker principal needs **Describe** on the group and its topics ([Kafka ACL reference](https://kafka.apache.org/39/security/authorization-and-acls/)). OffsetLens requests coordinator and topic metadata, committed offsets and log ends. It never reads records, joins the group, commits, resets offsets or requests topic creation. It discovers topics through visible group commits. A topic with no visible commits may be absent entirely.

| Column | Meaning |
| --- | --- |
| Partition | Topic and partition number, sorted by descending lag growth |
| Committed / End | Saved next offset and log end, shown in text mode |
| Lag | End minus committed. The total counts known values only |
| Δlag/s | Change in lag divided by actual elapsed seconds. Negative means draining |
| End/s | Rate of log-end advance in offsets/s |
| Commit/s | Rate of committed-offset advance in offsets/s |
| Share | Share of all measured positive lag growth. Draining partitions cannot cancel growth elsewhere |

A flat commit offset can reflect batching, a rebalance or a consumer problem. **The cause is unknown.** Compare several intervals with consumer logs and rebalance events. Offsets can have gaps, including after compaction. Neither rate is an exact count of messages processed per second.

The first sample shows `baseline`. A dash means unavailable. A measured zero is displayed as zero. `rollback`, `invalid` and `new leader` suppress rates for the affected interval. `STALE` marks the last successful values after a failed refresh. Text mode reports a broker error and exits. Exit codes are `0` for success, `1` for runtime errors and `2` for invalid arguments.

## Build from source

### Windows x64

Install the [Visual Studio C++ Build Tools](https://visualstudio.microsoft.com/visual-cpp-build-tools/) with **Desktop development with C++**, including the Windows SDK. Install stable Rust using [rustup](https://rustup.rs/) and open a fresh PowerShell window. Cargo is Rust's build and test tool.

```powershell
cargo --version
Invoke-WebRequest https://github.com/vasylskliarov/offsetlens/archive/refs/tags/v0.1.1.zip -OutFile source.zip
Expand-Archive -LiteralPath source.zip -DestinationPath .\source
Set-Location .\source\offsetlens-0.1.1
cargo build --release --locked
.\target\release\offsetlens.exe demo
cargo test --locked --all-features
```

Press **q** to leave the demo before running tests.

### macOS and Ubuntu

Install a C toolchain first. On macOS, run `xcode-select --install` if the Command Line Tools are missing. On Ubuntu, run `sudo apt update && sudo apt install build-essential curl`. Install stable Rust with [rustup](https://rustup.rs/). Cargo is the build and test tool that comes with Rust.

```sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable
. "$HOME/.cargo/env"
cargo --version
curl -fL https://github.com/vasylskliarov/offsetlens/archive/refs/tags/v0.1.1.tar.gz -o offsetlens-source.tar.gz
tar -xzf offsetlens-source.tar.gz
cd offsetlens-0.1.1
cargo build --release --locked
./target/release/offsetlens demo
cargo test --locked --all-features
```

Press **q** to leave the demo before running tests. Cargo downloads the locked dependencies on the first build. The binary is in `target/release`.

## Troubleshooting

| Symptom | Check and next step |
| --- | --- |
| PowerShell cannot find the executable | Check `Get-ChildItem .\offsetlens.exe` in the extracted folder. Run `.\offsetlens.exe demo` with the leading `.\`. Double-clicking the file may close the window immediately. |
| Bad CPU type or exec format error | Compare `uname -sm` with `file ./offsetlens`. Pick the matching asset or try a source build on other systems. |
| File will not run | Run `pwd` and `ls -l ./offsetlens` in the extracted folder. If the execute bit is missing, verify the archive again and run `chmod +x ./offsetlens`. If macOS blocks a download without notarization, build from source. |
| Resize prompt or clipped names | Enlarge the terminal to at least 80 columns × 22 lines. Use `--text` for full names and raw offsets. |
| Broker unreachable or timed out | Check the port, PLAINTEXT listener and advertised hosts with `kafka-broker-api-versions.sh --bootstrap-server 127.0.0.1:9092`. Fix connectivity before increasing `--timeout-ms`. |
| Group missing | With the same test principal, run `kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --group order-worker`. Check spelling, cluster and visible commits. |
| No commit | A partition may have no saved position. Wait for the test consumer to commit and sample again. A group with no visible commits can look like an absent group. |
| Authorization failure or missing topics | Ask the test cluster owner to check Describe on the exact group and topics. Kafka may omit topics the principal cannot see. |
| Stale values | Check the on-screen error and broker connectivity. Wait for a fresh baseline and one more sample before interpreting rates. |

## Project

If OffsetLens helped you find a lag spike, consider starring the repository. To suggest an improvement, [describe your use case](https://github.com/vasylskliarov/offsetlens/issues/new/choose) with synthetic data.

[Architecture and limits](docs/architecture.md) · [Reproduce the incident](docs/reproduce.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md) · [Apache-2.0](LICENSE)
