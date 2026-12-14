# How OffsetLens measures lag

Developed by [**Vasyl Skliarov**](https://github.com/vasylskliarov) · [OffsetLens](https://vasylskliarov.github.io/offsetlens/)

A snapshot maps each topic/partition to a log end, an optional committed offset and a leader epoch. The replay in `src/demo.rs` supplies deterministic ten-second samples. The live worker in `src/main.rs` timestamps completed snapshots with a monotonic clock. Both feed `Report::update` in `src/lib.rs`. The terminal and text presenters in `src/ui.rs` share the same sorted rows, summaries and observations.

## Read path

`src/kafka.rs` uses four [Kafka protocol](https://kafka.apache.org/39/design/protocol/) requests over PLAINTEXT. The adapter is tested with Kafka 3.9.1.

1. FindCoordinator v2 locates the group's coordinator using an explicit bootstrap address.
2. OffsetFetch v5 asks for that group's saved positions. Kafka can omit unauthorized topics. A missing group and an empty visible result can look identical.
3. Metadata v8 requests only discovered topics, with automatic topic creation disabled. Every partition of each returned topic is considered, including partitions without a saved position.
4. ListOffsets v5 requests the latest offset from each leader with the current epoch and read-uncommitted isolation. The client never sends Fetch, Produce, JoinGroup or OffsetCommit.

A single deadline covers the complete snapshot. Each response is capped at 16 MiB. Calls are sequential, so sampled values can be skewed while a cluster is changing. Broker errors invalidate the snapshot. The live view retains the last good values as stale and suppresses rates until two fresh readings arrive. The display stores at most 60 lag observations per current partition. No snapshots are persisted.

## Reading the evidence

Lag is `end − committed`. For each comparable pair, input and commit rates are their respective offset differences divided by elapsed seconds. Growth is `(Δend − Δcommitted) / elapsed`. A missing commit, commit beyond the end, offset rollback, changed leader epoch or nonpositive interval precludes a rate. A rollback starts a new baseline at the observed position.

A partition's share is `max(growth, 0) / sum(max(growth, 0))` over measurable rows. If the sum is zero, share is undefined. For example, growth rates of +200, +50 and −500 offsets/s give the first partition 80% even as the group total falls. The view labels the latest interval concentrated when one share reaches 75% and its growth reaches 10 offsets/s. This is a display rule for triage. It carries no persistence or alert guarantee.

A group total covers visible topics and known positions only. Log-start offsets are outside the query, so lag can include offsets lost to retention. Transaction markers and compaction also prevent treating offsets as message counts. A flat position says nothing conclusive about application health. Check commit cadence and rebalance history before drawing conclusions.

## Source and distribution

The original offline Rust prototype and deterministic scenario came from this personal project. The Kafka adapter, tests, Java fixture and documentation were written for OffsetLens. The recording captures only the program's synthetic replay. No Kafka distribution, test data files, external fonts or recording tools ship in the executable.

Cargo.lock pins the Rust dependencies. The native dependency trees use MIT, Apache-2.0 or compatible alternatives, Zlib and the Unicode data license where applicable. `scripts/package.py` includes dependency license files and Rust standard-library copyright notices alongside the project's Apache-2.0 license. Review dependency changes before packaging.
