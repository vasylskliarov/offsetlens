# OffsetLens: project brief

**Audience:** engineers investigating an increasing Kafka consumer-group backlog.
**Question:** Is the increase concentrated or broad, and which partitions should I inspect first?

## First usable demo
The terminal replays a deterministic incident without Kafka, credentials or Docker. The operator can pause and step through the incident. Sort by growing lag; inspect a partition's recent history and rate signals. A second entry point (--text) makes the demo usable in a CI job or a non-interactive terminal.

Scenario: orders/7 stops advancing committed offsets while its log end keeps increasing. Other partitions continue making progress. After a while the commits resume and lag falls. Detect observed behavior, not root cause: batch commits and rebalances can appear similar.

## Measurement contract
- Lag = log-end offset minus committed offset when both are valid; offsets are not exact record counts.
- Rates use the actual elapsed sample time. Missing commits are unknown, not zero. Regressions or committed offset beyond the log end suppress rates rather than suggesting negative throughput.
- The concentration metric uses **positive lag growth**, not net growth. Recovery on one partition should not hide growth on another.
- A fixed demo rule calls growth concentrated when one partition accounts for at least 75% of positive growth and grows by at least 10 offsets/s. Treat these as prototype defaults, not operational alert thresholds.
- A future live adapter must consider sample skew, leader changes and log-start offsets before labeling data reliable. Commit rate is not application processing throughput.

## Milestones
1. Local offline Rust demo: fixture, measurement engine, TUI, text output, test edge cases.
2. Live read-only Kafka adapter for one group, explicit bootstrap/group config, no message reads, no commits, no offset resets. Verify against a disposable cluster, including common authorization errors. Add sustained-window diagnostics (including recovery and no baseline).
3. Portfolio release: 30-second terminal recording and reproducible incident in the README. Optionally ship a static browser replay for reviewers who will not install Rust. No API credentials, real customer data or employer configuration.
