use super::{Report, Sample};
use std::time::Duration;

pub const LAST: u64 = 16;
pub const GROUP: &str = "order-worker";

fn replay(partition: u64, tick: u64) -> Sample {
    let initial_end = 10_000 + partition * 1_000;
    let production = if partition == 7 { 3_200 } else { 1_500 };
    let stalled = if partition == 7 {
        tick.saturating_sub(2).min(6)
    } else {
        0
    };
    let caught_up = (tick.saturating_sub(8) * 2_500).min(stalled * production);
    Sample {
        end: initial_end + production * tick,
        committed: Some(initial_end - 200 + production * (tick - stalled) + caught_up),
        epoch: 0,
    }
}

// Rebuild this short timeline so stepping backwards also rewinds history.
pub fn report(tick: u64) -> Report {
    let mut report = Report::default();
    for t in 0..=tick.min(LAST) {
        report.update(
            Duration::from_secs(t * 10),
            (0..8)
                .map(|p| (format!("orders/{p}"), replay(p, t)))
                .collect(),
        );
    }
    report
}
