#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sample {
    pub end: u64,
    pub committed: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rates {
    pub input: f64,
    pub commit: f64,
    pub growth: f64,
}

pub fn lag(sample: Sample) -> Option<u64> {
    sample.end.checked_sub(sample.committed?)
}

pub fn compare(old: Sample, new: Sample, elapsed_secs: f64) -> Option<Rates> {
    if !elapsed_secs.is_finite() || elapsed_secs <= 0.0 {
        return None;
    }
    lag(old)?;
    lag(new)?;
    let input = new.end.checked_sub(old.end)? as f64 / elapsed_secs;
    let commit = new.committed?.checked_sub(old.committed?)? as f64 / elapsed_secs;
    Some(Rates {
        input,
        commit,
        growth: input - commit,
    })
}

pub fn concentrated(rates: &[Option<Rates>]) -> Option<(usize, f64)> {
    let mut positive = rates.iter().enumerate().filter_map(|(i, r)| {
        let growth = r.as_ref()?.growth;
        (growth > 0.0).then_some((i, growth))
    });
    let first = positive.next()?;
    let (top, sum) = positive.fold((first, first.1), |(top, sum), row| {
        (if row.1 > top.1 { row } else { top }, sum + row.1)
    });
    let share = top.1 / sum;
    (top.1 >= 10.0 && share >= 0.75).then_some((top.0, share))
}

pub const PARTITIONS: [u8; 4] = [0, 2, 4, 7];
pub const INTERVAL_SECS: f64 = 10.0;
pub const LAST_TICK: u64 = 14;

pub fn replay(partition: u8, tick: u64) -> Sample {
    let tick = tick.min(LAST_TICK);
    let initial_end = 10_000 + u64::from(partition) * 1_000;
    let production = if partition == 7 { 3_200 } else { 1_500 };
    let stalled_intervals = if partition == 7 {
        tick.saturating_sub(2).min(6)
    } else {
        0
    };
    let recovered_intervals = if partition == 7 {
        tick.saturating_sub(8)
    } else {
        0
    };
    Sample {
        end: initial_end + production * tick,
        committed: Some(
            initial_end - 200
                + production * (tick - stalled_intervals)
                + 2_500 * recovered_intervals,
        ),
    }
}

pub fn replay_rates(partition: u8, tick: u64) -> Option<Rates> {
    compare(
        replay(partition, tick.checked_sub(1)?),
        replay(partition, tick),
        INTERVAL_SECS,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    fn s(end: u64, committed: u64) -> Sample {
        Sample {
            end,
            committed: Some(committed),
        }
    }

    #[test]
    fn actual_interval_drives_rates() {
        assert_eq!(
            compare(s(100, 90), s(160, 120), 6.0),
            Some(Rates {
                input: 10.0,
                commit: 5.0,
                growth: 5.0
            })
        );
    }
    #[test]
    fn missing_or_inconsistent_is_unknown() {
        assert_eq!(
            lag(Sample {
                end: 100,
                committed: None
            }),
            None
        );
        assert!(compare(s(100, 90), s(100, 101), 1.0).is_none());
        assert!(compare(s(100, 90), s(110, 100), 0.0).is_none());
    }
    #[test]
    fn regressions_never_become_throughput() {
        assert!(compare(s(100, 90), s(110, 80), 1.0).is_none());
        assert!(compare(s(100, 50), s(90, 60), 1.0).is_none());
    }
    #[test]
    fn replay_changes_from_healthy_to_concentrated_to_recovering() {
        let series = |t| PARTITIONS.map(|p| replay_rates(p, t));
        assert_eq!(concentrated(&series(1)), None);
        assert_eq!(concentrated(&series(4)), Some((3, 1.0)));
        assert_eq!(replay_rates(7, 9).unwrap().growth, -250.0);
        assert_eq!(concentrated(&series(9)), None);
    }
    #[test]
    fn recovery_does_not_mask_growth_on_another_partition() {
        fn rate(growth: f64) -> Option<Rates> {
            Some(Rates {
                input: 0.0,
                commit: 0.0,
                growth,
            })
        }
        assert_eq!(
            concentrated(&[rate(-500.0), rate(200.0), rate(50.0)]),
            Some((1, 0.8))
        );
        assert_eq!(concentrated(&[rate(50.0), rate(50.0)]), None);
    }
}
