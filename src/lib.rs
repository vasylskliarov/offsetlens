//! Time and offset arithmetic shared by replay and Kafka.
use std::{collections::BTreeMap, time::Duration};

pub mod demo;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sample {
    pub end: u64,
    pub committed: Option<u64>,
    pub epoch: i32,
}

impl Sample {
    pub fn lag(self) -> Option<u64> {
        self.end.checked_sub(self.committed?)
    }
}

pub type Snapshot = BTreeMap<String, Sample>;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rates {
    pub input: f64,
    pub commit: f64,
    pub growth: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Change {
    Baseline,
    NoCommit,
    Invalid,
    Rollback,
    LeaderChange,
    Measured(Rates),
}

impl Change {
    pub fn rates(self) -> Option<Rates> {
        match self {
            Self::Measured(rates) => Some(rates),
            _ => None,
        }
    }
}

pub fn compare(old: Option<Sample>, new: Sample, elapsed: Duration) -> Change {
    let Some(commit) = new.committed else {
        return Change::NoCommit;
    };
    if new.lag().is_none() {
        return Change::Invalid;
    }
    let Some(old) = old.filter(|s| s.lag().is_some()) else {
        return Change::Baseline;
    };
    if elapsed.is_zero() {
        return Change::Invalid;
    }
    if new.end < old.end || new.committed < old.committed {
        return Change::Rollback;
    }
    if new.epoch != old.epoch {
        return Change::LeaderChange;
    }
    let secs = elapsed.as_secs_f64();
    let input = new.end - old.end;
    let advance = commit - old.committed.unwrap();
    // Subtract before converting so a one-offset change survives large counters.
    Change::Measured(Rates {
        input: input as f64 / secs,
        commit: advance as f64 / secs,
        growth: (i128::from(input) - i128::from(advance)) as f64 / secs,
    })
}

pub struct Row {
    pub name: String,
    pub sample: Sample,
    pub change: Change,
    pub share: Option<f64>,
}

#[derive(Default)]
pub struct Report {
    pub rows: Vec<Row>,
    pub history: BTreeMap<String, Vec<Option<u64>>>,
    pub time: Duration,
    pub error: Option<String>,
}

impl Report {
    pub fn update(&mut self, time: Duration, samples: Snapshot) {
        let elapsed = time.saturating_sub(self.time);
        let previous: BTreeMap<_, _> = self.rows.drain(..).map(|r| (r.name, r.sample)).collect();
        self.history.retain(|key, _| samples.contains_key(key));
        for (name, sample) in samples {
            let history = self.history.entry(name.clone()).or_default();
            if history.len() >= 60 {
                history.remove(0);
            }
            history.push(sample.lag());
            let old = previous
                .get(&name)
                .copied()
                .filter(|_| self.error.is_none());
            let change = compare(old, sample, elapsed);
            self.rows.push(Row {
                name,
                sample,
                change,
                share: None,
            });
        }
        let growth = |r: &Row| r.change.rates().map_or(f64::NEG_INFINITY, |v| v.growth);
        self.rows
            .sort_by(|a, b| growth(b).total_cmp(&growth(a)).then(a.name.cmp(&b.name)));
        let positive: f64 = self.rows.iter().map(|r| growth(r).max(0.0)).sum();
        if positive > 0.0 {
            for row in &mut self.rows {
                row.share = row.change.rates().map(|r| r.growth.max(0.0) / positive);
            }
        }
        self.time = time;
        self.error = None;
    }

    pub fn fail(&mut self, message: String) {
        self.error = Some(message);
        for row in &mut self.rows {
            row.change = Change::Baseline;
            row.share = None;
        }
    }

    pub fn leader(&self) -> Option<&Row> {
        self.rows
            .first()
            .filter(|r| r.share.is_some_and(|s| s > 0.0))
    }

    pub fn concentrated(&self) -> bool {
        self.leader().is_some_and(|r| {
            r.share >= Some(0.75) && r.change.rates().is_some_and(|v| v.growth >= 10.0)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Change::*;
    fn s(end: u64, committed: u64) -> Sample {
        Sample {
            end,
            committed: Some(committed),
            epoch: 0,
        }
    }

    #[test]
    fn actual_interval_drives_rates() {
        for (ms, scale) in [(6000, 1.0), (1500, 4.0)] {
            assert_eq!(
                compare(Some(s(100, 90)), s(160, 120), Duration::from_millis(ms)),
                Measured(Rates {
                    input: 10.0 * scale,
                    commit: 5.0 * scale,
                    growth: 5.0 * scale
                })
            );
        }
    }

    #[test]
    fn unknown_zero_inconsistent_and_regressed_offsets_are_distinct() {
        let check = |new| compare(Some(s(100, 90)), new, Duration::from_secs(1));
        let missing = Sample {
            committed: None,
            ..s(100, 90)
        };
        assert_eq!(missing.lag(), None);
        assert_eq!(check(missing), NoCommit);
        assert_eq!(s(0, 0).lag(), Some(0));
        assert_eq!(check(s(101, 101)).rates().unwrap().growth, -10.0);
        assert_eq!(check(s(101, 102)), Invalid);
        assert_eq!(check(s(101, 89)), Rollback);
        assert_eq!(check(s(99, 90)), Rollback);
        assert_eq!(
            check(Sample {
                epoch: 1,
                ..s(100, 90)
            }),
            LeaderChange
        );
        assert_eq!(check(s(110, 100)).rates().unwrap().growth, 0.0);
        assert_eq!(compare(Some(s(0, 0)), s(1, 0), Duration::ZERO), Invalid);
        assert_eq!(
            compare(Some(missing), s(100, 90), Duration::from_secs(1)),
            Baseline
        );
    }

    #[test]
    fn broad_growth_recovery_and_stale_baseline() {
        let snapshot =
            |a, b, c| Snapshot::from([("a".into(), a), ("b".into(), b), ("c".into(), c)]);
        let mut r = Report::default();
        r.update(Duration::ZERO, snapshot(s(500, 0), s(500, 0), s(500, 0)));
        let equal = snapshot(s(550, 0), s(550, 0), s(550, 0));
        r.update(Duration::from_secs(1), equal.clone());
        assert_eq!(r.leader().unwrap().share, Some(1.0 / 3.0));
        assert!(!r.concentrated());
        r.update(
            Duration::from_secs(2),
            snapshot(s(550, 500), s(750, 0), s(600, 0)),
        );
        assert_eq!(r.leader().unwrap().share, Some(0.8));
        assert!(r.concentrated());
        r.fail("timeout".into());
        assert!(r.error.is_some() && r.leader().is_none());
        assert!(r.rows.iter().all(|r| r.change.rates().is_none()));
        r.update(Duration::from_secs(4), equal);
        assert!(r.rows.iter().all(|r| r.change == Baseline));
    }

    #[test]
    fn replay_accumulates_on_one_partition_then_drains() {
        let r = demo::report(4);
        let top = r.leader().unwrap();
        assert_eq!(
            (&*top.name, top.share, top.sample.lag()),
            ("orders/7", Some(1.0), Some(6600))
        );
        assert_eq!(top.change.rates().unwrap().commit, 0.0);
        assert!(r.concentrated());
        let r = demo::report(9);
        assert!(r.leader().is_none());
        assert_eq!(
            r.rows.last().unwrap().change.rates().unwrap().growth,
            -250.0
        );
        assert_eq!(
            demo::report(demo::LAST).rows.last().unwrap().sample.lag(),
            Some(200)
        );
    }
}
