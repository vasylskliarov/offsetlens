use super::Updates;
use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use offsetlens::{demo, Change, Report, Row};
use ratatui::{
    layout::{Constraint, Layout},
    style::{Color, Stylize},
    text::Line,
    widgets::{Block, BorderType, Paragraph, Row as TableRow, Table, Wrap},
    Frame,
};
use std::{
    fmt::Write,
    sync::mpsc::TryRecvError,
    time::{Duration, Instant},
};

fn summary(report: &Report) -> String {
    let lags = report.rows.iter().filter_map(|r| r.sample.lag());
    let n = lags.clone().count();
    if n == 0 {
        return "lag unknown".into();
    }
    let lag = lags.map(u128::from).sum::<u128>();
    if n == report.rows.len() {
        format!("lag {lag} offsets")
    } else {
        format!("lag {lag} ({n}/{} known)", report.rows.len())
    }
}

// Kafka topic names are ASCII. Keep the partition number visible in narrow cells.
fn label(name: &str, width: usize) -> String {
    if name.len() <= width {
        name.to_owned()
    } else {
        let suffix = width / 2;
        format!(
            "{}…{}",
            &name[..width - suffix - 1],
            &name[name.len() - suffix..]
        )
    }
}

fn evidence(report: &Report, width: usize) -> String {
    if let Some(e) = &report.error {
        return format!("STALE • last good sample only. {e}");
    }
    let measured = report.rows.iter().filter_map(|r| r.change.rates());
    if let Some(top) = report.leader() {
        let r = top.change.rates().unwrap();
        let scope = if report.concentrated() {
            "Concentrated"
        } else {
            "Largest share"
        };
        return format!(
            "{scope} • {} accounts for {:.0}% of measured positive growth.\nLog end +{:.1}/s, commits +{:.1}/s. Cause unknown.",
            label(&top.name,width), top.share.unwrap()*100.0, r.input, r.commit
        );
    }
    if let Some(row) = report
        .rows
        .iter()
        .rev()
        .find(|r| r.change.rates().is_some_and(|v| v.growth < 0.0))
    {
        return format!("{} is draining • lag {:+.1} offsets/s.\nCommit offset is advancing faster than the log end.",label(&row.name,width),row.change.rates().unwrap().growth);
    }
    if measured.count() > 0 {
        "No positive growth in the measured partitions.".into()
    } else if report.rows.is_empty() {
        "Waiting for the first Kafka snapshot…".into()
    } else {
        "No comparable interval yet. Rates need two valid samples.".into()
    }
}

fn number(n: Option<u64>) -> String {
    n.map_or_else(|| "—".into(), |n| n.to_string())
}

fn columns(row: &Row, stale: bool) -> [String; 5] {
    let lag = number(row.sample.lag());
    let status = match row.change {
        Change::Measured(r) => {
            return [
                lag,
                format!("{:+.1}", r.growth),
                format!("{:.1}", r.input),
                format!("{:.1}", r.commit),
                row.share
                    .map_or_else(|| "—".into(), |s| format!("{:.0}%", s * 100.0)),
            ]
        }
        Change::Baseline if stale => "stale",
        Change::Baseline => "baseline",
        Change::NoCommit => "no commit",
        Change::Invalid => "invalid",
        Change::Rollback => "rollback",
        Change::LeaderChange => "new leader",
    };
    [lag, status.into(), "—".into(), "—".into(), "—".into()]
}

pub fn text(group: &str, report: &Report, mode: &str) -> String {
    let stale = report.error.is_some();
    let state = if stale { "STALE" } else { mode };
    let mut out = format!(
        "OffsetLens | {group} | {state} | t={:.3}s | {}\n",
        report.time.as_secs_f64(),
        summary(report)
    );
    out.push_str("Partition\tCommitted\tEnd\tLag\tΔlag/s\tEnd/s\tCommit/s\tShare (%)\n");
    for row in &report.rows {
        let fields = columns(row, stale).join("\t");
        writeln!(
            out,
            "{}\t{}\t{}\t{fields}",
            row.name,
            number(row.sample.committed),
            row.sample.end
        )
        .unwrap();
    }
    out.push_str(&evidence(report, usize::MAX));
    out
}

struct View {
    report: Report,
    selected: String,
    tick: u64,
    paused: bool,
    live: bool,
}

impl View {
    fn new(live: bool) -> Self {
        Self {
            report: if live {
                Report::default()
            } else {
                demo::report(0)
            },
            selected: if live {
                String::new()
            } else {
                "orders/7".into()
            },
            tick: 0,
            paused: false,
            live,
        }
    }

    fn seek(&mut self, tick: u64) {
        self.tick = tick.min(demo::LAST);
        self.report = demo::report(self.tick);
    }

    fn index(&self) -> usize {
        self.report
            .rows
            .iter()
            .position(|r| r.name == self.selected)
            .unwrap_or(0)
    }

    fn key(&mut self, key: KeyEvent) -> bool {
        if key.kind == KeyEventKind::Release {
            return false;
        }
        match key.code {
            KeyCode::Char('q') | KeyCode::Esc => return true,
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => return true,
            KeyCode::Char(' ') => self.paused = !self.paused,
            KeyCode::Char('r') if !self.live => {
                self.seek(0);
                self.paused = false;
            }
            KeyCode::Left | KeyCode::Right if !self.live => {
                self.paused = true;
                self.seek(if key.code == KeyCode::Left {
                    self.tick.saturating_sub(1)
                } else {
                    self.tick + 1
                });
            }
            KeyCode::Up | KeyCode::Down => {
                let i = self.index();
                let next = if key.code == KeyCode::Up {
                    i.saturating_sub(1)
                } else {
                    i + 1
                };
                if let Some(row) = self.report.rows.get(next) {
                    self.selected = row.name.clone();
                }
            }
            _ => {}
        }
        false
    }

    fn poll_live(&mut self, rx: &Updates) -> Result<bool, String> {
        match rx.try_recv() {
            Ok((time, Ok(samples))) => {
                if !samples.contains_key(&self.selected) {
                    self.selected = samples.keys().next().cloned().unwrap_or_default();
                }
                self.report.update(time, samples);
            }
            Ok((_, Err(e))) if !self.report.rows.is_empty() => self.report.fail(e),
            Ok((_, Err(e))) => return Err(e),
            Err(TryRecvError::Empty) => return Ok(false),
            Err(TryRecvError::Disconnected) => return Err("sampler stopped".into()),
        }
        Ok(true)
    }

    fn draw(&self, frame: &mut Frame<'_>, group: &str) {
        let area = frame.area();
        if area.width < 80 || area.height < 22 {
            frame.render_widget(
                Paragraph::new("Resize to 80×22 or larger, or use --text. q quits.")
                    .wrap(Wrap { trim: true }),
                area,
            );
            return;
        }
        let report = &self.report;
        let stale = report.error.is_some();
        let state = if stale {
            "STALE"
        } else if self.paused {
            "PAUSED"
        } else if self.live {
            "LIVE"
        } else if self.tick == demo::LAST {
            "END"
        } else {
            "PLAYING"
        };
        let mode = if self.live { "LIVE" } else { "OFFLINE REPLAY" };
        let chunks = Layout::vertical([
            Constraint::Length(3),
            Constraint::Min(6),
            Constraint::Length(4),
            Constraint::Length(3),
            Constraint::Length(1),
        ])
        .split(area);
        let panel = |title: String| {
            Block::bordered()
                .border_type(BorderType::Rounded)
                .border_style(Color::DarkGray)
                .title(title.bold().cyan())
        };
        let header = Line::from(vec![
            format!(" {state}  ").bold().yellow(),
            format!(
                "{}   •   t={}s   •   {group}",
                summary(report),
                report.time.as_secs()
            )
            .into(),
        ]);
        frame.render_widget(
            Paragraph::new(header).block(panel(format!(" OffsetLens  /  {mode} "))),
            chunks[0],
        );

        let height = usize::from(chunks[1].height - 3);
        let start = (self.index() + 1).saturating_sub(height);
        let rows = report
            .rows
            .iter()
            .skip(start)
            .take(height)
            .enumerate()
            .map(|(i, row)| {
                let selected = row.name == self.selected;
                let leader = start + i == 0 && report.leader().is_some();
                let mark = match (selected, leader) {
                    (true, true) => ">*",
                    (true, false) => "> ",
                    (false, true) => " *",
                    _ => "  ",
                };
                let [lag, delta, input, commit, share] = columns(row, stale);
                let line = TableRow::new([
                    format!("{mark} {}", label(&row.name, usize::from(area.width) - 59)),
                    lag,
                    delta,
                    input,
                    commit,
                    share,
                ]);
                match (selected, leader) {
                    (true, true) => line.black().on_yellow().bold(),
                    (true, false) => line.black().on_cyan(),
                    (_, true) => line.yellow().bold(),
                    _ => line,
                }
            });
        let table = Table::new(
            rows,
            [
                Constraint::Min(18),
                Constraint::Length(12),
                Constraint::Length(11),
                Constraint::Length(10),
                Constraint::Length(10),
                Constraint::Length(6),
            ],
        )
        .header(
            TableRow::new([
                "   Partition",
                "Lag",
                "Δlag/s ↓",
                "End/s",
                "Commit/s",
                "Share",
            ])
            .bold(),
        )
        .block(panel(format!(
            " {} partitions  /  offsets/s  /  * largest growth ",
            report.rows.len()
        )));
        frame.render_widget(table, chunks[1]);
        frame.render_widget(
            Paragraph::new(evidence(report, usize::from(area.width) - 65))
                .wrap(Wrap { trim: true })
                .block(panel(" What the offsets show ".into())),
            chunks[2],
        );
        if let Some(history) = report.history.get(&self.selected) {
            let max = history.iter().flatten().copied().max().unwrap_or(0);
            let chart: String = history
                .iter()
                .map(|v| match v {
                    None => '·',
                    Some(0) => '_',
                    Some(v) => ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█']
                        [(u128::from(*v) * 7 / u128::from(max)) as usize],
                })
                .collect();
            frame.render_widget(
                Paragraph::new(format!(" {chart}"))
                    .cyan()
                    .block(panel(format!(
                        " {} lag history  /  peak {} ",
                        label(&self.selected, usize::from(area.width) - 42),
                        number(history.iter().flatten().copied().max())
                    ))),
                chunks[3],
            );
        }
        let keys = if self.live {
            " ↑/↓ Select   Space Pause/resume   q Quit"
        } else {
            " ↑/↓ Select   Space Pause/resume   ←/→ Step   r Restart   q Quit"
        };
        frame.render_widget(Paragraph::new(keys).bold(), chunks[4]);
    }
}

pub fn interactive(group: &str, updates: Option<Updates>) -> Result<(), String> {
    // Even a partially failed init may already have enabled raw mode.
    let result = ratatui::try_init()
        .map_err(|e| e.to_string())
        .and_then(|mut terminal| {
            let mut view = View::new(updates.is_some());
            let mut last = Instant::now();
            let mut dirty = true;
            loop {
                if view.paused {
                    // Keep sampling. Discard intermediate frames so resume never shows a queued, old sample.
                    if let Some(rx) = &updates {
                        let _ = rx.try_recv();
                    }
                } else {
                    if let Some(rx) = &updates {
                        dirty |= view.poll_live(rx)?;
                    } else if view.tick < demo::LAST
                        && last.elapsed() >= Duration::from_millis(1200)
                    {
                        view.seek(view.tick + 1);
                        last = Instant::now();
                        dirty = true;
                    }
                }
                if dirty {
                    terminal
                        .draw(|f| view.draw(f, group))
                        .map_err(|e| e.to_string())?;
                    dirty = false;
                }
                if event::poll(Duration::from_millis(50)).map_err(|e| e.to_string())? {
                    match event::read().map_err(|e| e.to_string())? {
                        Event::Key(key) => {
                            let was_paused = view.paused;
                            if view.key(key) {
                                return Ok(());
                            }
                            if was_paused
                                && !view.paused
                                && view.live
                                && !view.report.rows.is_empty()
                            {
                                view.report.fail("Resuming, waiting for fresh data".into());
                            }
                            if was_paused != view.paused || key.code == KeyCode::Char('r') {
                                last = Instant::now();
                            }
                            dirty = true;
                        }
                        Event::Resize(..) => dirty = true,
                        _ => {}
                    }
                }
            }
        });
    let restored = ratatui::try_restore().map_err(|e| e.to_string());
    result.and(restored)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::{backend::TestBackend, Terminal};

    fn screen(v: &View, w: u16, h: u16) -> String {
        let mut t = Terminal::new(TestBackend::new(w, h)).unwrap();
        t.draw(|frame| v.draw(frame, "order-worker")).unwrap();
        t.backend()
            .buffer()
            .content
            .chunks(w.into())
            .map(|line| line.iter().map(|c| c.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn sorting_preserves_selection_and_marks_leader_separately() {
        let mut v = View::new(false);
        v.key(KeyCode::Up.into());
        v.seek(4);
        assert_eq!(v.selected, "orders/6");
        let frame = screen(&v, 80, 22);
        assert!(
            frame.contains("* orders/7") && frame.contains(">  orders/6"),
            "{frame}"
        );
        assert!(
            frame.contains("orders/6 lag history") && frame.contains("Cause unknown."),
            "{frame}"
        );
        assert!(
            frame.contains("100% of measured positive growth"),
            "{frame}"
        );
        v.report.fail("timeout".into());
        let frame = screen(&v, 90, 25);
        assert!(frame.contains("STALE") && frame.contains("timeout") && !frame.contains("100%"));
    }

    #[test]
    fn pause_step_restart_resize_quit() {
        let mut v = View::new(false);
        assert!(screen(&v, 38, 8).contains("Resize to 80×22"));
        v.key(KeyCode::Char(' ').into());
        assert!(screen(&v, 80, 22).contains("PAUSED"));
        for _ in 0..20 {
            v.key(KeyCode::Right.into());
        }
        assert_eq!(v.tick, demo::LAST);
        v.key(KeyCode::Left.into());
        assert!(v.paused && v.tick == demo::LAST - 1);
        v.key(KeyCode::Char('r').into());
        assert!(!v.paused && v.tick == 0);
        v.key(KeyCode::Down.into());
        assert!(v.key(KeyCode::Char('q').into()));
        assert!(v.key(KeyCode::Esc.into()));
        assert!(v.key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)));
    }
}
