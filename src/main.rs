use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use offsetlens::{concentrated, lag, replay, replay_rates, LAST_TICK, PARTITIONS};
use ratatui::{
    layout::{Constraint, Layout},
    style::{Color, Modifier, Style},
    widgets::{Block, Borders, Paragraph, Row, Sparkline, Table},
    Frame,
};
use std::{
    error::Error,
    io,
    time::{Duration, Instant},
};

fn rows(tick: u64) -> Vec<(u8, Option<offsetlens::Rates>)> {
    let mut data = PARTITIONS.map(|p| (p, replay_rates(p, tick))).to_vec();
    data.sort_by(|a, b| {
        b.1.map_or(f64::NEG_INFINITY, |r| r.growth)
            .total_cmp(&a.1.map_or(f64::NEG_INFINITY, |r| r.growth))
            .then_with(|| a.0.cmp(&b.0))
    });
    data
}

fn evidence(tick: u64) -> String {
    let rates = PARTITIONS.map(|p| replay_rates(p, tick));
    if let Some((i, share)) = concentrated(&rates) {
        let rate = rates[i].unwrap();
        format!("orders/{} accounts for {:.0}% of growth. Log end +{:.0}/s, commits +{:.0}/s. Check consumer logs and commit errors.", PARTITIONS[i], share*100.0, rate.input,rate.commit)
    } else if tick == 0 {
        "Collecting a baseline. No rates from one sample.".into()
    } else if rates.iter().flatten().any(|r| r.growth < 0.0) {
        "Backlog is draining in the latest sample. Continue to watch commits.".into()
    } else {
        "No sustained conclusion from a single interval. No concentrated growth observed.".into()
    }
}

fn draw(frame: &mut Frame<'_>, tick: u64, paused: bool, selected: u8) {
    let chunks = Layout::vertical([
        Constraint::Length(3),
        Constraint::Length(8),
        Constraint::Length(4),
        Constraint::Min(3),
        Constraint::Length(1),
    ])
    .split(frame.area());
    let data = rows(tick);
    let total: u64 = PARTITIONS
        .iter()
        .filter_map(|p| lag(replay(*p, tick)))
        .sum();
    let top = format!(
        "order-worker  |  t={:03}s  |  lag {total} offsets  |  {}",
        tick * 10,
        if paused {
            "PAUSED"
        } else if tick == LAST_TICK {
            "END"
        } else {
            "PLAYING"
        }
    );
    frame.render_widget(
        Paragraph::new(top).block(Block::bordered().title(" OffsetLens / OFFLINE REPLAY ")),
        chunks[0],
    );
    let table = Table::new(
        data.iter().map(|(p, rate)| {
            let (delta, input, commit) =
                rate.map_or(("—".into(), "—".into(), "—".into()), |v| {
                    (
                        format!("{:+.0}", v.growth),
                        format!("{:.0}", v.input),
                        format!("{:.0}", v.commit),
                    )
                });
            let mark = if *p == selected { ">" } else { " " };
            let row = Row::new([
                format!("{mark} orders/{p}"),
                lag(replay(*p, tick)).map_or("—".into(), |v| v.to_string()),
                delta,
                input,
                commit,
            ]);
            if *p == selected {
                row.style(Style::new().fg(Color::Black).bg(Color::Cyan))
            } else {
                row
            }
        }),
        [
            Constraint::Percentage(27),
            Constraint::Percentage(16),
            Constraint::Percentage(17),
            Constraint::Percentage(20),
            Constraint::Percentage(20),
        ],
    )
    .header(
        Row::new(["Partition", "Lag", "Δ lag/s", "Log end/s", "Commit/s"])
            .style(Style::new().add_modifier(Modifier::BOLD)),
    )
    .block(Block::bordered().title(" Partitions by lag growth "));
    frame.render_widget(table, chunks[1]);
    frame.render_widget(
        Paragraph::new(evidence(tick))
            .wrap(ratatui::widgets::Wrap { trim: true })
            .block(Block::bordered().title(" What the offsets show ")),
        chunks[2],
    );
    let partition = selected;
    let history = (0..=tick)
        .filter_map(|t| lag(replay(partition, t)))
        .collect::<Vec<_>>();
    frame.render_widget(
        Sparkline::default()
            .data(&history)
            .style(Style::new().fg(Color::Cyan))
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(format!(" orders/{partition} lag history ")),
            ),
        chunks[3],
    );
    frame.render_widget(
        Paragraph::new("↑/↓ Select  Space Pause  ←/→ Step  r Restart  q Quit"),
        chunks[4],
    );
}

fn text_report() {
    let tick = 4;
    println!(
        "OffsetLens | order-worker | OFFLINE REPLAY | t={}s",
        tick * 10
    );
    for (p, r) in rows(tick) {
        let s = r.unwrap();
        println!(
            "orders/{p:<2}  lag {:>5}  Δ {:>+4.0}/s  log end {:>3.0}/s  commit {:>3.0}/s",
            lag(replay(p, tick)).unwrap(),
            s.growth,
            s.input,
            s.commit
        );
    }
    println!("{}", evidence(tick));
}

fn run(mut terminal: ratatui::DefaultTerminal) -> io::Result<()> {
    let (mut tick, mut paused, mut selected) = (0_u64, false, PARTITIONS[0]);
    let mut last = Instant::now();
    loop {
        if !paused && last.elapsed() >= Duration::from_secs(1) {
            tick = (tick + 1).min(LAST_TICK);
            last = Instant::now();
        }
        terminal.draw(|frame| draw(frame, tick, paused, selected))?;
        if event::poll(Duration::from_millis(100))? {
            if let Event::Key(key) = event::read()? {
                if key.kind == KeyEventKind::Release {
                    continue;
                }
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => return Ok(()),
                    KeyCode::Char('c') if key.modifiers.contains(event::KeyModifiers::CONTROL) => {
                        return Ok(())
                    }
                    KeyCode::Char(' ') => {
                        paused = !paused;
                        last = Instant::now();
                    }
                    KeyCode::Char('r') => {
                        tick = 0;
                        paused = false;
                        last = Instant::now();
                    }
                    KeyCode::Up | KeyCode::Down => {
                        let current = rows(tick);
                        let index = current
                            .iter()
                            .position(|row| row.0 == selected)
                            .unwrap_or(0);
                        let next = if key.code == KeyCode::Up {
                            index.saturating_sub(1)
                        } else {
                            (index + 1).min(current.len() - 1)
                        };
                        selected = current[next].0;
                    }
                    KeyCode::Left => {
                        paused = true;
                        tick = tick.saturating_sub(1);
                    }
                    KeyCode::Right => {
                        paused = true;
                        tick = (tick + 1).min(LAST_TICK);
                    }
                    _ => {}
                }
            }
        }
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--help"] || args.is_empty() {
        println!("Usage: offsetlens demo [--text]");
    } else if args == ["demo", "--text"] {
        text_report();
    } else if args == ["demo"] {
        let terminal = ratatui::try_init()?;
        let result = run(terminal);
        ratatui::restore();
        result?;
    } else {
        return Err("Usage: offsetlens demo [--text]".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::{backend::TestBackend, Terminal};

    #[test]
    fn incident_frame_renders_evidence_and_selected_history() {
        let mut terminal = Terminal::new(TestBackend::new(108, 25)).unwrap();
        terminal.draw(|frame| draw(frame, 4, true, 7)).unwrap();
        let screen = terminal
            .backend()
            .buffer()
            .content
            .chunks(108)
            .map(|line| line.iter().map(|cell| cell.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            screen.contains("orders/7 accounts for 100% of growth"),
            "{screen}"
        );
        assert!(screen.contains("orders/7 lag history"), "{screen}");
        assert!(screen.contains("PAUSED"), "{screen}");
    }
}
