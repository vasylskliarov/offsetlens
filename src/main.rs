mod kafka;
mod ui;

use kafka::Config;
use offsetlens::{demo, Report, Snapshot};
use std::{
    io::{self, IsTerminal, Write},
    process::ExitCode,
    sync::mpsc::{self, Receiver},
    time::{Duration, Instant},
};

const HELP: &str = "\
OffsetLens • Find where Kafka consumer lag is growing

  offsetlens demo [--text]
  offsetlens live --brokers HOST:PORT[,HOST:PORT] --group ID
                  [--interval-ms N] [--timeout-ms N] [--text [--samples N]]
  offsetlens --help | --version

demo     Replay a synthetic incident offline. No Kafka or login required.
live     Inspect one group over PLAINTEXT. Only metadata and offsets.
         Use a trusted test network. No credentials, TLS or SASL.
         --interval-ms  delay after a sample (default 2000, range 100..3600000)
         --timeout-ms   whole snapshot budget (default 5000, range 100..120000)
--text   Print a finite report (automatic if input or output is redirected).
         --samples      live text snapshots (default 2, range 1..10000)
Keys     ↑/↓ select, Space pause/resume, q quit. Demo: ←/→ step, r restart.
Exit     0 success, 1 runtime or broker error, 2 invalid arguments.";

enum Mode {
    Help,
    Version,
    Demo,
    Live(Config),
}
struct Options {
    mode: Mode,
    text: bool,
    samples: usize,
}

fn endpoint(value: &str) -> bool {
    let Some((host, port)) = value.rsplit_once(':') else {
        return false;
    };
    let ipv6 = host
        .strip_prefix('[')
        .and_then(|v| v.strip_suffix(']'))
        .is_some_and(|v| v.parse::<std::net::Ipv6Addr>().is_ok());
    (ipv6
        || (!host.is_empty()
            && host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))))
        && port.parse::<u16>().is_ok_and(|n| n > 0)
}

fn parse(args: Vec<String>, redirected: bool) -> Result<Options, &'static str> {
    let mut args = args.iter().map(String::as_str);
    let command = args.next();
    let mut text = redirected;
    let mut seen = std::collections::HashSet::new();
    let (mut group, mut brokers) = ("", "");
    let (mut interval, mut timeout, mut samples) = (2000, 5000, 2);
    while let Some(flag) = args.next() {
        if !seen.insert(flag) {
            return Err("duplicate option");
        }
        if flag == "--help" || flag == "-h" {
            return parse(vec![], true);
        }
        if flag == "--text" {
            text = true;
            continue;
        }
        if command != Some("live") {
            return Err("unsupported argument");
        }
        let value = args
            .next()
            .filter(|s| !s.starts_with("--"))
            .ok_or("missing option value")?;
        match flag {
            "--group" => group = value,
            "--brokers" => brokers = value,
            "--interval-ms" => {
                interval = value
                    .parse()
                    .ok()
                    .filter(|n| (100..=3600000).contains(n))
                    .ok_or("--interval-ms must be 100..3600000")?
            }
            "--timeout-ms" => {
                timeout = value
                    .parse()
                    .ok()
                    .filter(|n| (100..=120000).contains(n))
                    .ok_or("--timeout-ms must be 100..120000")?
            }
            "--samples" => {
                samples = value
                    .parse()
                    .ok()
                    .filter(|n| (1..=10000).contains(n))
                    .ok_or("--samples must be 1..10000")?
            }
            _ => return Err("unknown option"),
        }
    }
    let mode = match command {
        None | Some("--help" | "-h") => Mode::Help,
        Some("--version" | "-V") => Mode::Version,
        Some("demo") => Mode::Demo,
        Some("live") => {
            if group.is_empty()
                || group.len() > 255
                || !group
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            {
                return Err(
                    "provide one --group ID (1..255 letters, digits, dots, dashes or underscores)",
                );
            }
            if !brokers.split(',').all(endpoint) {
                return Err("provide --brokers host:port[,host:port] without credentials");
            }
            if !text && seen.contains("--samples") {
                return Err("--samples requires --text");
            }
            Mode::Live(Config {
                brokers: brokers.into(),
                group: group.into(),
                interval: Duration::from_millis(interval),
                timeout: Duration::from_millis(timeout),
            })
        }
        _ => return Err("unknown command"),
    };
    Ok(Options {
        mode,
        text,
        samples,
    })
}

type Updates = Receiver<(Duration, Result<Snapshot, String>)>;

fn observe(config: Config) -> Result<Updates, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let (tx, rx) = mpsc::sync_channel(0);
    std::thread::spawn(move || {
        let start = Instant::now();
        loop {
            let snapshot = runtime.block_on(config.snapshot());
            if tx.send((start.elapsed(), snapshot)).is_err() {
                break;
            }
            std::thread::sleep(config.interval);
        }
    });
    Ok(rx)
}

fn run(opts: Options) -> Result<(), String> {
    let mut report = Report::default();
    let (group, updates) = match opts.mode {
        Mode::Help => {
            let author = env!("CARGO_PKG_AUTHORS");
            let site = env!("CARGO_PKG_HOMEPAGE");
            return print_text(&format!("{HELP}\n\nDeveloped by {author}\n{site}"));
        }
        Mode::Version => return print_text(concat!("offsetlens ", env!("CARGO_PKG_VERSION"))),
        Mode::Demo => (demo::GROUP.to_owned(), None),
        Mode::Live(config) => (config.group.clone(), Some(observe(config)?)),
    };
    if !opts.text {
        return ui::interactive(&group, updates);
    }
    if let Some(rx) = updates {
        for _ in 0..opts.samples {
            let (time, result) = rx.recv().map_err(|_| "sampler stopped")?;
            match result {
                Ok(samples) => report.update(time, samples),
                Err(e) => {
                    if !report.rows.is_empty() {
                        report.fail(e.clone());
                        print_text(&ui::text(&group, &report, "LIVE"))?;
                    }
                    return Err(e);
                }
            }
            print_text(&ui::text(&group, &report, "LIVE"))?;
        }
    } else {
        for tick in [0, 4, 9, demo::LAST] {
            print_text(&ui::text(&group, &demo::report(tick), "OFFLINE REPLAY"))?;
        }
    }
    Ok(())
}

fn print_text(s: &str) -> Result<(), String> {
    writeln!(io::stdout().lock(), "{s}").map_err(|e| e.to_string())
}

fn main() -> ExitCode {
    let redirected = !io::stdout().is_terminal() || !io::stdin().is_terminal();
    let args = std::env::args_os()
        .skip(1)
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
    match parse(args, redirected) {
        Err(e) => {
            eprintln!("offsetlens: {e}. Try offsetlens --help.");
            ExitCode::from(2)
        }
        Ok(opts) => match run(opts) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("offsetlens: {e}");
                ExitCode::FAILURE
            }
        },
    }
}
