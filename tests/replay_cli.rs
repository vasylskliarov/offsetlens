use std::process::{Command, Output};

fn run(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_offsetlens"))
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn redirected_demo_explains_incident_and_recovery() {
    let output = run(&["demo", "--text"]);
    assert!(output.status.success());
    assert_eq!(output.stdout, run(&["demo"]).stdout);
    let text = String::from_utf8(output.stdout).unwrap();
    assert_eq!(text.matches("OFFLINE REPLAY").count(), 4);
    assert!(text.contains("orders/7 accounts for 100% of measured positive growth"));
    assert!(text.contains("commits +0.0/s. Cause unknown."));
    assert!(text.contains("orders/7 is draining"));
    assert!(text.contains("t=160.000s | lag 1600 offsets"));
    assert!(!text.contains('\x1b'));
}

#[test]
fn help_and_version_are_available_offline() {
    for args in [vec![], vec!["--help"], vec!["live", "--help"]] {
        let out = run(&args);
        assert!(out.status.success());
        let help = String::from_utf8(out.stdout).unwrap();
        assert!(help.contains("--timeout-ms"));
        assert!(help.contains(concat!("Developed by ", env!("CARGO_PKG_AUTHORS"))));
        assert!(help.contains(env!("CARGO_PKG_HOMEPAGE")));
    }
    assert_eq!(
        run(&["--version"]).stdout,
        concat!("offsetlens ", env!("CARGO_PKG_VERSION"), "\n").as_bytes()
    );
}

#[test]
fn invalid_arguments_fail_without_echoing_input() {
    for args in [
        vec!["demo", "--samples", "1"],
        vec!["demo", "extra"],
        vec!["live"],
        vec!["live", "--group", "g"],
        vec!["live", "--brokers", "localhost:9092"],
        vec!["live", "--group", "g", "--group", "h"],
        vec!["live", "--timeout-ms", "0"],
        vec!["live", "--samples", "0"],
        vec!["live", "--interval-ms", "100ms"],
        vec![
            "live",
            "--group",
            "g",
            "--brokers",
            "user:private-value@localhost:9092",
        ],
        vec!["live", "--group", "g", "--brokers", "localhost:65536"],
    ] {
        let out = run(&args);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        let err = String::from_utf8(out.stderr).unwrap();
        assert!(err.contains("--help") && !err.contains("private-value"));
        assert!(out.stdout.is_empty());
    }
}
