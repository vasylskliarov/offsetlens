use std::process::Command;

#[test]
fn text_demo_points_to_the_particular_partition() {
    let output = Command::new(env!("CARGO_BIN_EXE_offsetlens"))
        .args(["demo", "--text"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("orders/7 accounts for 100% of growth"));
    assert!(stdout.contains("commits +0/s"));
    assert!(stdout.contains("OFFLINE REPLAY"));
}
