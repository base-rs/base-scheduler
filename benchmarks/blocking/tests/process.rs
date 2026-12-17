// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::process::Command;

const BINARY: &str = env!("CARGO_BIN_EXE_base-scheduler-benchmark-blocking");

#[test]
fn the_binary_writes_one_record_or_fails_with_usage() {
    let output = Command::new(BINARY)
        .args(["native", "2", "2", "1", "3"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let record: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(record["operations"], 6.0);
    let output = Command::new(BINARY).output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).starts_with("Usage:"));
}
