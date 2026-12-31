// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use std::process::Command;

const BINARY: &str = env!("CARGO_BIN_EXE_base-scheduler-benchmark-queue");

#[cfg(unix)]
#[test]
fn the_binary_writes_one_record() {
    let output = Command::new(BINARY)
        .args(["--workload", "stream", "--messages", "100"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let record: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(record["samples"][0]["operations"], 100);
}

// Process resource usage comes from `getrusage`, so elsewhere every measurement fails.
#[cfg(not(unix))]
#[test]
fn the_binary_fails_without_process_resource_usage() {
    let output = Command::new(BINARY)
        .args(["--messages", "100"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("getrusage"));
}

#[test]
fn invalid_options_fail_without_a_record() {
    let output = Command::new(BINARY).args(["--messages"]).output().unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("missing value for --messages"));
}
