// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use base_benchmark::ResourceUsage;

// Resource usage that advances at every snapshot, or that fails after a number of them.
#[derive(Default)]
struct TestSource {
    remaining: Option<usize>,
    usage: ResourceUsage,
}

impl TestSource {
    fn failing_after(snapshots: usize) -> Self {
        Self {
            remaining: Some(snapshots),
            ..Self::default()
        }
    }
}

impl ResourceSource for TestSource {
    fn snapshot(&mut self) -> io::Result<ResourceUsage> {
        if let Some(remaining) = &mut self.remaining {
            if *remaining == 0 {
                return Err(io::Error::other("no resource usage in this test"));
            }
            *remaining -= 1;
        }
        self.usage.user_cpu_ns += 1_000;
        Ok(self.usage)
    }

    fn resolution_ns(&self) -> u64 {
        1
    }
}

fn options(arguments: &[&str]) -> Options {
    Options::parse(arguments.iter().map(|argument| (*argument).to_owned())).unwrap()
}

fn metric(record: &ProcessRecord, name: &str) -> Option<f64> {
    let record = serde_json::to_value(record).unwrap();
    record["samples"][0]["metrics"]
        .as_array()
        .unwrap()
        .iter()
        .find(|metric| metric["name"] == name)
        .map(|metric| metric["measurement"]["value"].as_f64().unwrap())
}

#[test]
fn every_workload_carries_every_message_on_every_queue() {
    for workload in [
        &["--workload", "local"][..],
        &["--workload", "stream"],
        &["--workload", "producers", "--producers", "3"],
        &["--workload", "busy", "--work", "4"],
    ] {
        for queue in ["base", "tokio", "kanal", "crossbeam"] {
            let mut arguments = workload.to_vec();
            arguments.extend([
                "--queue",
                queue,
                "--messages",
                "3000",
                "--length",
                "8",
                "--batch",
                "4",
            ]);
            let record = measure(&options(&arguments), TestSource::default()).unwrap();
            let wakes = metric(&record, "consumer_wakes");
            assert_eq!(wakes.is_some(), queue != "crossbeam", "{arguments:?}");
            assert_eq!(
                metric(&record, "producer_wakes").is_some(),
                queue != "crossbeam"
            );
        }
    }
}

// Pinned to the CPU each thread already runs on; a CPU a set cannot hold is refused, and one the host lacks fails
// without a record.
#[cfg(target_os = "linux")]
#[test]
fn threads_run_on_the_cpus_given() {
    // SAFETY: Reads the calling thread's CPU.
    let cpu = unsafe { libc::sched_getcpu() }.to_string();
    // On a thread of its own, which pinning would otherwise leave pinned.
    let pinned = |workload: &str, cpus: &str| {
        let options = options(&["--workload", workload, "--messages", "64", "--cpus", cpus]);
        thread::spawn(move || measure(&options, TestSource::default()).unwrap()).join()
    };
    for workload in ["local", "stream"] {
        let record = serde_json::to_value(pinned(workload, &cpu).unwrap()).unwrap();
        assert_eq!(record["parameters"]["cpus"][0], cpu.parse::<u64>().unwrap());
    }
    let error = Options::parse(["--cpus", "100000"].map(str::to_owned)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(
        error.to_string(),
        "--cpus 100000 is beyond a CPU set's 1024"
    );
    // The highest CPU a set holds, which no test host has.
    assert!(pinned("local", "1023").is_err());
    let absent = thread::spawn(|| affinity::pin(1023))
        .join()
        .unwrap()
        .unwrap_err();
    assert!(
        absent
            .to_string()
            .starts_with("pinning a thread to CPU 1023: "),
        "{absent}"
    );
}

#[cfg(not(target_os = "linux"))]
#[test]
fn threads_are_pinned_only_on_linux() {
    let error = Options::parse(["--cpus", "0"].map(str::to_owned)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    assert_eq!(error.to_string(), "--cpus pins threads only on Linux");
}

#[test]
fn a_measurement_without_resource_usage_fails() {
    let options = options(&["--messages", "8"]);
    assert!(measure(&options, TestSource::failing_after(0)).is_err());
    assert!(measure(&options, TestSource::failing_after(1)).is_err());
}

#[test]
fn a_lost_or_repeated_message_fails_the_check() {
    let received = |count, sum| Received {
        count,
        sum,
        ..Received::default()
    };
    assert!(check(&received(4, 6), 4).is_ok());
    assert!(check(&received(3, 6), 4).is_err());
    assert!(check(&received(4, 5), 4).is_err());
}

#[test]
fn the_command_writes_one_record_or_an_error() {
    let arguments = |list: &[&str]| {
        list.iter()
            .map(|argument| (*argument).to_owned())
            .collect::<Vec<_>>()
    };
    let (mut out, mut errors) = (Vec::new(), Vec::new());
    // Measured with a test source of resource usage, which every platform has.
    assert_eq!(
        command_with(
            arguments(&["--messages", "64"]),
            TestSource::default(),
            &mut out,
            &mut errors
        ),
        ExitCode::SUCCESS
    );
    let record: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(record["workload"], WORKLOAD);
    assert_eq!(record["parameters"]["queue"], "base");
    assert!(errors.is_empty());
    let (mut out, mut errors) = (Vec::new(), Vec::new());
    assert_eq!(
        command(arguments(&["--queue", "none"]), &mut out, &mut errors),
        ExitCode::FAILURE
    );
    assert!(out.is_empty());
    assert_eq!(
        String::from_utf8(errors).unwrap(),
        "base-scheduler-benchmark-queue: invalid --queue \"none\": expected base, tokio, kanal or crossbeam\n"
    );
}

#[test]
fn options_have_defaults_and_reject_what_does_not_apply() {
    let defaults = options(&[]);
    assert_eq!(
        defaults.parameters(),
        serde_json::json!({
            "workload": "local", "queue": "base", "messages": 3_200_000, "length": 256, "batch": 32,
            "producers": 1, "work": 0, "cpus": [],
        })
    );
    // The consumer on the first, the producers on the rest in turn, or all on the only one.
    let on = |cpus: &[usize]| {
        (0..4)
            .map(|thread| Cpus(cpus.to_vec()).for_thread(thread).unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(on(&[1, 2, 3]), [1, 2, 3, 2]);
    assert_eq!(on(&[5]), [5, 5, 5, 5]);
    assert_eq!(defaults.cpus.for_thread(0), None);
    #[cfg(target_os = "linux")]
    {
        let pinned = options(&["--cpus", "2,3"]);
        assert_eq!(pinned.cpus, Cpus(vec![2, 3]));
        assert_eq!(pinned.parameters()["cpus"], serde_json::json!([2, 3]));
    }
    assert_eq!(options(&["--workload", "producers"]).producers, 4);
    assert_eq!(options(&["--workload", "busy"]).work, 40);
    assert_eq!(options(&["--workload", "busy", "--work", "0"]).work, 0);
    for (arguments, message) in [
        (
            &["messages"][..],
            "expected --name value, found \"messages\"",
        ),
        (&["--messages"], "missing value for --messages"),
        (
            &["--batch", "1", "--batch", "2"],
            "duplicate option --batch",
        ),
        (
            &["--workload", "all"],
            "invalid --workload \"all\": expected local, stream, producers or busy",
        ),
        (
            &["--length", "many"],
            "invalid --length \"many\": invalid digit found in string",
        ),
        (&["--messages", "0"], "--messages must be positive"),
        (&["--length", "0"], "--length must be positive"),
        (
            &["--batch", "-1"],
            "invalid --batch \"-1\": invalid digit found in string",
        ),
        (
            &["--workload", "producers", "--producers", "0"],
            "--producers must be positive",
        ),
        (
            &["--workload", "busy", "--work", "some"],
            "invalid --work \"some\": invalid digit found in string",
        ),
        (
            &["--cpus", "2,x"],
            "invalid --cpus \"2,x\": expected CPU numbers, as 2,3",
        ),
        (&["--size", "1"], "unknown option --size"),
        (
            &["--work", "1"],
            "--work does not apply to the local workload",
        ),
        (
            &["--workload", "stream", "--producers", "2"],
            "--producers does not apply to the stream workload",
        ),
        (
            &["--length", "4", "--batch", "8"],
            "--batch must not exceed --length for the local workload",
        ),
        (
            &[
                "--workload",
                "producers",
                "--producers",
                "3",
                "--messages",
                "100",
            ],
            "--messages must be a multiple of --producers",
        ),
    ] {
        let error =
            Options::parse(arguments.iter().map(|argument| (*argument).to_owned())).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), message, "{arguments:?}");
    }
    // A batch larger than the queue applies only where one thread fills it.
    assert_eq!(
        options(&["--workload", "stream", "--length", "4", "--batch", "8"]).batch,
        8
    );
}
