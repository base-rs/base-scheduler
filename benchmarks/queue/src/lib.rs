// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! Bounded queue workloads, comparing `base_scheduler::bounded_queue` with Tokio's, kanal's and crossbeam's bounded channels.
//! Each process measures one workload on one queue and writes one [`base_benchmark`] record.

mod affinity;
mod channel;
mod executor;
pub mod options;
pub use options::{Cpus, Options, Queue, Workload};

use base_benchmark::{
    CurrentProcess, Interval, Metric, ProcessRecord, ResourceSource, Sample, Unit,
};
use channel::{Base, Channel, Crossbeam, Kanal, Tokio};
use executor::block_on;
use std::hint::black_box;
use std::io::{self, Write};
use std::process::ExitCode;
use std::thread;

/// The workload identity in every record.
pub const WORKLOAD: &str = "base-scheduler/queue";

/// Parse `arguments`, measure the workload, and write its record to `out`. Errors go to `errors`, and fail without a
/// record.
pub fn command(
    arguments: impl IntoIterator<Item = String>,
    out: &mut impl Write,
    errors: &mut impl Write,
) -> ExitCode {
    command_with(arguments, CurrentProcess, out, errors)
}

/// [`command`], measuring resource usage with `source`.
pub fn command_with<R: ResourceSource>(
    arguments: impl IntoIterator<Item = String>,
    source: R,
    out: &mut impl Write,
    errors: &mut impl Write,
) -> ExitCode {
    match Options::parse(arguments)
        .and_then(|options| measure(&options, source))
        .and_then(|record| record.emit(out))
    {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let _ = writeln!(errors, "base-scheduler-benchmark-queue: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Measure `options`, with resource usage from `source`.
pub fn measure<R: ResourceSource>(options: &Options, source: R) -> io::Result<ProcessRecord> {
    let sample = match options.queue {
        Queue::Base => run::<Base, R>(options, source),
        Queue::Tokio => run::<Tokio, R>(options, source),
        Queue::Kanal => run::<Kanal, R>(options, source),
        Queue::Crossbeam => run::<Crossbeam, R>(options, source),
    }?;
    Ok(ProcessRecord::new(WORKLOAD, options.parameters()).with_sample(sample))
}

// What the consumer saw, which checks that every message arrived once.
#[derive(Default)]
struct Received {
    count: u64,
    sum: u64,
    // Wakes of the consumer's thread, and of all producers' threads.
    consumer_wakes: u64,
    producer_wakes: u64,
}

fn run<C: Channel, R: ResourceSource>(options: &Options, source: R) -> io::Result<Sample> {
    let interval = Interval::start_with(source)?;
    let received = match options.workload {
        Workload::Local => local::<C>(options),
        Workload::Stream | Workload::Producers | Workload::Busy => threads::<C>(options),
    }?;
    let mut sample =
        check(&received, options.messages).and_then(|()| interval.finish(options.messages))?;
    if options.queue != Queue::Crossbeam {
        sample.push(Metric::total(
            "consumer_wakes",
            Unit::Count,
            received.consumer_wakes,
        ));
        sample.push(Metric::total(
            "producer_wakes",
            Unit::Count,
            received.producer_wakes,
        ));
    }
    Ok(sample)
}

// Fail unless every one of `messages` messages, numbered from zero, arrived once.
fn check(received: &Received, messages: u64) -> io::Result<()> {
    let expected = messages * (messages - 1) / 2;
    if received.count != messages || received.sum != expected {
        return Err(io::Error::other(format!(
            "received {} messages summing to {}, expected {messages} summing to {expected}",
            received.count, received.sum
        )));
    }
    Ok(())
}

// Pin the calling thread, `thread` of the workload's, as `options` say.
fn place(options: &Options, thread: usize) -> io::Result<()> {
    options
        .cpus
        .for_thread(thread)
        .map_or(Ok(()), affinity::pin)
}

// Fill the queue with a batch and drain it, on one thread, so that nothing waits.
fn local<C: Channel>(options: &Options) -> io::Result<Received> {
    place(options, 0)?;
    let (sender, mut receiver) = C::new(options.length);
    let batch = options.batch as u64;
    let (mut received, wakes) = block_on(async {
        let mut received = Received::default();
        let mut next = 0;
        while next < options.messages {
            let end = (next + batch).min(options.messages);
            for value in next..end {
                C::send(&sender, black_box(value))
                    .await
                    .expect("the receiver outlives every send");
            }
            let mut taken = 0;
            while taken < end - next {
                taken += C::receive(&mut receiver, options.batch, |value| {
                    received.count += 1;
                    received.sum += black_box(value);
                })
                .await as u64;
            }
            next = end;
        }
        received
    });
    received.consumer_wakes = wakes;
    Ok(received)
}

// Producer threads send to a consumer on this thread.
fn threads<C: Channel>(options: &Options) -> io::Result<Received> {
    place(options, 0)?;
    let (sender, mut receiver) = C::new(options.length);
    let share = options.messages / options.producers;
    thread::scope(|scope| {
        let producers: Vec<_> = (0..options.producers)
            .map(|producer| {
                let sender = sender.clone();
                scope.spawn(move || -> io::Result<u64> {
                    // A producer that cannot be placed sends nothing, so that the consumer ends.
                    place(options, 1 + producer as usize)?;
                    Ok(block_on(async {
                        for value in producer * share..(producer + 1) * share {
                            C::send(&sender, value)
                                .await
                                .expect("the receiver outlives every send");
                        }
                    })
                    .1)
                })
            })
            .collect();
        drop(sender);
        let work = options.work;
        let (mut received, wakes) = block_on(async {
            let mut received = Received::default();
            let mut state = 0u64;
            while C::receive(&mut receiver, options.batch, |value| {
                received.count += 1;
                received.sum += value;
                for _ in 0..work {
                    state = black_box(
                        state
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(value),
                    );
                }
            })
            .await
                != 0
            {}
            received
        });
        received.consumer_wakes = wakes;
        for producer in producers {
            received.producer_wakes += producer.join().unwrap()?;
        }
        Ok(received)
    })
}

#[cfg(test)]
mod tests;
