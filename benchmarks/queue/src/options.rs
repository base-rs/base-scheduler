// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The workload's options, parsed from `--name value` pairs.

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt::Display;
use std::io;
use std::str::FromStr;

/// What one process measures.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Workload {
    /// One thread fills the queue with a batch and drains it, again and again: the queue's own instructions.
    Local,
    /// One producer thread sends to one consumer thread, which waits whenever it catches up.
    Stream,
    /// Several producer threads send to one consumer thread.
    Producers,
    /// As `Stream`, with work for each message on the consumer, which then falls behind.
    Busy,
}

/// Which queue carries the messages.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Queue {
    /// `base_scheduler::bounded_queue`.
    Base,
    /// `tokio::sync::mpsc::channel`.
    Tokio,
    /// `kanal::bounded_async`.
    Kanal,
    /// `crossbeam_channel::bounded`, which blocks threads rather than waiting as a future.
    Crossbeam,
}

/// One process's options.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Options {
    pub workload: Workload,
    pub queue: Queue,
    /// Messages sent in all.
    pub messages: u64,
    /// The queue's length limit.
    pub length: usize,
    /// The most messages one receive takes, and for `Local` the messages sent before each drain.
    pub batch: usize,
    /// Producer threads for `Producers`, which share the messages.
    pub producers: u64,
    /// Dependent multiply-add steps for each message the `Busy` consumer takes.
    pub work: u64,
    /// The CPUs the threads are pinned to, the consumer to the first and the producers to the rest in turn, or none
    /// to leave them where the operating system puts them.
    pub cpus: Cpus,
}

/// A list of CPUs, written `2,3`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Cpus(pub Vec<usize>);

impl Cpus {
    /// The CPU for thread `thread`, if pinned: the first for the consumer, thread 0, and the rest in turn for the
    /// producers, or the first for them too if it is the only one.
    pub fn for_thread(&self, thread: usize) -> Option<usize> {
        match self.0.as_slice() {
            [] => None,
            [only] => Some(*only),
            [consumer, ..] if thread == 0 => Some(*consumer),
            [_, producers @ ..] => Some(producers[(thread - 1) % producers.len()]),
        }
    }
}

impl FromStr for Cpus {
    type Err = String;

    fn from_str(list: &str) -> Result<Self, String> {
        list.split(',')
            .map(|cpu| {
                cpu.parse()
                    .map_err(|_| "expected CPU numbers, as 2,3".to_owned())
            })
            .collect::<Result<_, _>>()
            .map(Self)
    }
}

impl Workload {
    pub fn name(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Stream => "stream",
            Self::Producers => "producers",
            Self::Busy => "busy",
        }
    }
}

impl FromStr for Workload {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, String> {
        [Self::Local, Self::Stream, Self::Producers, Self::Busy]
            .into_iter()
            .find(|workload| workload.name() == name)
            .ok_or_else(|| "expected local, stream, producers or busy".to_owned())
    }
}

impl Queue {
    pub fn name(self) -> &'static str {
        match self {
            Self::Base => "base",
            Self::Tokio => "tokio",
            Self::Kanal => "kanal",
            Self::Crossbeam => "crossbeam",
        }
    }
}

impl FromStr for Queue {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, String> {
        [Self::Base, Self::Tokio, Self::Kanal, Self::Crossbeam]
            .into_iter()
            .find(|queue| queue.name() == name)
            .ok_or_else(|| "expected base, tokio, kanal or crossbeam".to_owned())
    }
}

impl Options {
    /// Parse `--name value` options. Unknown, duplicate, incomplete and inapplicable options are errors, as are invalid
    /// values.
    // SECURITY: Counts have no upper limit, so huge values can exhaust memory or run indefinitely. Arguments come only
    // from the operator and the repository's scenario metadata, who can already run arbitrary code here, and every
    // failure exits without a record.
    pub fn parse(arguments: impl IntoIterator<Item = String>) -> io::Result<Self> {
        let mut arguments = Arguments::parse(arguments)?;
        let workload = arguments.take("workload", Workload::Local)?;
        let options = Self {
            workload,
            queue: arguments.take("queue", Queue::Base)?,
            messages: arguments.positive("messages", 3_200_000)?,
            length: arguments.positive("length", 256)?,
            batch: arguments.positive("batch", 32)?,
            producers: if workload == Workload::Producers {
                arguments.positive("producers", 4)?
            } else {
                1
            },
            work: if workload == Workload::Busy {
                arguments.take("work", 40)?
            } else {
                0
            },
            cpus: arguments.take("cpus", Cpus::default())?,
        };
        arguments.finish(workload)?;
        crate::affinity::check(&options.cpus)?;
        if workload == Workload::Local && options.batch > options.length {
            return Err(invalid(
                "--batch must not exceed --length for the local workload",
            ));
        }
        if !options.messages.is_multiple_of(options.producers) {
            return Err(invalid("--messages must be a multiple of --producers"));
        }
        Ok(options)
    }

    /// Every option that changes the work, for the record's parameters.
    pub fn parameters(&self) -> Value {
        json!({
            "workload": self.workload.name(),
            "queue": self.queue.name(),
            "messages": self.messages,
            "length": self.length,
            "batch": self.batch,
            "producers": self.producers,
            "work": self.work,
            "cpus": self.cpus.0,
        })
    }
}

struct Arguments(BTreeMap<String, String>);

impl Arguments {
    fn parse(arguments: impl IntoIterator<Item = String>) -> io::Result<Self> {
        let mut values = BTreeMap::new();
        let mut arguments = arguments.into_iter();
        while let Some(argument) = arguments.next() {
            let Some(name) = argument.strip_prefix("--") else {
                return Err(invalid(format!(
                    "expected --name value, found {argument:?}"
                )));
            };
            let value = arguments
                .next()
                .ok_or_else(|| invalid(format!("missing value for --{name}")))?;
            if values.insert(name.to_owned(), value).is_some() {
                return Err(invalid(format!("duplicate option --{name}")));
            }
        }
        Ok(Self(values))
    }

    fn take<T: FromStr<Err: Display>>(&mut self, name: &str, default: T) -> io::Result<T> {
        self.0.remove(name).map_or(Ok(default), |value| {
            value
                .parse()
                .map_err(|error| invalid(format!("invalid --{name} {value:?}: {error}")))
        })
    }

    fn positive<T: FromStr<Err: Display> + Default + PartialEq>(
        &mut self,
        name: &str,
        default: T,
    ) -> io::Result<T> {
        let value = self.take(name, default)?;
        if value == T::default() {
            return Err(invalid(format!("--{name} must be positive")));
        }
        Ok(value)
    }

    fn finish(self, workload: Workload) -> io::Result<()> {
        match self.0.into_keys().next() {
            Some(name) if !OPTIONS.contains(&name.as_str()) => {
                Err(invalid(format!("unknown option --{name}")))
            }
            Some(name) => Err(invalid(format!(
                "--{name} does not apply to the {} workload",
                workload.name()
            ))),
            None => Ok(()),
        }
    }
}

const OPTIONS: &[&str] = &[
    "workload",
    "queue",
    "messages",
    "length",
    "batch",
    "producers",
    "work",
    "cpus",
];

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}
