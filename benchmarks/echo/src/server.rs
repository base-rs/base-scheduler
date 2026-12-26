// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

#[cfg(target_os = "linux")]
use base_scheduler::SocketReceiveMessage;

use crate::Result;
use base_scheduler::{
    BufferPooling, Cancellation, IoBuf, SocketAccept, SocketReceiveFlags, SocketRegistration,
    SocketSendFlags, SocketSetOption, SocketStreamReader, SocketStreamReading, SocketStreamWriter,
    SocketStreamWriting, Spawn, TcpNoDelay,
};
use base_scheduler_tokio::TokioScheduler;
use std::{
    io::{self, IoSlice, IoSliceMut, Write},
    net::TcpListener,
    ops::Range,
    sync::Arc,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const BUFFER_SIZE: usize = 65536;
// Vectored modes scatter each read across two halves of the same total storage.
const HALF: usize = BUFFER_SIZE / 2;

// Which stream calls a scheduler's echo loop uses for its payload.
#[derive(Clone, Copy)]
enum Payload {
    Owned,
    Borrowed,
    Vectored,
    OwnedVectored,
    Pooled,
}

fn ready(listener: &TcpListener) {
    println!("{}", listener.local_addr().expect("listener address"));
    io::stdout().flush().expect("report listener address");
}

// A Native server's last line of output, after serving: its stall rescue counts with the `diagnostics` feature, or null without it.
fn report_rescues<S: base_scheduler_native::Selector>(
    scheduler: &base_scheduler_native::NativeScheduler<S>,
) {
    #[cfg(feature = "diagnostics")]
    let rescues = {
        let statistics = scheduler.rescue_statistics();
        serde_json::json!({
            "stuck_polls": statistics.stuck_polls,
            "long_batches": statistics.long_batches,
            "leaving_idle": statistics.leaving_idle,
            "timers": statistics.timers,
        })
    };
    #[cfg(not(feature = "diagnostics"))]
    let rescues = {
        let _ = scheduler;
        serde_json::Value::Null
    };
    // Best effort: a reader may have stopped after the address line, and serving has already succeeded.
    let mut stdout = io::stdout();
    let _ = writeln!(stdout, "{}", serde_json::json!({ "rescues": rescues }))
        .and_then(|()| stdout.flush());
}

async fn tokio_server(listener: TcpListener, connections: usize) {
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");
    let listener =
        tokio::net::TcpListener::from_std(listener).expect("Tokio listener registration");
    let mut tasks = Vec::with_capacity(connections);
    for _ in 0..connections {
        let (mut socket, _) = listener.accept().await.expect("accept connection");
        socket.set_nodelay(true).expect("TCP_NODELAY");
        tasks.push(tokio::spawn(async move {
            let mut buffer = vec![0; BUFFER_SIZE];
            loop {
                let count = socket.read(&mut buffer).await.expect("echo read");
                if count == 0 {
                    return;
                }
                socket
                    .write_all(&buffer[..count])
                    .await
                    .expect("echo write");
            }
        }));
    }
    for task in tasks {
        task.await.expect("echo task failed");
    }
}

async fn echo<S: SocketStreamReading + SocketStreamWriting>(scheduler: &S, socket: S::Socket)
where
    S::Socket: 'static,
{
    let cancellation = connection_cancellation();
    let mut reader = scheduler
        .socket_stream_reader(&socket)
        .expect("stream reader");
    let mut writer = scheduler
        .socket_stream_writer(&socket)
        .expect("stream writer");
    let mut buffer = vec![0; BUFFER_SIZE];
    loop {
        let (result, returned) = reader.read_owned(buffer, &cancellation).await;
        buffer = returned;
        let count = result.expect("echo operation");
        if count == 0 {
            return;
        }
        let mut sent = 0;
        while sent < count {
            let (result, returned) = writer
                .write_owned(buffer.slice(sent..count), &cancellation)
                .await;
            buffer = returned.into_inner();
            let count = result.expect("echo operation");
            assert!(count != 0, "echo write made zero progress");
            sent += count;
        }
    }
}

// The historical polling and monitor modes now share the bound borrowed fast path.
async fn echo_poll<S: SocketStreamReading + SocketStreamWriting>(scheduler: &S, socket: S::Socket)
where
    S::Socket: 'static,
{
    echo_monitor(scheduler, socket).await;
}

async fn echo_monitor<S>(scheduler: &S, socket: S::Socket)
where
    S: SocketStreamReading + SocketStreamWriting,
    S::Socket: 'static,
{
    let cancellation = connection_cancellation();
    let mut reader = scheduler
        .socket_stream_reader(&socket)
        .expect("stream reader");
    let mut writer = scheduler
        .socket_stream_writer(&socket)
        .expect("stream writer");
    let mut buffer = vec![0; BUFFER_SIZE];
    loop {
        let count = reader
            .read_into(&mut buffer, &cancellation)
            .await
            .expect("stream read");
        if count == 0 {
            return;
        }
        let mut sent = 0;
        while sent < count {
            let written = writer
                .write(&buffer[sent..count], &cancellation)
                .await
                .expect("stream write");
            assert!(written != 0, "stream write made zero progress");
            sent += written;
        }
    }
}

// Each read returns a chunk acquired from the reader's default pool of two
// 64 KiB slots; the echo borrows it and drops it before the next read.
async fn echo_pooled<S>(scheduler: &S, socket: S::Socket)
where
    S: SocketStreamReading + SocketStreamWriting,
    S::Socket: 'static,
{
    let cancellation = connection_cancellation();
    let mut reader = scheduler
        .socket_stream_reader(&socket)
        .expect("stream reader");
    let mut writer = scheduler
        .socket_stream_writer(&socket)
        .expect("stream writer");
    while let Some(chunk) = reader.read(&cancellation).await.expect("pooled read") {
        let mut bytes = chunk.as_ref();
        while !bytes.is_empty() {
            let written = writer
                .write(bytes, &cancellation)
                .await
                .expect("stream write");
            assert!(written != 0, "stream write made zero progress");
            bytes = &bytes[written..];
        }
    }
}

// The unsent part of `sent..count` in each half of the connection buffer, as
// ranges of the whole buffer. Either may be empty.
fn unsent_halves(sent: usize, count: usize) -> (Range<usize>, Range<usize>) {
    (
        sent.min(HALF)..count.min(HALF),
        sent.max(HALF)..count.max(HALF),
    )
}

async fn echo_vectored<S>(scheduler: &S, socket: S::Socket)
where
    S: SocketStreamReading + SocketStreamWriting,
    S::Socket: 'static,
{
    let cancellation = connection_cancellation();
    let mut reader = scheduler
        .socket_stream_reader(&socket)
        .expect("stream reader");
    let mut writer = scheduler
        .socket_stream_writer(&socket)
        .expect("stream writer");
    let mut buffer = vec![0; BUFFER_SIZE];
    loop {
        let count = {
            let (head, tail) = buffer.split_at_mut(HALF);
            reader
                .read_vectored(
                    &mut [IoSliceMut::new(head), IoSliceMut::new(tail)],
                    &cancellation,
                )
                .await
                .expect("vectored read")
        };
        if count == 0 {
            return;
        }
        let mut sent = 0;
        while sent < count {
            let (head, tail) = unsent_halves(sent, count);
            let written = writer
                .write_vectored(
                    &[IoSlice::new(&buffer[head]), IoSlice::new(&buffer[tail])],
                    &cancellation,
                )
                .await
                .expect("vectored write");
            assert!(written != 0, "vectored write made zero progress");
            sent += written;
        }
    }
}

// Owned arrays carry no prepared I/O vectors, as an application passing
// plain buffers would.
async fn echo_owned_vectored<S>(scheduler: &S, socket: S::Socket)
where
    S: SocketStreamReading + SocketStreamWriting,
    S::Socket: 'static,
{
    let cancellation = connection_cancellation();
    let mut reader = scheduler
        .socket_stream_reader(&socket)
        .expect("stream reader");
    let mut writer = scheduler
        .socket_stream_writer(&socket)
        .expect("stream writer");
    let mut buffers = [vec![0; HALF], vec![0; HALF]];
    loop {
        let (result, returned) = reader
            .read_owned_vectored(buffers, SocketReceiveFlags::default(), &cancellation)
            .await;
        buffers = returned;
        let count = result.expect("owned vectored read").bytes;
        if count == 0 {
            return;
        }
        let mut sent = 0;
        while sent < count {
            let (head, tail) = unsent_halves(sent, count);
            let [first, second] = buffers;
            let (result, [first, second]) = writer
                .write_owned_vectored(
                    [
                        first.slice(head),
                        second.slice(tail.start - HALF..tail.end - HALF),
                    ],
                    SocketSendFlags::default(),
                    &cancellation,
                )
                .await;
            buffers = [first.into_inner(), second.into_inner()];
            let written = result.expect("owned vectored write");
            assert!(written != 0, "owned vectored write made zero progress");
            sent += written;
        }
    }
}

#[cfg(target_os = "linux")]
async fn multishot_server(
    scheduler: Arc<base_scheduler_native::NativeScheduler<base_scheduler_iouring::IoUringSelector>>,
    listener: TcpListener,
    connections: usize,
) {
    let listener = scheduler
        .register_listener(listener)
        .expect("register listener");
    let cancellation = connection_cancellation();
    let mut tasks = Vec::with_capacity(connections);
    for _ in 0..connections {
        let (socket, _) = scheduler
            .socket_accept(&listener, &cancellation)
            .await
            .expect("accept connection");
        scheduler
            .socket_set_option(&socket, TcpNoDelay, true, &cancellation)
            .await
            .expect("TCP_NODELAY");
        let shared = Arc::clone(&scheduler);
        tasks.push(
            scheduler
                .spawn(async move {
                    let cancellation = connection_cancellation();
                    let mut receiving = shared
                        .selector()
                        .socket_recvmsg_multishot(
                            &socket,
                            base_scheduler_iouring::RecvMsgMultishotOptions::default(),
                            SocketReceiveFlags::default(),
                            &cancellation,
                        )
                        .await
                        .expect("start multishot receive");
                    let mut writer = shared.socket_stream_writer(&socket).expect("stream writer");
                    while let Some(message) = receiving
                        .receive(&cancellation)
                        .await
                        .expect("multishot receive")
                    {
                        let mut bytes = message.payload();
                        while !bytes.is_empty() {
                            let sent = writer
                                .write(bytes, &cancellation)
                                .await
                                .expect("echo write");
                            assert_ne!(sent, 0, "echo write made zero progress");
                            bytes = &bytes[sent..];
                        }
                        // Return this buffer to the backend's fixed receive pool.
                        drop(message);
                    }
                    receiving.close().await.expect("retire multishot receive");
                })
                .expect("spawn echo task"),
        );
    }
    for task in tasks {
        task.await.expect("echo task failed");
    }
}

async fn scheduler_server<S>(
    scheduler: Arc<S>,
    listener: TcpListener,
    connections: usize,
    payload: Payload,
) where
    S: SocketRegistration
        + SocketAccept
        + SocketStreamWriting
        + SocketStreamReading
        + BufferPooling
        + SocketSetOption<TcpNoDelay>
        + Spawn
        + Send
        + Sync
        + 'static,
    S::Socket: 'static,
{
    let listener = scheduler
        .register_listener(listener)
        .expect("scheduler listener registration");
    let mut tasks = Vec::with_capacity(connections);
    let cancellation = connection_cancellation();
    for _ in 0..connections {
        let (socket, _) = scheduler
            .socket_accept(&listener, &cancellation)
            .await
            .expect("accept connection");
        scheduler
            .socket_set_option(&socket, TcpNoDelay, true, &cancellation)
            .await
            .expect("TCP_NODELAY");
        let shared = Arc::clone(&scheduler);
        let task = match payload {
            Payload::Owned => scheduler.spawn(async move { echo(shared.as_ref(), socket).await }),
            Payload::Borrowed => {
                scheduler.spawn(async move { echo_poll(shared.as_ref(), socket).await })
            }
            Payload::Vectored => {
                scheduler.spawn(async move { echo_vectored(shared.as_ref(), socket).await })
            }
            Payload::OwnedVectored => {
                scheduler.spawn(async move { echo_owned_vectored(shared.as_ref(), socket).await })
            }
            Payload::Pooled => {
                scheduler.spawn(async move { echo_pooled(shared.as_ref(), socket).await })
            }
        };
        tasks.push(task.expect("spawn echo task"));
    }
    for task in tasks {
        task.await.expect("echo task failed");
    }
}

// What each connection's operations are given: `never`, or, selected by a
// `+plain` or `+watched` backend suffix, a child of one server-wide signal, as
// an HTTP server gives each connection, plain or watched.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cancel {
    Never,
    Plain,
    Watched,
}

static CANCEL: std::sync::OnceLock<Cancel> = std::sync::OnceLock::new();
static SERVER: std::sync::LazyLock<Cancellation> = std::sync::LazyLock::new(Cancellation::new);

fn connection_cancellation() -> Cancellation {
    match CANCEL.get().copied().unwrap_or(Cancel::Never) {
        Cancel::Never => Cancellation::never(),
        Cancel::Plain => SERVER.child(),
        Cancel::Watched => SERVER.child().watch(),
    }
}

// Split a backend's cancellation suffix from its name.
fn cancel(backend: &str) -> (&str, Cancel) {
    if let Some(backend) = backend.strip_suffix("+plain") {
        (backend, Cancel::Plain)
    } else if let Some(backend) = backend.strip_suffix("+watched") {
        (backend, Cancel::Watched)
    } else {
        (backend, Cancel::Never)
    }
}

// The payload calls selected by a scheduler backend's suffix, shared by the
// Tokio adapter, Native readiness and io_uring backends.
fn payload(suffix: &str) -> Option<Payload> {
    match suffix {
        "" => Some(Payload::Owned),
        "-poll" | "-monitor" => Some(Payload::Borrowed),
        "-vectored" => Some(Payload::Vectored),
        "-owned-vectored" => Some(Payload::OwnedVectored),
        "-pooled" => Some(Payload::Pooled),
        _ => None,
    }
}

pub(crate) fn run(backend: &str, workers: usize, connections: usize) -> Result<()> {
    let (backend, kind) = cancel(backend);
    let _ = CANCEL.set(kind);
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind echo listener");
    let selected = |prefix: &str| backend.strip_prefix(prefix).and_then(payload);
    match backend {
        "tokio" => {
            let runtime = crate::runtime(workers);
            ready(&listener);
            runtime.block_on(tokio_server(listener, connections));
        }
        _ if selected("tokio-adapter").is_some() => {
            let runtime = crate::runtime(workers);
            let scheduler = Arc::new(TokioScheduler::new(runtime.handle().clone()));
            ready(&listener);
            runtime.block_on(scheduler_server(
                Arc::clone(&scheduler),
                listener,
                connections,
                selected("tokio-adapter").expect("matched payload"),
            ));
            runtime.block_on(scheduler.shutdown());
        }
        _ if selected("native").is_some() => {
            use base_scheduler_native::{NativeOptions, NativeScheduler};
            let scheduler = Arc::new(
                NativeScheduler::with_options(NativeOptions {
                    worker_count: workers,
                    ..Default::default()
                })
                .expect("Native runtime setup"),
            );
            ready(&listener);
            scheduler.block_on(scheduler_server(
                Arc::clone(&scheduler),
                listener,
                connections,
                selected("native").expect("matched payload"),
            ));
            report_rescues(&scheduler);
            scheduler.block_on(scheduler.shutdown());
        }
        #[cfg(target_os = "linux")]
        _ if backend == "iouring-multishot" || selected("iouring").is_some() => {
            use base_scheduler_iouring::{IoUringOptions, IoUringSelector};
            use base_scheduler_native::{NativeExecutorOptions, NativeScheduler};
            let (selector, drivers) = IoUringSelector::with_workers(
                IoUringOptions {
                    request_count_limit: connections.saturating_mul(2).max(256),
                    ..Default::default()
                },
                workers,
            )
            .expect("io_uring setup");
            let scheduler = Arc::new(
                NativeScheduler::with_drivers(
                    selector,
                    drivers,
                    NativeExecutorOptions {
                        worker_count: workers,
                        ..Default::default()
                    },
                )
                .expect("Native runtime setup"),
            );
            ready(&listener);
            if backend == "iouring-multishot" {
                scheduler.block_on(multishot_server(
                    Arc::clone(&scheduler),
                    listener,
                    connections,
                ));
            } else {
                scheduler.block_on(scheduler_server(
                    Arc::clone(&scheduler),
                    listener,
                    connections,
                    selected("iouring").expect("matched payload"),
                ));
            }
            report_rescues(&scheduler);
            scheduler.block_on(scheduler.shutdown());
        }
        _ => return Err("unknown backend (io_uring backends require Linux)".into()),
    }
    Ok(())
}

#[cfg(test)]
mod tests;
