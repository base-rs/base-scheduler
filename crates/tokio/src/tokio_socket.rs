// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::Interest;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::{io, net::SocketAddr, sync::Arc};
use tokio::runtime::{Handle, Id};

#[cfg(unix)]
#[derive(Debug)]
pub(crate) struct RegisteredSocket {
    socket: Arc<socket2::Socket>,
    runtime: Handle,
    stream: bool,
    connected_stream: AtomicBool,
    read_waiting: AtomicBool,
    write_waiting: AtomicBool,
    registration: tokio::sync::OnceCell<tokio::io::unix::AsyncFd<Arc<socket2::Socket>>>,
    /// The fresh registration on which the write holding the polling waker waits while `registration` reports write closure that the socket no longer has; see `stale_write_closure`.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    rescue: Rescue,
}

/// One registration of a duplicate of the socket's descriptor, owned by whichever write holds the polling waker. Each swap hands over the box whole, so taking and returning it needs no lock.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[derive(Debug, Default)]
struct Rescue(std::sync::atomic::AtomicPtr<tokio::io::unix::AsyncFd<socket2::Socket>>);

#[cfg(any(target_os = "linux", target_os = "android"))]
impl Rescue {
    fn own(
        pointer: *mut tokio::io::unix::AsyncFd<socket2::Socket>,
    ) -> Option<Box<tokio::io::unix::AsyncFd<socket2::Socket>>> {
        // SAFETY: Every non-null pointer in the slot came from `Box::into_raw` in `put`, and each swap that returns it removes it from the slot, so it is owned once.
        (!pointer.is_null()).then(|| unsafe { Box::from_raw(pointer) })
    }

    fn take(&self) -> Option<Box<tokio::io::unix::AsyncFd<socket2::Socket>>> {
        Self::own(self.0.swap(std::ptr::null_mut(), Ordering::Acquire))
    }

    fn put(&self, registration: Box<tokio::io::unix::AsyncFd<socket2::Socket>>) {
        drop(Self::own(
            self.0.swap(Box::into_raw(registration), Ordering::AcqRel),
        ));
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
impl Drop for Rescue {
    fn drop(&mut self) {
        // Dropping the registration deregisters the duplicate before closing it, so no epoll entry outlives its descriptor.
        drop(self.take());
    }
}

/// With epoll (Linux, Android), mio reports a socket error that comes with writability, or alone, as write closure, and Tokio keeps write closure for good. The error itself is consumed by the next syscall, after which the socket can take writes again, so a write that would block while its registration reports write closure without writability would find that readiness at once at every retry. Such a write waits on a fresh registration of a duplicate of the descriptor, which starts from the socket's present state, and retries once it reports. This works around tokio-rs/tokio#5550, Tokio's readiness that an `EPOLLERR` sets and nothing clears, and can go once that is fixed. kqueue (macOS, FreeBSD) marks write closure only at `EV_EOF`, which a socket error doesn't bring, so its readiness needs no rescue.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn stale_write_closure(ready: tokio::io::Ready) -> bool {
    // `Ready::is_writable` also counts write closure, so test the writability bit itself.
    ready.is_write_closed() && (ready & tokio::io::Ready::WRITABLE).is_empty()
}

#[cfg(unix)]
impl RegisteredSocket {
    fn new(runtime: &Handle, socket: socket2::Socket) -> Self {
        let stream = socket
            .r#type()
            .is_ok_and(|kind| kind == socket2::Type::STREAM);
        Self {
            socket: Arc::new(socket),
            stream,
            connected_stream: AtomicBool::new(false),
            runtime: runtime.clone(),
            read_waiting: AtomicBool::new(false),
            write_waiting: AtomicBool::new(false),
            registration: tokio::sync::OnceCell::new(),
            #[cfg(any(target_os = "linux", target_os = "android"))]
            rescue: Rescue::default(),
        }
    }

    fn get_ref(&self) -> &socket2::Socket {
        &self.socket
    }

    /// Record a readiness-driven syscall's success. `try_io` already cleared readiness on `WouldBlock`.
    fn completed<Output>(
        &self,
        ready: &mut tokio::io::unix::AsyncFdReadyGuard<'_, Arc<socket2::Socket>>,
        result: &io::Result<Output>,
        mark_connected: bool,
        drained: &impl Fn(&Output) -> bool,
    ) {
        let Ok(output) = result else {
            return;
        };
        if mark_connected {
            self.connected_stream.store(true, Ordering::Relaxed);
        }
        // A short TCP receive empties the queue unless it stopped at an urgent mark. Linux reports urgent data as priority readiness, which this registration requests and never clears, so a socket that has received urgent data keeps draining through `WouldBlock`; priority interest also reports read closure, which likewise keeps readiness. Tokio's tick check ignores this clear if a newer event was recorded after `ready` was observed, and an edge for input arriving after the receive is still delivered, so no notification is lost; closed readiness survives the clear.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if drained(output)
            && ready
                .get_ref()
                .try_io(tokio::io::Interest::PRIORITY, |_| Ok(()))
                .is_err()
        {
            ready.clear_ready();
        }
        #[cfg(not(any(target_os = "linux", target_os = "android")))]
        let _ = (ready, output, drained);
    }

    fn into_inner(self) -> socket2::Socket {
        // The rescue's duplicate is closed here, before the socket is returned for closing, as it would be at the end of this function anyway; dropping it first states that order.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        drop(self.rescue);
        drop(self.registration);
        Arc::try_unwrap(self.socket).expect("socket registration releases its private socket owner")
    }

    async fn registration(&self) -> io::Result<&tokio::io::unix::AsyncFd<Arc<socket2::Socket>>> {
        self.registration
            .get_or_try_init(|| async {
                let _scope = self.runtime.enter();
                let interest = tokio::io::Interest::READABLE | tokio::io::Interest::WRITABLE;
                // Priority readiness reports TCP urgent data, which stops an ordinary receive short at its mark; OOB-disabled stream reads keep their readiness while it is reported, rather than treating that short count as drained.
                #[cfg(any(target_os = "linux", target_os = "android"))]
                let interest = interest | tokio::io::Interest::PRIORITY;
                // SAFETY: Both this wrapper and the registration own the same socket. No operation can close or replace its descriptor while registered, including if the wrapper or a pending future is forgotten.
                unsafe {
                    tokio::io::unix::AsyncFd::register_with_interest(
                        Arc::clone(&self.socket),
                        interest,
                    )
                }
                .map_err(io::Error::from)
            })
            .await
    }

    /// A registration, for writability only, of a duplicate of the descriptor.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cold]
    fn fresh_registration(&self) -> io::Result<tokio::io::unix::AsyncFd<socket2::Socket>> {
        let _scope = self.runtime.enter();
        let duplicate = self.socket.try_clone();
        // A per-thread, one-shot test shim makes a failed duplication deterministic.
        #[cfg(test)]
        let duplicate = tests::DUPLICATE_ERROR
            .with(|slot| slot.take())
            .map_or(duplicate, |error| Err(error.into()));
        let duplicate = duplicate?;
        // SAFETY: The registration owns its duplicate alone and closes it only when dropped, after deregistering it.
        unsafe {
            tokio::io::unix::AsyncFd::register_with_interest(
                duplicate,
                tokio::io::Interest::WRITABLE,
            )
        }
        .map_err(io::Error::from)
    }

    /// Wait on a fresh registration until the socket can take writes or reports an error; see `stale_write_closure`. The registration is dropped as it reports, so each wait starts again from the socket's state.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    async fn rescue(&self) -> io::Result<()> {
        let registration = self.fresh_registration()?;
        // The registration is this wait's alone, so its polling waker is too. Polling it, rather than awaiting `writable`, keeps the list wait the only caller of Tokio's readiness future, which it then inlines.
        std::future::poll_fn(|context| registration.poll_write_ready(context).map_ok(drop)).await
    }

    /// `rescue` for the write holding the polling waker, whose registration waits in `self.rescue` between polls.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[cold]
    #[inline(never)]
    fn poll_rescue(&self, context: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
        let registration = match self.rescue.take() {
            Some(registration) => registration,
            None => Box::new(self.fresh_registration()?),
        };
        let polled = registration.poll_write_ready(context).map_ok(drop);
        if polled.is_pending() {
            self.rescue.put(registration);
        }
        polled
    }
}

#[cfg(unix)]
struct PollWaiter<'a>(&'a AtomicBool);

#[cfg(unix)]
impl Drop for PollWaiter<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// A held lightweight read reservation on an established stream; see `TokioSocket::established_read`.
#[cfg(unix)]
pub(crate) struct EstablishedRead<'a> {
    inner: &'a RegisteredSocket,
    registration: &'a tokio::io::unix::AsyncFd<Arc<socket2::Socket>>,
    waiter: PollWaiter<'a>,
}

#[cfg(unix)]
impl<'a> EstablishedRead<'a> {
    /// Attempt `operation` on cached readiness first, retrying it after each wake. `drained` is as for `TokioSocket::io_with`.
    pub(crate) fn read<Output, Operation, Drained>(
        self,
        operation: Operation,
        drained: Drained,
    ) -> ReadyIo<'a, Operation, Drained>
    where
        Operation: FnMut(&socket2::Socket) -> io::Result<Output>,
        Drained: Fn(&Output) -> bool,
    {
        let EstablishedRead {
            inner,
            registration,
            waiter,
        } = self;
        // The read keeps the reservation; its drop releases it.
        std::mem::forget(waiter);
        ReadyIo {
            inner,
            registration,
            readable: true,
            operation,
            mark_connected: false,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            rescuing: false,
            drained,
        }
    }
}

/// The reserved-waiter readiness loop: one compact future, so a pending operation retains only borrows and its closure. It holds the reservation of its direction's polling waker, which its drop releases.
#[cfg(unix)]
pub(crate) struct ReadyIo<'a, Operation, Drained> {
    inner: &'a RegisteredSocket,
    registration: &'a tokio::io::unix::AsyncFd<Arc<socket2::Socket>>,
    readable: bool,
    operation: Operation,
    mark_connected: bool,
    /// Whether this write's wait is in `RegisteredSocket::rescue`.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    rescuing: bool,
    drained: Drained,
}

#[cfg(unix)]
impl<Operation, Drained> Drop for ReadyIo<'_, Operation, Drained> {
    fn drop(&mut self) {
        if self.readable {
            self.inner.read_waiting.store(false, Ordering::Release);
        } else {
            // A write dropped while it waits on the rescue drops that registration too, before another write can take the waker.
            #[cfg(any(target_os = "linux", target_os = "android"))]
            if self.rescuing {
                drop(self.inner.rescue.take());
            }
            self.inner.write_waiting.store(false, Ordering::Release);
        }
    }
}

// No field is structurally pinned: the closure is only called through `&mut`.
#[cfg(unix)]
impl<Operation, Drained> Unpin for ReadyIo<'_, Operation, Drained> {}

#[cfg(unix)]
impl<Output, Operation, Drained> std::future::Future for ReadyIo<'_, Operation, Drained>
where
    Operation: FnMut(&socket2::Socket) -> io::Result<Output>,
    Drained: Fn(&Output) -> bool,
{
    type Output = io::Result<Output>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            let mut ready = if this.readable {
                std::task::ready!(this.registration.poll_read_ready(context))?
            } else {
                let ready = std::task::ready!(this.registration.poll_write_ready(context))?;
                #[cfg(any(target_os = "linux", target_os = "android"))]
                if stale_write_closure(ready.ready()) {
                    this.rescuing = true;
                    std::task::ready!(this.inner.poll_rescue(context))?;
                    this.rescuing = false;
                }
                ready
            };
            // `try_io`, written out so that its inlining here doesn't depend on this function's size.
            match (this.operation)(this.inner.get_ref()) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => ready.clear_ready(),
                result => {
                    this.inner
                        .completed(&mut ready, &result, this.mark_connected, &this.drained);
                    return std::task::Poll::Ready(result);
                }
            }
        }
    }
}

#[cfg(unix)]
fn tokio_interest(interest: Interest) -> tokio::io::Interest {
    match interest {
        Interest::Readable => tokio::io::Interest::READABLE,
        Interest::Writable => tokio::io::Interest::WRITABLE,
    }
}

/// The socket's portable reactor registration, and the state with which the scheduler's own read shutdown wakes the reads waiting on it.
#[cfg(windows)]
#[derive(Debug)]
pub(crate) struct RegisteredSocket {
    registration: async_io::Async<socket2::Socket>,
    read_shutdown: crate::read_shutdown::ReadShutdown,
}

#[cfg(windows)]
impl RegisteredSocket {
    fn new_nonblocking(socket: socket2::Socket) -> io::Result<Self> {
        async_io::Async::new_nonblocking(socket).map(|registration| Self {
            registration,
            read_shutdown: Default::default(),
        })
    }

    fn get_ref(&self) -> &socket2::Socket {
        self.registration.get_ref()
    }

    fn into_inner(self) -> io::Result<socket2::Socket> {
        self.registration.into_inner()
    }
}

// Bounds a readiness wait whose wakeup was still lost; the timer's insertion, not its expiry, normally rescues the wait. Idle waits retry their syscall once per bound.
#[cfg(windows)]
const WINDOWS_READY_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

/// Wait for readiness after a `WouldBlock` syscall; like `Async::read_with`, the caller optimistically retries the syscall after any wake.
///
/// polling's IOCP backend can leave interest registered from a non-reactor thread queued while the reactor thread blocks without a timeout (smol-rs/polling#271), so a ready socket is never reported. Inserting a timer after registering interest notifies the reactor, which then submits the queued poll before waiting again. The selector's `NativeSocket` works around the same race; remove both once a polling release includes the fix (smol-rs/polling#272).
#[cfg(windows)]
async fn windows_ready(ready: impl std::future::Future<Output = io::Result<()>>) -> io::Result<()> {
    use std::{
        future::Future,
        pin::{Pin, pin},
        task::Poll,
    };
    let mut ready = pin!(ready);
    let mut rescue = None;
    std::future::poll_fn(|context| {
        if rescue.is_some() {
            return Poll::Ready(Ok(()));
        }
        // Register interest first, so the timer's reactor notification follows any queued registration.
        let registered = ready.as_mut().poll(context);
        let timer = rescue.insert(async_io::Timer::after(WINDOWS_READY_BOUND));
        let _ = Pin::new(timer).poll(context);
        registered
    })
    .await
}

/// A nonblocking socket associated with the adapter's Tokio runtime.
///
/// A descriptor can represent an unconnected, bound, listening, connected, or datagram socket. Unix readiness registration is deferred until an operation needs to wait, so an unconnected socket cannot retain stale closed readiness after connecting or listening. It is deliberately not `Clone`; operation futures borrow it, and accepted shutdown jobs privately retain its registration until completion. Explicit close consumes exclusive ownership. Borrow its native descriptor through `AsFd` and `AsRawFd`, or `AsSocket` and `AsRawSocket` on Windows, for options the interface does not provide; it must stay open and nonblocking.
pub struct TokioSocket {
    pub(crate) inner: Arc<RegisteredSocket>,
    runtime: Id,
}

// Borrowing the descriptor cannot close it or outlive this owner. The backend relies on the socket staying open and nonblocking, which external aliases must preserve.
#[cfg(unix)]
impl std::os::fd::AsFd for TokioSocket {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        std::os::fd::AsFd::as_fd(self.get_ref())
    }
}
#[cfg(unix)]
impl std::os::fd::AsRawFd for TokioSocket {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        std::os::fd::AsRawFd::as_raw_fd(self.get_ref())
    }
}
#[cfg(windows)]
impl std::os::windows::io::AsSocket for TokioSocket {
    fn as_socket(&self) -> std::os::windows::io::BorrowedSocket<'_> {
        std::os::windows::io::AsSocket::as_socket(self.get_ref())
    }
}
#[cfg(windows)]
impl std::os::windows::io::AsRawSocket for TokioSocket {
    fn as_raw_socket(&self) -> std::os::windows::io::RawSocket {
        std::os::windows::io::AsRawSocket::as_raw_socket(self.get_ref())
    }
}

impl TokioSocket {
    pub(super) fn new(runtime: &Handle, socket: socket2::Socket) -> io::Result<Self> {
        Self::new_with(
            runtime,
            socket,
            |socket| socket.set_nonblocking(true),
            |runtime, socket| {
                #[cfg(unix)]
                {
                    Ok(RegisteredSocket::new(runtime, socket))
                }

                #[cfg(windows)]
                {
                    let _ = runtime;
                    RegisteredSocket::new_nonblocking(socket)
                }
            },
        )
    }

    fn new_with(
        runtime: &Handle,
        socket: socket2::Socket,
        set_nonblocking: impl FnOnce(&socket2::Socket) -> io::Result<()>,
        register: impl FnOnce(&Handle, socket2::Socket) -> io::Result<RegisteredSocket>,
    ) -> io::Result<Self> {
        set_nonblocking(&socket)?;
        let inner = register(runtime, socket)?;

        Ok(Self {
            inner: Arc::new(inner),
            runtime: runtime.id(),
        })
    }

    pub(super) fn retain(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            runtime: self.runtime,
        }
    }

    pub(super) fn into_close(self) -> impl FnOnce() -> io::Result<()> + Send + 'static {
        let inner = Arc::try_unwrap(self.inner)
            .expect("cannot close a socket with outstanding operations; await them first");
        move || {
            #[cfg(unix)]
            {
                crate::socket_io::close(inner.into_inner())
            }
            #[cfg(windows)]
            {
                inner.into_inner().and_then(crate::socket_io::close)
            }
        }
    }

    pub(super) fn runtime(&self) -> Id {
        self.runtime
    }

    pub(super) fn get_ref(&self) -> &socket2::Socket {
        self.inner.get_ref()
    }

    /// Shut down reads, writes, or both. On Windows a read shutdown also wakes the reads waiting on this socket, which Windows itself does not.
    pub(super) fn shutdown(&self, how: std::net::Shutdown) -> io::Result<()> {
        let result = self.get_ref().shutdown(how);
        #[cfg(windows)]
        if result.is_ok() && how != std::net::Shutdown::Write {
            self.inner.read_shutdown.shut();
        }
        result
    }

    /// Test once, without waiting, whether the socket is ready for `interest`. After the scheduler has shut the socket's reads down, a test for readability succeeds, as `poll` reports on Unix, where `WSAPoll` reports nothing, so a wait for readability then completes and the receive that follows fails or ends the stream, rather than the wait parking again.
    #[cfg(windows)]
    pub(super) fn wait_attempt(&self, interest: Interest) -> io::Result<()> {
        let result = crate::socket_io::wait(self.get_ref(), interest);
        if interest == Interest::Readable
            && matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock)
            && self.inner.read_shutdown.is_shut()
        {
            return Ok(());
        }
        result
    }

    #[cfg(test)]
    pub(super) async fn io<Output, Operation>(
        &self,
        interest: Interest,
        operation: Operation,
    ) -> io::Result<Output>
    where
        Operation: FnMut(&socket2::Socket) -> io::Result<Output> + Send,
    {
        self.io_with(interest, operation, false, |_| false).await
    }

    /// `drained` reports whether a successful result proves the receive queue was empty when the syscall returned, so readiness observed before a readiness-first attempt can be cleared without a further syscall returning `WouldBlock`. Only OOB-disabled consuming stream receives pass a predicate other than `|_| false`; Linux and Android honour it unless urgent data or closure has been reported.
    pub(super) async fn io_with<Output, Operation>(
        &self,
        interest: Interest,
        operation: Operation,
        read_nonempty: bool,
        drained: impl Fn(&Output) -> bool + Send,
    ) -> io::Result<Output>
    where
        Operation: FnMut(&socket2::Socket) -> io::Result<Output> + Send,
    {
        // Unix attempts here before handing the operation on; Windows only hands it on.
        #[cfg(unix)]
        let mut operation = operation;
        #[cfg(unix)]
        let known_connected = read_nonempty && self.inner.connected_stream.load(Ordering::Relaxed);
        #[cfg(unix)]
        let mark_connected = read_nonempty && self.inner.stream && !known_connected;
        #[cfg(unix)]
        let ready_first =
            read_nonempty && known_connected && self.inner.registration.get().is_some();
        // Only nonempty reads on a stream that already completed a read may skip the speculative syscall. Lifecycle operations, unknown socket states, and empty reads retain immediate OS results.
        #[cfg(unix)]
        if !ready_first {
            // An attempt that can complete at once spends tokio's budget, as its readiness waits do, and gives it back
            // if it would block.
            let progress = std::future::poll_fn(tokio::task::coop::poll_proceed).await;
            let result = operation(self.get_ref());
            if mark_connected && result.is_ok() {
                self.inner.connected_stream.store(true, Ordering::Relaxed);
            }
            if !matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
                progress.made_progress();
                return result;
            }
        }
        #[cfg(unix)]
        {
            self.ready_io(interest, operation, mark_connected, drained)
                .await
        }

        #[cfg(windows)]
        {
            let _ = (read_nonempty, drained);
            self.windows_io(interest, operation, true).await
        }
    }

    /// A batch handle's first attempt, made before building any future. On Unix, once the socket is registered and Tokio has cached readiness in this direction, the attempt goes through `AsyncFd::try_io`, which on `WouldBlock` clears that readiness as observed before the attempt, so the wait in `io_blocked` parks instead of retrying the syscall, while readiness that arrives after the observation survives. Otherwise the operation runs directly.
    pub(super) fn attempt<Output>(
        &self,
        interest: Interest,
        operation: &mut impl FnMut(&socket2::Socket) -> io::Result<Output>,
    ) -> io::Result<Output> {
        #[cfg(unix)]
        if let Some(registration) = self.inner.registration.get() {
            let mut attempted = false;
            let result = registration.try_io(tokio_interest(interest), |socket| {
                attempted = true;
                operation(socket)
            });
            // Without cached readiness `try_io` does not call the operation; the attempt then runs directly, since data can be queued before Tokio's driver has reported it.
            if attempted {
                return result;
            }
        }
        #[cfg(windows)]
        let _ = interest;
        operation(self.get_ref())
    }

    /// Continue an operation whose first attempt, made by `attempt`, returned `WouldBlock`: wait for readiness, then retry until the operation no longer would block. On Unix a readiness that Tokio still reports, having arrived after that attempt's observation, is retried once before parking.
    pub(super) async fn io_blocked<Output, Operation>(
        &self,
        interest: Interest,
        operation: Operation,
    ) -> io::Result<Output>
    where
        Operation: FnMut(&socket2::Socket) -> io::Result<Output> + Send,
    {
        #[cfg(unix)]
        {
            self.ready_io(interest, operation, false, |_| false).await
        }
        #[cfg(windows)]
        {
            self.windows_io(interest, operation, false).await
        }
    }

    /// Attempt, at once if `attempt` is set and otherwise after a wait, waiting for readiness after each `WouldBlock`. A readiness registration error ends the operation in place of the next syscall.
    #[cfg(windows)]
    async fn windows_io<Output, Operation>(
        &self,
        interest: Interest,
        mut operation: Operation,
        attempt: bool,
    ) -> io::Result<Output>
    where
        Operation: FnMut(&socket2::Socket) -> io::Result<Output> + Send,
    {
        let mut shutdown_seen = false;
        let ready = if attempt {
            Ok(())
        } else {
            self.windows_wait(interest, &mut shutdown_seen).await
        };
        // The first attempt can complete at once: charged before it, and given back if it would block; each wait spends
        // tokio's budget itself.
        let progress = std::future::poll_fn(tokio::task::coop::poll_proceed).await;
        let result = ready.and_then(|()| operation(self.get_ref()));
        if !matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
            progress.made_progress();
            return result;
        }
        drop(progress);
        loop {
            let ready = self.windows_wait(interest, &mut shutdown_seen).await;
            let result = ready.and_then(|()| operation(self.get_ref()));
            if !matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
                return result;
            }
        }
    }

    /// Wait for readiness, or for a read, until the scheduler shuts the socket's reads down, unless this operation has `seen` that already; see `ReadShutdown::or_ready`. Windows reports a read shutdown to no read already waiting.
    #[cfg(windows)]
    async fn windows_wait(&self, interest: Interest, seen: &mut bool) -> io::Result<()> {
        let registration = &self.inner.registration;
        match interest {
            Interest::Readable => {
                let ready = std::pin::pin!(windows_ready(registration.readable()));
                self.inner.read_shutdown.or_ready(ready, seen).await
            }
            Interest::Writable => windows_ready(registration.writable()).await,
        }
    }

    pub(super) async fn wait(&self, interest: Interest) -> io::Result<()> {
        #[cfg(unix)]
        if self.inner.registration.get().is_some() {
            // A registered socket already has advisory readiness state. Waiting on it needs no extra poll(2) probe before or after Tokio wakes us.
            return self.ready_io(interest, |_| Ok(()), false, |_| false).await;
        }
        // Preserve syscall-first handling of unregistered sockets, including unconnected streams whose hangup must not become permanently cached readiness.
        #[cfg(unix)]
        let attempt = |socket: &socket2::Socket| crate::socket_io::wait(socket, interest);
        #[cfg(windows)]
        let attempt = |_: &socket2::Socket| self.wait_attempt(interest);
        self.io_with(interest, attempt, false, |_| false).await
    }

    #[cfg(unix)]
    async fn ready_io<Output, Operation>(
        &self,
        interest: Interest,
        mut operation: Operation,
        mark_connected: bool,
        drained: impl Fn(&Output) -> bool + Send,
    ) -> io::Result<Output>
    where
        Operation: FnMut(&socket2::Socket) -> io::Result<Output> + Send,
    {
        // Linux can report EPOLLHUP for an unconnected TCP socket; Tokio retains closed readiness permanently, which would spin after the socket later connects and a syscall returns WouldBlock. Register only after a syscall needs to wait, then reuse the registration on subsequent waits.
        let registration = match self.inner.registration.get() {
            Some(registration) => registration,
            None => self.inner.registration().await?,
        };
        let mut interest = tokio_interest(interest);
        // Tokio's poll methods keep one waker per direction. Reserve that slot for one operation until completion or drop; concurrent operations use Tokio's independent multi-waiter list. Forgetting a reservation only leaves later operations on the multi-waiter path.
        let waiting = if interest == tokio::io::Interest::READABLE {
            &self.inner.read_waiting
        } else {
            &self.inner.write_waiting
        };
        // With epoll, a socket error that comes without a hangup, such as the refusal a connected datagram socket receives by ICMP, is reported as error, writable and write-closed readiness, which wakes Tokio's waiter list but not its read slot; reads on sockets other than streams therefore wait on the list, with error interest. A stream's errors ordinarily come with the hangup that wakes its read slot.
        let datagram_read = interest == tokio::io::Interest::READABLE && !self.inner.stream;
        if datagram_read
            || waiting
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_err()
        {
            if datagram_read {
                interest |= tokio::io::Interest::ERROR;
            }
            loop {
                // The waiter list does not spend tokio's budget; spend it here only when readiness is found, as the
                // slot's `poll_ready` does, so that waits which find it cached still give way.
                let mut readiness = std::pin::pin!(registration.ready(interest));
                let mut ready = std::future::poll_fn(|context| {
                    let progress = std::task::ready!(tokio::task::coop::poll_proceed(context));
                    let ready = std::task::ready!(readiness.as_mut().poll(context));
                    progress.made_progress();
                    std::task::Poll::Ready(ready)
                })
                .await?;
                #[cfg(any(target_os = "linux", target_os = "android"))]
                if interest == tokio::io::Interest::WRITABLE && stale_write_closure(ready.ready()) {
                    // Boxed, so this cold wait adds nothing to the operation's future. Its report, writability or an error, is followed by an attempt, as in `ReadyIo`, so that an error arriving while the socket can't take writes is reported rather than waited on again.
                    Box::pin(self.inner.rescue()).await?;
                }
                if let Ok(result) = ready.try_io(|_| operation(self.inner.get_ref())) {
                    self.inner
                        .completed(&mut ready, &result, mark_connected, &drained);
                    return result;
                }
            }
        }
        ReadyIo {
            inner: &self.inner,
            registration,
            readable: interest == tokio::io::Interest::READABLE,
            operation,
            mark_connected,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            rescuing: false,
            drained,
        }
        .await
    }

    /// Whether nonempty stream reads wait on cached readiness first: the stream has completed a read and has a registration. A pooled read then waits before taking a slot.
    #[cfg(unix)]
    pub(super) fn read_established(&self) -> bool {
        self.inner.connected_stream.load(Ordering::Relaxed)
            && self.inner.registration.get().is_some()
    }
    /// Windows readiness has no cached state to wait on first.
    #[cfg(windows)]
    pub(super) fn read_established(&self) -> bool {
        false
    }

    /// Reserve the lightweight read waiter for a nonempty read on a known-connected stream with an existing registration, the state in which `io_with` waits on cached readiness first. Returns `None` when the generic path must decide, including while another operation holds the reservation.
    #[cfg(unix)]
    pub(super) fn established_read(&self) -> Option<EstablishedRead<'_>> {
        if !self.inner.connected_stream.load(Ordering::Relaxed) {
            return None;
        }
        let registration = self.inner.registration.get()?;
        self.inner
            .read_waiting
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()?;
        Some(EstablishedRead {
            inner: &self.inner,
            registration,
            waiter: PollWaiter(&self.inner.read_waiting),
        })
    }

    /// Wait for writability after a direct syscall returned `WouldBlock`, as `io_with` does after its own first attempt.
    #[cfg(unix)]
    pub(super) async fn write_after_would_block<Output>(
        &self,
        operation: impl FnMut(&socket2::Socket) -> io::Result<Output> + Send,
    ) -> io::Result<Output> {
        self.ready_io(Interest::Writable, operation, false, |_| false)
            .await
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.get_ref().local_addr().map(crate::socket_io::address)
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.get_ref().peer_addr().map(crate::socket_io::address)
    }
}

#[cfg(test)]
mod tests;
