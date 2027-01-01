// Released under the MIT License.
// Copyright, 2026-2027, by Samuel Williams.

use super::ring_binding::RingBinding;
use super::*;
use crate::Interest;
use std::sync::{Mutex, atomic::AtomicU8};
use std::task::Waker;

pub(super) const MONITOR_TAG: u64 = 1;

// The `user_data` of a monitor's polls: its state's address, whose alignment
// leaves the lowest bit for `MONITOR_TAG`.
#[inline(always)]
pub(super) fn token_of(state: *const State) -> u64 {
    state as u64 | MONITOR_TAG
}

// The state whose polls carry `token`.
#[inline(always)]
pub(super) fn state_of(token: u64) -> *const State {
    (token & !MONITOR_TAG) as *const State
}
const NO_SLOT: usize = usize::MAX;
// Low bits retain conditions that make a short stream read unsafe to treat as
// drained. The upper bits identify a notification, including across wraparound.
const READ_CLOSED: u64 = 1;
const URGENT: u64 = 2;
const NEXT_GENERATION: u64 = 4;
pub(crate) type State = SocketMonitor;
pub(crate) type Storage = MonitorStorage;

/// One-shot polls serve the owned operations of a monitor's handle.
const CLEAR: u8 = 0;
/// The last one-shot poll of an owned operation on the handle reported none of the events it waited for.
const SUSPECT: u8 = 1;
/// An attempt after such a poll still would block: the handle's owned operations wait on its monitor.
const PERSISTS: u8 = 2;

/// Persistent directional readiness registration. The ring retains its storage through the final original and cancellation completions; the bound resource controls when the registration closes.
pub(crate) struct IoUringMonitorRegistration {
    group: Arc<DriverGroup>,
    slot: AtomicUsize,
    closed: AtomicBool,
    readiness: AtomicU64,
    cleared: AtomicU64,
    multishot: AtomicBool,
    /// Whether one-shot polls would keep reporting readiness to the owned operations of the monitor's handle: one of `CLEAR`, `SUSPECT` and `PERSISTS`; see `readiness::persists`.
    persistence: AtomicU8,
    status: Arc<Mutex<Status>>,
}
#[derive(Default)]
struct Status {
    pending: bool,
    binding: Option<RingBinding<PollRegistration>>,
    retiring: bool,
    error: Option<io::Error>,
    waker: Option<Waker>,
    retirement_waker: Option<Waker>,
}

struct PollRegistration {
    generation: u64,
    token: u64,
}

fn wake(waker: Option<Waker>) {
    if let Some(waker) = waker {
        discard(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || waker.wake(),
        )));
    }
}

impl IoUringMonitorRegistration {
    fn is_ready(&self) -> bool {
        self.readiness.load(Ordering::Acquire) != self.cleared.load(Ordering::Acquire)
    }

    fn clear_readiness(&self, observed: u64) {
        // A drained read consumes only the notification observed before its syscall. A later notification remains ready without a read-modify-write on either side.
        self.cleared.store(observed, Ordering::Release);
    }

    fn notify(&self, events: i32) {
        let waker = {
            let mut status = self.status.lock().unwrap();
            // The status lock serializes publishers. Sticky closure and urgent
            // flags survive both subsequent notifications and readiness clears.
            let closed = events & (libc::POLLRDHUP | libc::POLLHUP | libc::POLLERR) as i32 != 0;
            // TCP's ordinary wake key includes POLLPRI too; ring poll
            // completions can forward that hint without vfs_poll. Only an
            // isolated priority notification is unambiguous here. Disabled OOB
            // support does not guarantee detection; enabled reads probe until
            // WouldBlock regardless of these hints.
            let urgent = events & (libc::POLLPRI | libc::POLLIN) as i32 == libc::POLLPRI as i32;
            let flags = (u64::from(closed) * READ_CLOSED) | (u64::from(urgent) * URGENT);
            let next = self
                .readiness
                .load(Ordering::Relaxed)
                .wrapping_add(NEXT_GENERATION)
                | flags;
            self.readiness.store(next, Ordering::Release);
            status.waker.take()
        };
        wake(waker);
    }

    pub(crate) fn retire(&self, close: bool) {
        if close {
            self.closed.store(true, Ordering::Release);
        }
        let command = {
            let mut status = self.status.lock().unwrap();
            if status.retiring || !status.pending {
                return;
            }
            status.retiring = true;
            let binding = status.binding.as_ref().unwrap();
            (
                Arc::clone(&binding.controller),
                binding.state.token,
                binding.state.generation,
            )
        };
        discard(command.0.send(Command::MonitorCancel(command.1, command.2)));
    }
}

// A notification consumes the cached waker and advances its generation. Only abandonment or completion without a notification needs synchronized cleanup.
struct Wait<'a> {
    registration: &'a IoUringMonitorRegistration,
    generation: Option<u64>,
}
impl<'a> Wait<'a> {
    fn new(registration: &'a IoUringMonitorRegistration) -> Self {
        Self {
            registration,
            generation: None,
        }
    }
}
impl Drop for Wait<'_> {
    fn drop(&mut self) {
        if let Some(generation) = self.generation
            && self.registration.readiness.load(Ordering::Acquire) == generation
        {
            let previous = self.registration.status.lock().unwrap().waker.take();
            discard(previous);
        }
    }
}

impl IoUringSelector {
    fn check_monitor(&self, monitor: &State) -> io::Result<()> {
        self.check_open()?;
        if !Arc::ptr_eq(&self.group, &monitor.registration().group) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "socket monitor belongs to another selector",
            ));
        }
        if monitor.registration().closed.load(Ordering::Acquire) {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        Ok(())
    }

    async fn monitor_wait(
        &self,
        monitor: &Storage,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        let state = monitor.as_ref();
        cancellation.check()?;
        self.check_monitor(state)?;
        let mut wait = Wait::new(state.registration());
        // Choose a route once for this wait. It is used only if the monitor has no active poll; an active poll stays on its ring, even after the task moves.
        let controller = self.route_ref();
        let mut cancelled = pin!(cancellation.cancelled());
        poll_fn(|context| {
            if cancelled.as_mut().poll(context).is_ready() {
                return Poll::Ready(Err(base_scheduler::Cancelled.into()));
            }
            self.check_monitor(state)?;
            self.poll_monitor_wait(monitor, controller, &mut wait, context)
        })
        .await
    }

    // The exclusive resource borrow serializes waits. Record the generation under the publication lock so abandonment can release its cached waker without penalizing normal notification-driven completion.
    //
    // A pending persistent poll stays on the ring that issued it, even when this wait runs on another worker. Its notification may wake the waker from any thread, and the driver-local wake rule then returns the task to that ring's worker. Rebinding instead cost a remote cancellation, an eventfd write, a cross-worker wake from the old ring and a new poll on each migration: with two or more workers, HTTP connections stolen between workers rebound on 30-49% of requests. `controller` is used only when no poll is active, that is, for the first wait or after a poll has retired.
    fn poll_monitor_wait(
        &self,
        monitor: &Storage,
        controller: &Arc<Controller>,
        wait: &mut Wait<'_>,
        context: &mut std::task::Context<'_>,
    ) -> Poll<OperationResult<()>> {
        let state = monitor.as_ref();
        let registration = state.registration();
        let replacement = context.waker().clone();
        let (previous, submission) = {
            let mut status = registration.status.lock().unwrap();
            // Only closure and dropping the storage retire a poll, and a wait holds the storage exclusively after checking closure, so it never observes a retiring poll.
            if let Some(error) = status.error.take() {
                return Poll::Ready(Err(error.into()));
            }
            if registration.is_ready() {
                return Poll::Ready(Ok(()));
            }
            let mut submission = None;
            if !status.pending {
                let generation = controller.next_identifier()?;
                status.binding = Some(RingBinding::new(
                    controller,
                    PollRegistration {
                        generation,
                        token: token_of(state),
                    },
                ));
                status.retiring = false;
                status.pending = true;
                submission = Some(Submission::new(
                    monitor.retained(),
                    Arc::clone(&registration.status),
                    generation,
                ));
            }
            wait.generation = Some(registration.readiness.load(Ordering::Acquire));
            (status.waker.replace(replacement), submission)
        };
        discard(previous);
        // Rejection drops the submission, publishes BrokenPipe and releases backend retention.
        if let Some(submission) = submission {
            discard(controller.send(Command::MonitorSubmit(submission)));
        }
        Poll::Pending
    }

    async fn monitor_close(&self, monitor: &Storage) -> io::Result<()> {
        let state = monitor.as_ref();
        let registration = state.registration();
        if !Arc::ptr_eq(&self.group, &registration.group) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "socket monitor belongs to another selector",
            ));
        }
        registration.retire(true);
        poll_fn(|context| {
            let replacement = context.waker().clone();
            let previous = {
                let mut status = registration.status.lock().unwrap();
                if !status.pending {
                    return Poll::Ready(Ok(()));
                }
                status.retirement_waker.replace(replacement)
            };
            discard(previous);
            Poll::Pending
        })
        .await
    }

    async fn monitor_io<T>(
        &self,
        monitor: &mut Storage,
        interest: Interest,
        cancellation: &Cancellation,
        mut operation: impl FnMut(&RegisteredSocket) -> io::Result<T> + Send,
    ) -> OperationResult<T> {
        // Its first attempt is a syscall that can complete at once: charged before it, and given back if it waits.
        let state = monitor.as_ref();
        let registration = state.registration();
        let mut route = None;
        let mut wait = Wait::new(registration);
        let mut cancelled = pin!(cancellation.cancelled());
        let mut retries = 0;
        base_scheduler::budget::charge(poll_fn(|context| {
            loop {
                cancellation.check()?;
                self.check_monitor(state)?;
                state.check_interest(interest)?;
                let readiness = registration.readiness.load(Ordering::Acquire);
                match operation(state.socket()) {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        registration.clear_readiness(readiness);
                        // Read closure is reported once and stays set. A packet receive whose reads are shut down returns `WouldBlock`, and would then park for good, so it is retried twice before its first wait and once after each wait: its `ShutdownProbe` finds the shutdown at one `WouldBlock` and reports it closed at the next. Retries spent before the shutdown, on closure set earlier, such as by a `POLLERR`, must not leave the wake that the shutdown brings without one. Any other operation parks after those retries.
                        if interest == Interest::Readable
                            && readiness & READ_CLOSED != 0
                            && retries < 2
                        {
                            retries += 1;
                            continue;
                        }
                        // Retain the original route until this operation completes. A wake retries the syscall before touching readiness bookkeeping.
                        let controller = route.get_or_insert_with(|| self.route_ref());
                        if cancelled.as_mut().poll(context).is_ready() {
                            return Poll::Ready(Err(base_scheduler::Cancelled.into()));
                        }
                        // Set before the wait, since a wake polls again from the top of the loop.
                        retries = 1;
                        std::task::ready!(
                            self.poll_monitor_wait(monitor, controller, &mut wait, context)
                        )?;
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    result => return Poll::Ready(result.map_err(Into::into)),
                }
            }
        }))
        .await
    }
}

impl IoUringSelector {
    pub(crate) fn socket_type(&self, socket: &impl SocketSource) -> io::Result<SocketType> {
        self.check_open()?;
        socket::retain_socket(socket)
            .get_ref()
            .r#type()
            .map(|kind| {
                if kind == socket2::Type::STREAM {
                    SocketType::Stream
                } else {
                    SocketType::Other(kind.into())
                }
            })
    }
    // Factories validate admission and socket kind before creating this inert record. Registration starts only when an operation needs readiness.
    pub(crate) fn socket_monitor(&self, socket: &impl SocketSource, interest: Interest) -> Storage {
        MonitorStorage::new(SocketMonitor::new(
            socket::retain_socket(socket),
            interest,
            IoUringMonitorRegistration {
                group: Arc::clone(&self.group),
                slot: AtomicUsize::new(NO_SLOT),
                closed: AtomicBool::new(false),
                readiness: AtomicU64::new(0),
                cleared: AtomicU64::new(0),
                multishot: AtomicBool::new(true),
                persistence: AtomicU8::new(CLEAR),
                status: Arc::new(Mutex::new(Status::default())),
            },
        ))
    }
    /// Whether an owned operation on this monitor's handle found readiness that one-shot polls would keep reporting, so that its handle's owned waits use this monitor.
    #[inline]
    pub(crate) fn socket_monitor_persists(&self, monitor: &Storage) -> bool {
        monitor.registration().persistence.load(Ordering::Relaxed) == PERSISTS
    }
    /// Record whether the last one-shot poll of an owned operation on this monitor's handle reported none of the events it waited for. The handle's operations are serialized by its exclusive borrow, so the operation's next attempt reads what its own poll left.
    pub(crate) fn socket_monitor_suspect(&self, monitor: &Storage, suspect: bool) {
        monitor
            .registration()
            .persistence
            .store(if suspect { SUSPECT } else { CLEAR }, Ordering::Relaxed);
    }
    /// The attempt after a one-shot poll that reported none of the events it waited for still would block, so the handle's owned waits use this monitor from then on.
    pub(crate) fn socket_monitor_confirm(&self, monitor: &Storage) {
        let persistence = &monitor.registration().persistence;
        if persistence.load(Ordering::Relaxed) == SUSPECT {
            persistence.store(PERSISTS, Ordering::Relaxed);
        }
    }
    #[cfg(test)]
    pub(crate) fn socket_monitor_mark_persists(&self, monitor: &Storage) {
        monitor
            .registration()
            .persistence
            .store(PERSISTS, Ordering::Relaxed);
    }
    /// Whether this monitor's persistent poll is armed, which only a wait on it does.
    #[cfg(test)]
    pub(crate) fn socket_monitor_armed(&self, monitor: &Storage) -> bool {
        monitor.registration().status.lock().unwrap().pending
    }
    /// Whether this monitor's persistent poll is armed, asked later, while an operation borrows the handle that holds it.
    #[cfg(test)]
    pub(crate) fn socket_monitor_armed_probe(
        &self,
        monitor: &Storage,
    ) -> impl Fn() -> bool + use<> {
        let status = Arc::clone(&monitor.registration().status);
        move || status.lock().unwrap().pending
    }
    pub(crate) async fn socket_monitor_wait(
        &self,
        monitor: &mut Storage,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        self.monitor_wait(monitor, cancellation).await
    }
    /// A wait by one of a handle's owned operations on the handle's monitor. The handle's methods borrow it exclusively for the whole operation, which serializes these waits with its other waits, as the exclusive borrow of `socket_monitor_wait` does. The wait consumes the notifications it returns for, and one published during the attempt that follows leaves the monitor ready, so the next wait returns at once.
    pub(crate) async fn socket_monitor_wait_shared(
        &self,
        monitor: &Storage,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        self.monitor_wait(monitor, cancellation).await?;
        let registration = monitor.as_ref().registration();
        registration.clear_readiness(registration.readiness.load(Ordering::Acquire));
        Ok(())
    }
    pub(crate) async fn socket_monitor_close(&self, monitor: &mut Storage) -> io::Result<()> {
        self.monitor_close(monitor).await
    }
    // Whether a stream reader would wait before its next receive: the
    // previous one drained the queue, no notification has arrived since, and
    // no isolated urgent notification awaits rejection.
    pub(crate) fn socket_stream_drained(&self, monitor: &Storage, probe: bool) -> bool {
        let registration = monitor.as_ref().registration();
        !probe
            && registration.readiness.load(Ordering::Acquire) & URGENT == 0
            && !registration.is_ready()
    }
    // Every stream receive which consumes input, whatever its shape, can wait
    // after draining a stream: `receive` fills at most `capacity` bytes, and a
    // short count clears the readiness it observed. OOB-enabled input retains
    // syscall-first retries: an urgent mark can stop a short read while normal
    // data remains queued. Peeks consume nothing and use the generic monitor
    // operations instead.
    pub(crate) async fn socket_stream_receive<const SUPPORT_OOB: bool>(
        &self,
        monitor: &mut Storage,
        probe: &mut bool,
        capacity: usize,
        cancellation: &Cancellation,
        mut receive: impl FnMut(&RegisteredSocket) -> io::Result<usize> + Send,
    ) -> OperationResult<usize> {
        if SUPPORT_OOB {
            return self
                .monitor_io(monitor, Interest::Readable, cancellation, |socket| {
                    syscall("monitor-recv", || receive(socket))
                })
                .await;
        }
        // Charged before its first attempt, and given back if it waits; `monitor_io` charges the urgent-data path
        // above.
        let state = monitor.as_ref();
        let registration = state.registration();
        let mut route = None;
        let mut wait = Wait::new(registration);
        let mut cancelled = pin!(cancellation.cancelled());
        base_scheduler::budget::charge(poll_fn(|context| {
            loop {
                cancellation.check()?;
                self.check_monitor(state)?;
                let observed = registration.readiness.load(Ordering::Acquire);
                if observed & URGENT != 0 {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "TCP urgent data is not supported by this reader",
                    )
                    .into()));
                }
                if *probe || registration.is_ready() {
                    match syscall("monitor-recv", || receive(state.socket())) {
                        Ok(count) => {
                            *probe = count == capacity || observed & READ_CLOSED != 0;
                            if count != 0 && !*probe {
                                registration.clear_readiness(observed);
                            }
                            return Poll::Ready(Ok(count));
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            *probe = false;
                            registration.clear_readiness(observed);
                        }
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                        Err(error) => return Poll::Ready(Err(error.into())),
                    }
                }
                let controller = route.get_or_insert_with(|| self.route_ref());
                if cancelled.as_mut().poll(context).is_ready() {
                    return Poll::Ready(Err(base_scheduler::Cancelled.into()));
                }
                std::task::ready!(self.poll_monitor_wait(monitor, controller, &mut wait, context))?;
            }
        }))
        .await
    }
    pub(crate) async fn socket_monitor_send_poll(
        &self,
        monitor: &mut Storage,
        buffer: &[u8],
        flags: SocketSendFlags,
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        self.monitor_io(monitor, Interest::Writable, cancellation, |socket| {
            crate::retained_socket::send(socket, buffer, flags)
        })
        .await
    }
    pub(crate) async fn socket_monitor_recvmsg_poll(
        &self,
        monitor: &mut Storage,
        buffers: &mut [std::io::IoSliceMut<'_>],
        flags: SocketReceiveFlags,
        receive: crate::retained_socket::Receive,
        mut probe: crate::retained_socket::ShutdownProbe,
        cancellation: &Cancellation,
    ) -> OperationResult<SocketReceiveResult> {
        self.monitor_io(monitor, Interest::Readable, cancellation, |socket| {
            let result = crate::retained_socket::recvmsg(socket, buffers, flags, receive);
            match receive {
                crate::retained_socket::Receive::Packet => {
                    probe.check(socket, result, crate::retained_socket::closed)
                }
                crate::retained_socket::Receive::Stream => result,
            }
        })
        .await
    }
    pub(crate) async fn socket_monitor_sendmsg_poll(
        &self,
        monitor: &mut Storage,
        buffers: &[std::io::IoSlice<'_>],
        address: Option<SocketAddress>,
        flags: SocketSendFlags,
        cancellation: &Cancellation,
    ) -> OperationResult<usize> {
        self.monitor_io(monitor, Interest::Writable, cancellation, |socket| {
            crate::retained_socket::sendmsg(socket, buffers, address, flags)
        })
        .await
    }
}

pub(crate) struct Submission {
    // Fields drop in declaration order: release the resource owner before retirement publishes completion, even when a submission is rejected or abandoned.
    storage: Storage,
    retirement: Retirement,
}
impl Submission {
    fn new(storage: Storage, status: Arc<Mutex<Status>>, generation: u64) -> Self {
        Self {
            storage,
            retirement: Retirement {
                status,
                generation,
                error: Some(io::ErrorKind::BrokenPipe.into()),
            },
        }
    }
    fn token(&self) -> u64 {
        token_of(self.storage.as_ptr())
    }
    pub(super) fn finish(mut self, result: io::Result<()>) {
        self.retirement.error = result.err();
    }
    pub(super) fn cancelled(&self) -> bool {
        self.retirement.status.lock().unwrap().retiring
    }
}

// Independent of the monitor's resource-retaining storage, so completion cannot race its destruction or retain a socket that the caller may immediately close.
struct Retirement {
    status: Arc<Mutex<Status>>,
    generation: u64,
    error: Option<io::Error>,
}
impl Drop for Retirement {
    fn drop(&mut self) {
        let (waker, retirement_waker) = {
            let mut status = self.status.lock().unwrap();
            assert_eq!(
                status.binding.as_ref().unwrap().state.generation,
                self.generation
            );
            status.pending = false;
            status.binding = None;
            if !status.retiring {
                status.error = self.error.take();
            }
            status.retiring = false;
            (status.waker.take(), status.retirement_waker.take())
        };
        wake(waker);
        wake(retirement_waker);
    }
}

struct Entry {
    submission: Submission,
    original: Option<io::Result<()>>,
    cancelling: bool,
    cancel_done: bool,
}

/// The worker owns every pointer published in an SQE. Slots are reused only after original and cancellation CQEs have both retired; completion dispatch uses the record pointer and its slot directly, never a hash lookup.
pub(super) struct Monitors {
    slots: Vec<Option<Entry>>,
    free: Vec<usize>,
    len: usize,
}
impl Monitors {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            slots: (0..capacity).map(|_| None).collect(),
            free: (0..capacity).rev().collect(),
            len: 0,
        }
    }
    pub(super) fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub(super) fn insert(&mut self, submission: Submission) -> squeue::Entry {
        // Persistent registrations must not consume transient operation permits: an idle connection must not prevent another connection from registering. Growth is confined to first registration when reserved backend capacity is exhausted.
        let slot = self.free.pop().unwrap_or_else(|| {
            self.slots.push(None);
            self.slots.len() - 1
        });
        let events = match submission.storage.interest() {
            Interest::Readable => libc::POLLIN | libc::POLLPRI | libc::POLLRDHUP,
            Interest::Writable => libc::POLLOUT,
        };
        let entry = opcode::PollAdd::new(
            types::Fd(
                Arc::clone(submission.storage.socket())
                    .get_ref()
                    .as_raw_fd(),
            ),
            events as u32,
        )
        .multi(
            submission
                .storage
                .registration()
                .multishot
                .load(Ordering::Relaxed),
        )
        .build()
        .user_data(submission.token());
        submission
            .storage
            .registration()
            .slot
            .store(slot, Ordering::Relaxed);
        self.slots[slot] = Some(Entry {
            submission,
            original: None,
            cancelling: false,
            cancel_done: false,
        });
        self.len += 1;
        entry
    }
    // SAFETY: Only original or cancellation CQEs for our live submissions call this function. The slot owns the published address until both kinds of CQE have retired. The kernel treats user_data as opaque and does not access the pointed-to memory.
    fn slot(&self, token: u64) -> usize {
        let pointer = state_of(token);
        let slot = unsafe { &*pointer }
            .registration()
            .slot
            .load(Ordering::Relaxed);
        assert_eq!(
            self.slots[slot]
                .as_ref()
                .unwrap()
                .submission
                .storage
                .as_ptr(),
            pointer
        );
        slot
    }
    pub(super) fn complete(&mut self, token: u64, result: i32, more: bool, cancelled: bool) {
        let slot = self.slot(token);
        let entry = self.slots[slot].as_mut().unwrap();
        if cancelled {
            entry.cancel_done = true;
        } else {
            if more {
                assert!(
                    result >= 0,
                    "multishot poll errors carry a final CQE without MORE"
                );
                entry.submission.storage.registration().notify(result);
                return;
            }
            let events = result;
            let result = if result < 0 {
                Err(io::Error::from_raw_os_error(-result))
            } else {
                Ok(())
            };
            let fallback = matches!(&result, Err(error) if error.raw_os_error() == Some(libc::EINVAL))
                && entry
                    .submission
                    .storage
                    .registration()
                    .multishot
                    .swap(false, Ordering::Relaxed);
            if fallback {
                entry.original = Some(Ok(()));
            } else {
                if result.is_ok() {
                    entry.submission.storage.registration().notify(events);
                }
                entry.original = Some(result);
            }
        }
        if entry.original.is_some() && (!entry.cancelling || entry.cancel_done) {
            let mut entry = self.slots[slot].take().unwrap();
            self.free.push(slot);
            self.len -= 1;
            entry
                .submission
                .storage
                .registration()
                .slot
                .store(NO_SLOT, Ordering::Relaxed);
            entry.submission.finish(entry.original.take().unwrap());
        }
    }
    pub(super) fn cancel(&mut self, token: u64, generation: u64) -> Option<u64> {
        // Cancellation is cold. Compare opaque addresses against live owners instead of dereferencing a possibly stale pointer from a delayed command. Generations are unique per controller, including across address reuse.
        let entry = self.slots.iter_mut().flatten().find(|entry| {
            entry.submission.token() == token
                && entry.submission.retirement.generation == generation
        })?;
        if entry.cancelling {
            return None;
        }
        entry.cancelling = true;
        Some(token)
    }
    pub(super) fn close(&mut self, cancellations: &mut VecDeque<u64>) {
        for entry in self.slots.iter_mut().flatten() {
            if !entry.cancelling {
                entry.cancelling = true;
                cancellations.push_back(entry.submission.token());
            }
        }
    }
}
impl Drop for Monitors {
    fn drop(&mut self) {
        for entry in self.slots.iter_mut().filter_map(Option::take) {
            entry
                .submission
                .storage
                .registration()
                .slot
                .store(NO_SLOT, Ordering::Relaxed);
            entry
                .submission
                .finish(Err(io::ErrorKind::BrokenPipe.into()));
        }
    }
}

#[cfg(test)]
mod tests;
