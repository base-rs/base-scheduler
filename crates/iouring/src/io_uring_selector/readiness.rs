// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::socket::retain_socket;
use super::*;
use crate::Interest;

// Transient retry waits retain the owned input and socket through retirement. The kernel accesses only the socket; no borrowed payload or I/O-vector pointer enters this request.
struct ReadinessRequest<Input: Send + 'static> {
    identifier: u64,
    _permit: Permit,
    socket: Option<RegisteredSocket>,
    interest: Interest,
    input: Option<Input>,
    reply: Cell<Option<oneshot::Sender<RawBufferResult<Input>>>>,
    cancelling: Cell<bool>,
}

impl<Input: Send + 'static> PendingRequest for ReadinessRequest<Input> {
    fn identifier(&self) -> u64 {
        self.identifier
    }

    fn entry(&mut self) -> squeue::Entry {
        let socket = self.socket.as_ref().expect("request retains its socket");
        opcode::PollAdd::new(
            types::Fd(socket.get_ref().as_raw_fd()),
            events(self.interest) as u32,
        )
        .build()
        .user_data(self.identifier)
    }

    fn entry_may_wake(&self) -> bool {
        // Only fixed native socket metadata is accessed; no buffer callbacks.
        false
    }

    fn finish(mut self: Box<Self>, result: io::Result<usize>) {
        let reply = self
            .reply
            .take()
            .expect("unfinished request retains its sender");
        let input = self.input.take().unwrap();
        // Release socket and capacity before returning the retained owner, whose destructor may publish lane retirement.
        drop(self);
        discard(reply.send((result, input)));
    }

    fn begin_cancellation(&self) -> bool {
        !self.cancelling.replace(true)
    }

    fn take_reply(&self) -> Option<Box<dyn Send>> {
        self.reply
            .take()
            .map(|reply| Box::new(reply) as Box<dyn Send>)
    }
}

impl<Input: Send + 'static> Drop for ReadinessRequest<Input> {
    fn drop(&mut self) {
        drop(self.socket.take());
        // An unpublished request may be discarded during shutdown. Unknown in-flight requests follow the driver's existing retention policy.
        if let Some(reply) = self.reply.take() {
            discard(reply.send((
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "selector closed before readiness submission",
                )),
                self.input.take().unwrap(),
            )));
        }
    }
}

/// The poll events that `interest` waits for. The kernel adds `POLLERR` and `POLLHUP` to every poll.
fn events(interest: Interest) -> libc::c_short {
    match interest {
        Interest::Readable => libc::POLLIN,
        Interest::Writable => libc::POLLOUT,
    }
}

/// Whether a one-shot poll for `interest` that reported `reported` found readiness that later one-shot polls would keep reporting.
///
/// A poll that reports none of the events it waits for leaves `POLLERR` or `POLLHUP`, which the kernel reports whatever a poll asks for. If the operation then still would block, the condition persists: a socket whose error queue holds a message, such as a transmit timestamp, a zero-copy completion or an ICMP error kept by `IP_RECVERR`, reports `POLLERR` until the application reads that queue with `MSG_ERRQUEUE`, which an ordinary receive or send never does. Every later one-shot poll would then complete at once and the operation would retry without end, so the later waits of its handle's owned operations use the handle's socket monitor instead, whose persistent poll reports each wakeup once, as the readiness backends' edge-triggered waits do.
#[inline]
pub(super) fn persists(reported: libc::c_short, interest: Interest) -> bool {
    reported & events(interest) == 0
}

/// The monitor of `socket`'s handle that an owned operation waits on in place of a one-shot poll, once its handle's readiness persists; `None` while one-shot polls serve, and for a bare socket. A handle's monitor waits in the direction of the handle's operations.
#[inline]
pub(super) fn persistent_monitor<'a>(
    selector: &IoUringSelector,
    socket: &'a impl SocketSource,
) -> Option<&'a MonitorStorage> {
    socket
        .monitor()
        .filter(|monitor| selector.socket_monitor_persists(monitor))
}

/// Record the events a one-shot poll for `interest` reported, for the attempt that follows it: whether they leave readiness that later one-shot polls may keep reporting. A bare socket has no monitor and keeps one-shot polls.
pub(super) fn reported(
    selector: &IoUringSelector,
    socket: &impl SocketSource,
    reported: libc::c_short,
    interest: Interest,
) {
    if let Some(monitor) = socket.monitor() {
        selector.socket_monitor_suspect(monitor, persists(reported, interest));
    }
}

/// An owned operation's attempt after one of its waits would block. If that wait was a one-shot poll that reported none of the events it waited for, the readiness persists, since the condition belongs to the socket, and the owned operations of `socket`'s handle wait on its monitor from then on.
#[inline]
pub(super) fn confirm(selector: &IoUringSelector, socket: &impl SocketSource) {
    if let Some(monitor) = socket.monitor() {
        selector.socket_monitor_confirm(monitor);
    }
}

impl IoUringSelector {
    #[cfg(test)]
    pub(super) async fn wait_ready(
        &self,
        controller: Arc<Controller>,
        socket: &impl SocketSource,
        interest: Interest,
        cancellation: &Cancellation,
    ) -> OperationResult<()> {
        self.wait_ready_owned(controller, socket, (), interest, cancellation)
            .await
            .0
            .map(drop)
    }

    /// An owned operation's wait for `interest` after a `WouldBlock`, taking `input` through. Once one-shot polls would keep reporting readiness for the owned operations of `socket`'s handle, it waits on the handle's monitor; otherwise on a one-shot poll, whose report it records (see `persists`). Both in one future keep the operation's future to the one wait it would have anyway.
    pub(super) async fn wait_ready_owned<Input: Send + 'static>(
        &self,
        controller: Arc<Controller>,
        socket: &impl SocketSource,
        input: Input,
        interest: Interest,
        cancellation: &Cancellation,
    ) -> (OperationResult<()>, Input) {
        if let Err(error) = cancellation
            .check()
            .map_err(OperationError::from)
            .and_then(|()| self.check_open().map_err(Into::into))
        {
            return (Err(error), input);
        }
        if let Some(monitor) = persistent_monitor(self, socket) {
            drop(controller);
            return (
                self.socket_monitor_wait_shared(monitor, cancellation).await,
                input,
            );
        }
        let permit = match controller.capacity.acquire(cancellation).await {
            Ok(permit) => permit,
            Err(error) => return (operation_result(Err(error), cancellation), input),
        };
        let identifier = match controller.next_identifier() {
            Ok(identifier) => identifier,
            Err(error) => return (Err(error.into()), input),
        };
        let (reply, result) = oneshot::channel();
        let request = ReadinessRequest {
            identifier,
            _permit: permit,
            socket: Some(retain_socket(socket)),
            interest,
            input: Some(input),
            reply: Cell::new(Some(reply)),
            cancelling: Cell::new(false),
        };
        let (result, input) =
            Self::submit(controller, Box::new(request), result, cancellation).await;
        // A poll completes with the events it found.
        (
            operation_result(result, cancellation)
                .map(|events| reported(self, socket, events as libc::c_short, interest)),
            input,
        )
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod rejection_tests;
