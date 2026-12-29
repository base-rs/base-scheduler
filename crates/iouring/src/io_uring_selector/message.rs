// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::socket::{Wait, WouldBlock, retain_socket, retry_operation};
use super::*;
use crate::retained_socket::ShutdownProbe;
use crate::retained_socket::Transfer;
use crate::{Interest, SocketMessage};
use base_scheduler::vectors::sequence_window;
use base_scheduler_selector::ecn;
use std::{cell::UnsafeCell, ops::Range};

type MessageResult<B> = (io::Result<SocketReceiveResult>, B);
type Prepare<B> = fn(&mut B, &mut Vec<libc::iovec>) -> (*mut libc::iovec, usize);

#[derive(Clone, Copy)]
enum MessageOperation {
    Send(SocketSendFlags, Option<SocketAddress>),
    Receive(SocketReceiveFlags, crate::retained_socket::Receive),
}

// The request is boxed before entry() derives any pointers. It stays at that address until the original CQE. UnsafeCell permits kernel-written metadata and inline prepared vectors to coexist with the driver's shared bookkeeping references; exclusive access resumes only after retirement.
struct MessageRequest<B: IoBufSequence> {
    identifier: u64,
    _permit: Permit,
    socket: Option<RegisteredSocket>,
    buffers: Option<UnsafeCell<B>>,
    vectors: Vec<libc::iovec>,
    header: UnsafeCell<libc::msghdr>,
    address: UnsafeCell<libc::sockaddr_storage>,
    // Retained with the header until original completion, as the address is.
    control: UnsafeCell<ecn::Control>,
    prepare: Prepare<B>,
    operation: MessageOperation,
    reply: Cell<Option<oneshot::Sender<MessageResult<B>>>>,
    cancelling: Cell<bool>,
}

// SAFETY: Before submission the whole request may move between threads. After submission only its owning driver accesses bookkeeping, and its box, buffers, vectors, and native metadata remain alive and immobile until original completion. No payload or metadata is accessed while the kernel may use it.
unsafe impl<B: IoBufSequence> Send for MessageRequest<B> {}

impl<B: IoBufSequence> PendingRequest for MessageRequest<B> {
    fn identifier(&self) -> u64 {
        self.identifier
    }

    fn entry(&mut self) -> squeue::Entry {
        let descriptor = types::Fd(
            self.socket
                .as_ref()
                .expect("request retains its socket")
                .get_ref()
                .as_raw_fd(),
        );
        let buffers = self
            .buffers
            .as_mut()
            .expect("request retains its buffers")
            .get_mut();
        let (vectors, count) = (self.prepare)(buffers, &mut self.vectors);
        let header = self.header.get_mut();
        header.msg_iov = vectors;
        header.msg_iovlen = count;
        let address = self.address.get();
        match self.operation {
            MessageOperation::Send(flags, destination) => {
                if let Some(destination) = destination {
                    let destination = socket2::SockAddr::from(destination);
                    // SAFETY: A native IP address fits the initialized, aligned storage in this request. The box cannot move until retirement.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            destination.as_ptr().cast::<u8>(),
                            address.cast(),
                            destination.len() as usize,
                        );
                    }
                    header.msg_name = address.cast();
                    header.msg_namelen = destination.len();
                }
                let flags = libc::MSG_NOSIGNAL
                    | if flags.dont_route {
                        libc::MSG_DONTROUTE
                    } else {
                        0
                    };
                #[cfg(test)]
                let flags = flags | super::tests::ring_send_flags();
                opcode::SendMsg::new(descriptor, self.header.get())
                    .flags(flags as _)
                    .build()
            }
            MessageOperation::Receive(flags, receive) => {
                header.msg_name = address.cast();
                header.msg_namelen = std::mem::size_of::<libc::sockaddr_storage>() as _;
                // Every packet receive passes room for one ECN marking; with reporting disabled the system attaches nothing.
                if receive == crate::retained_socket::Receive::Packet {
                    header.msg_control = self.control.get().cast();
                    header.msg_controllen = ecn::CONTROL_SPACE;
                }
                let flags = receive_flags(flags);
                // Tests stand in for either kernel's completion of a receive after a read shutdown, whatever the kernel; nothing of this is built outside them.
                #[cfg(test)]
                let flags = tests::ring_receive_flags(flags);
                opcode::RecvMsg::new(descriptor, self.header.get())
                    .flags(flags as _)
                    .build()
            }
        }
        .user_data(self.identifier)
    }

    fn finish(mut self: Box<Self>, result: io::Result<usize>) {
        // Original completion (or an unsubmitted failure) ends all kernel access before these exclusive borrows or owner moves.
        #[cfg(test)]
        let result = tests::ring_completion(self.operation, result, self.header.get_mut());
        let result = result.and_then(|bytes| self.received(bytes));
        let reply = self
            .reply
            .take()
            .expect("unfinished request retains its sender");
        let buffers = self
            .buffers
            .take()
            .expect("request returns its buffers once")
            .into_inner();
        drop(self);
        discard(reply.send((result, buffers)));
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

impl<B: IoBufSequence> MessageRequest<B> {
    fn received(&mut self, mut bytes: usize) -> io::Result<SocketReceiveResult> {
        let header = self.header.get_mut();
        // After a read shutdown Linux 7.3 retries a receive that found nothing as a blocking one, which returns an empty receive from no sender, as an empty datagram from an unnamed sender also is; only a socket that names every sender rules that out.
        let mut closed = matches!(
            self.operation,
            MessageOperation::Receive(_, crate::retained_socket::Receive::Packet)
        ) && bytes == 0
            && header.msg_namelen == 0
            && self.socket.as_ref().is_some_and(|socket| {
                crate::retained_socket::reads_shut_down(socket)
                    && crate::retained_socket::names_every_sender(socket)
            });
        if let (true, MessageOperation::Receive(flags, _), Some(socket)) =
            (closed, self.operation, self.socket.as_ref())
        {
            // That blocking receive looks for a datagram before it looks for the shutdown, so one queued in between, before a shutdown the `poll` then saw, can remain. The kernel has finished with the header and buffers, so receive once more into them without waiting: a datagram is delivered, and only nothing to receive ends the reader.
            header.msg_namelen = std::mem::size_of::<libc::sockaddr_storage>() as _;
            header.msg_controllen = ecn::CONTROL_SPACE;
            header.msg_flags = 0;
            let descriptor = socket.get_ref().as_raw_fd();
            match syscall("message-receive-again", || {
                // SAFETY: Original completion ended kernel access to the header, its address, control and I/O vectors, and the payload they describe, which this request retains; this synchronous call retains no pointer.
                let result = unsafe {
                    libc::recvmsg(
                        descriptor,
                        header,
                        receive_flags(flags) | libc::MSG_DONTWAIT,
                    )
                };
                usize::try_from(result).map_err(|_| io::Error::last_os_error())
            }) {
                Ok(received) => {
                    bytes = received;
                    closed = false;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Err(error),
            }
        }
        let address = if header.msg_namelen == 0 {
            None
        } else {
            // SAFETY: Original completion ends kernel access. Storage was zero-initialized and contains the native address and length. Only IP addresses are decoded.
            let (_, address) = unsafe {
                socket2::SockAddr::try_init(|storage, length| {
                    storage
                        .cast::<libc::sockaddr_storage>()
                        .write(*self.address.get_mut());
                    *length = header.msg_namelen;
                    Ok::<(), io::Error>(())
                })
            }
            .expect("copying completed address metadata is infallible");
            address.as_socket()
        };
        let control_truncated = header.msg_flags & libc::MSG_CTRUNC != 0;
        // A stream receive passed no control storage, so its length stays zero.
        let control = &self.control.get_mut().0[..header.msg_controllen.min(ecn::CONTROL_SPACE)];
        Ok(SocketReceiveResult {
            bytes,
            address,
            truncated: header.msg_flags & libc::MSG_TRUNC != 0,
            control_truncated,
            ecn: ecn::parse(control, control_truncated),
            segment_size: ecn::segment_size(control),
            closed,
        })
    }
}

/// The probe of a packet receive's `EAGAIN` completions; a stream receive's always wait. Linux 7.0 completes a ring receive on a nonblocking socket whose reads are shut down with `EAGAIN` while a readiness wait on it is satisfied at once, so without it the receive would submit again for good. The `EAGAIN` that finds the shutdown waits once more, as a datagram can arrive before a concurrent shutdown, and the next completes the receive as closed unless that submission receives the datagram.
struct PacketProbe(crate::retained_socket::Receive);

impl WouldBlock<SocketReceiveResult> for PacketProbe {
    type State = Option<ShutdownProbe>;
    fn begin(&self) -> Self::State {
        (self.0 == crate::retained_socket::Receive::Packet).then(ShutdownProbe::default)
    }
    fn complete(
        &self,
        state: &mut Self::State,
        socket: &impl SocketSource,
    ) -> Option<SocketReceiveResult> {
        state
            .as_mut()?
            .check(
                &retain_socket(socket),
                Err(io::ErrorKind::WouldBlock.into()),
                crate::retained_socket::closed,
            )
            .ok()
    }
    /// A packet receive's probe takes its first `WouldBlock` at its word and decides at the one after it finds the reads shut down, so each wants an attempt at once: a shutdown that came before the receive, whose report another operation may have consumed, is found at the second, and one that wakes the receive is found at the first after that wake.
    fn again(&self, state: &Self::State, first: bool) -> bool {
        state.as_ref().is_some_and(|probe| first || probe.found())
    }
}

fn receive_flags(flags: SocketReceiveFlags) -> libc::c_int {
    if flags.peek { libc::MSG_PEEK } else { 0 }
}

impl<B: IoBufSequence> Drop for MessageRequest<B> {
    fn drop(&mut self) {
        drop(self.socket.take());
        // Only unpublished requests can retain a reply here. InFlight deliberately leaks requests if original completion cannot be established.
        if let Some(reply) = self.reply.take() {
            discard(
                reply.send((
                    Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "selector closed before submission",
                    )),
                    self.buffers
                        .take()
                        .expect("request returns its buffers once")
                        .into_inner(),
                )),
            );
        }
    }
}

pub(crate) fn validate_lengths(
    count: usize,
    mut lengths: impl Iterator<Item = usize>,
) -> io::Result<()> {
    if count > i32::MAX as usize
        || lengths
            .try_fold(0usize, usize::checked_add)
            .is_none_or(|length| length > i32::MAX as usize)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "message exceeds native length limits",
        ));
    }
    Ok(())
}

fn empty_vector(vectors: &mut Vec<libc::iovec>) -> (*mut libc::iovec, usize) {
    // A single empty vector preserves empty datagrams on kernels that reject zero vectors.
    vectors.push(libc::iovec {
        iov_base: std::ptr::NonNull::<u8>::dangling().as_ptr().cast(),
        iov_len: 0,
    });
    (vectors.as_mut_ptr(), 1)
}

fn validate_window<B: IoBufSequence>(buffers: &B, window: Range<usize>) -> io::Result<()> {
    validate_lengths(
        window.len(),
        window.map(|index| buffers.buffer(index).len()),
    )
}

fn sending<B: IoBufSequence>(
    buffers: &mut B,
    vectors: &mut Vec<libc::iovec>,
) -> (*mut libc::iovec, usize) {
    let window = 0..buffers.buffer_count();
    sending_window(buffers, vectors, window)
}

// A stream transfer may be short, so it passes only its window of at most `IOV_MAX` vectors rather than failing on a longer gather or scatter.
fn sending_stream<B: IoBufSequence>(
    buffers: &mut B,
    vectors: &mut Vec<libc::iovec>,
) -> (*mut libc::iovec, usize) {
    let window = sequence_window(buffers);
    sending_window(buffers, vectors, window)
}

fn sending_window<B: IoBufSequence>(
    buffers: &mut B,
    vectors: &mut Vec<libc::iovec>,
    window: Range<usize>,
) -> (*mut libc::iovec, usize) {
    if window.is_empty() {
        return empty_vector(vectors);
    }
    if let Some(slices) = buffers.io_slices() {
        let slices = &slices[window];
        // IoSlice has the native iovec layout. Inline arrays are stable because their sequence lives in the immobile request, while IoBuffers can reuse its existing allocation.
        return (slices.as_ptr().cast_mut().cast(), slices.len());
    }
    vectors.extend(window.map(|index| {
        let bytes = buffers.buffer(index);
        libc::iovec {
            iov_base: bytes.as_ptr().cast_mut().cast(),
            iov_len: bytes.len(),
        }
    }));
    (vectors.as_mut_ptr(), vectors.len())
}

fn receiving<B: IoBufSequenceMut>(
    buffers: &mut B,
    vectors: &mut Vec<libc::iovec>,
) -> (*mut libc::iovec, usize) {
    let window = 0..buffers.buffer_count();
    receiving_window(buffers, vectors, window)
}

fn receiving_stream<B: IoBufSequenceMut>(
    buffers: &mut B,
    vectors: &mut Vec<libc::iovec>,
) -> (*mut libc::iovec, usize) {
    let window = sequence_window(&*buffers);
    receiving_window(buffers, vectors, window)
}

fn receiving_window<B: IoBufSequenceMut>(
    buffers: &mut B,
    vectors: &mut Vec<libc::iovec>,
    window: Range<usize>,
) -> (*mut libc::iovec, usize) {
    if window.is_empty() {
        return empty_vector(vectors);
    }
    if let Some(slices) = buffers.io_slices_mut() {
        let slices = &slices[window];
        return (slices.as_ptr().cast_mut().cast(), slices.len());
    }
    for index in window {
        let bytes = buffers.buffer_mut(index);
        vectors.push(libc::iovec {
            iov_base: bytes.as_mut_ptr().cast(),
            iov_len: bytes.len(),
        });
    }
    (vectors.as_mut_ptr(), vectors.len())
}

impl IoUringSelector {
    async fn message_operation<B: IoBufSequence>(
        &self,
        controller: Arc<Controller>,
        socket: &impl SocketSource,
        buffers: B,
        operation: MessageOperation,
        prepare: Prepare<B>,
        cancellation: &Cancellation,
    ) -> MessageResult<B> {
        if let Err(error) = self.check_open() {
            return (Err(error), buffers);
        }
        let permit = match controller.capacity.acquire(cancellation).await {
            Ok(permit) => permit,
            Err(error) => return (Err(error), buffers),
        };
        let identifier = match controller.next_identifier() {
            Ok(identifier) => identifier,
            Err(error) => return (Err(error), buffers),
        };
        let (reply, result) = oneshot::channel();
        let request = Box::new(MessageRequest {
            identifier,
            _permit: permit,
            socket: Some(retain_socket(socket)),
            buffers: Some(UnsafeCell::new(buffers)),
            vectors: Vec::new(),
            // SAFETY: Zero is a valid initial representation for native message and address storage. entry() fills pointers before publication.
            header: UnsafeCell::new(unsafe { std::mem::zeroed() }),
            // SAFETY: sockaddr_storage is an integer-only C structure.
            address: UnsafeCell::new(unsafe { std::mem::zeroed() }),
            control: UnsafeCell::new(ecn::Control::default()),
            operation,
            prepare,
            reply: Cell::new(Some(reply)),
            cancelling: Cell::new(false),
        });
        Self::submit(controller, request, result, cancellation).await
    }
}

impl IoUringSelector {
    pub(crate) async fn socket_sendmsg<B: IoBufSequence>(
        &self,
        socket: &impl SocketSource,
        message: SocketMessage<B>,
        flags: SocketSendFlags,
        transfer: Transfer,
        cancellation: &Cancellation,
    ) -> (OperationResult<usize>, SocketMessage<B>) {
        let (window, prepare): (_, Prepare<B>) = match transfer {
            Transfer::Stream => (sequence_window(&message.buffers), sending_stream),
            Transfer::Packet => (0..message.buffers.buffer_count(), sending),
        };
        if let Err(error) = cancellation
            .check()
            .map_err(OperationError::from)
            .and_then(|()| validate_window(&message.buffers, window).map_err(Into::into))
        {
            return (Err(error), message);
        }
        let controller = self.route();
        let address = message.address;
        let (result, buffers) = retry_operation(
            self,
            &controller,
            socket,
            message.buffers,
            |buffers| {
                self.message_operation(
                    Arc::clone(&controller),
                    socket.attempts(),
                    buffers,
                    MessageOperation::Send(flags, address),
                    prepare,
                    cancellation,
                )
            },
            Wait,
            Interest::Writable,
            cancellation,
        )
        .await;
        (
            operation_result(result, cancellation).map(|result| result.bytes),
            SocketMessage { buffers, address },
        )
    }
}

impl IoUringSelector {
    pub(crate) async fn socket_recvmsg<B: IoBufSequenceMut>(
        &self,
        socket: &impl SocketSource,
        buffers: B,
        flags: SocketReceiveFlags,
        receive: crate::retained_socket::Receive,
        cancellation: &Cancellation,
    ) -> (OperationResult<SocketReceiveResult>, B) {
        let (window, prepare): (_, Prepare<B>) = match receive {
            crate::retained_socket::Receive::Stream => {
                (sequence_window(&buffers), receiving_stream)
            }
            crate::retained_socket::Receive::Packet => (0..buffers.buffer_count(), receiving),
        };
        if let Err(error) = cancellation
            .check()
            .map_err(OperationError::from)
            .and_then(|()| validate_window(&buffers, window).map_err(Into::into))
        {
            return (Err(error), buffers);
        }
        let controller = self.route();
        let (result, buffers) = retry_operation(
            self,
            &controller,
            socket,
            buffers,
            |buffers| {
                self.message_operation(
                    Arc::clone(&controller),
                    socket.attempts(),
                    buffers,
                    MessageOperation::Receive(flags, receive),
                    prepare,
                    cancellation,
                )
            },
            // A packet receive whose reads are shut down can complete with `EAGAIN` while readiness reports the socket at once, so its probe completes it as closed rather than waiting again; see `PacketProbe`.
            PacketProbe(receive),
            Interest::Readable,
            cancellation,
        )
        .await;
        (operation_result(result, cancellation), buffers)
    }
}

#[cfg(test)]
mod tests;
