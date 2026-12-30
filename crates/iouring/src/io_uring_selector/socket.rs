// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use crate::Interest;

pub(super) fn retain_socket(socket: &impl SocketSource) -> RegisteredSocket {
    socket.retain_socket()
}

/// What an operation's `WouldBlock` completions become in place of readiness waits, asked only on that waiting path.
pub(super) trait WouldBlock<T> {
    /// State kept from the operation's first `WouldBlock` on, made only then.
    type State;
    /// The state at the operation's first `WouldBlock`.
    fn begin(&self) -> Self::State;
    /// A result to complete with instead of waiting, or `None` to wait.
    fn complete(&self, state: &mut Self::State, socket: &impl SocketSource) -> Option<T>;
    /// Whether the operation attempts again at once rather than wait on its handle's monitor, whose persistent poll reports each event once; `first` tells whether this `WouldBlock` was the operation's first. A one-shot poll needs no such attempt, since it reports a lasting condition, such as a read shutdown, at once.
    #[inline(always)]
    fn again(&self, _state: &Self::State, _first: bool) -> bool {
        false
    }
}

/// Every `WouldBlock` completion waits for readiness.
pub(super) struct Wait;

impl<T> WouldBlock<T> for Wait {
    type State = ();
    #[inline(always)]
    fn begin(&self) {}
    #[inline(always)]
    fn complete(&self, _state: &mut (), _socket: &impl SocketSource) -> Option<T> {
        None
    }
}

// O_NONBLOCK sockets can complete with EAGAIN. Retire that attempt before waiting for readiness and retrying on the operation's original ring, unless `would_block` completes the operation instead. No borrowed payload reaches the readiness service.
#[allow(clippy::too_many_arguments)]
pub(super) async fn retry_operation<B, T, O, F>(
    selector: &IoUringSelector,
    controller: &Arc<Controller>,
    socket: &impl SocketSource,
    mut buffers: B,
    mut operation: O,
    would_block: impl WouldBlock<T>,
    interest: Interest,
    cancellation: &Cancellation,
) -> (io::Result<T>, B)
where
    B: Send + 'static,
    O: FnMut(B) -> F,
    F: Future<Output = (io::Result<T>, B)>,
{
    // The probe's state, made at the first `WouldBlock`, and whether the next attempt waits first.
    let mut state = None;
    let mut wait = false;
    loop {
        if wait {
            let first = state.is_none();
            if !first {
                super::readiness::confirm(selector, socket);
            }
            let state = state.get_or_insert_with(|| would_block.begin());
            if let Some(result) = would_block.complete(state, socket) {
                return (Ok(result), buffers);
            }
            // A probe may want its next attempt at once where the handle's monitor, which reports each event once, serves the wait.
            if !would_block.again(state, first)
                || super::readiness::persistent_monitor(selector, socket).is_none()
            {
                let (result, returned) = selector
                    .wait_ready_owned(
                        Arc::clone(controller),
                        socket,
                        buffers,
                        interest,
                        cancellation,
                    )
                    .await;
                buffers = returned;
                if let Err(error) = result {
                    return (Err(error.into()), buffers);
                }
            }
        }
        if let Err(error) = cancellation.check() {
            return (
                Err(io::Error::new(io::ErrorKind::Interrupted, error)),
                buffers,
            );
        }
        let (result, returned) = operation(buffers).await;
        buffers = returned;
        match result {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => wait = true,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => wait = false,
            result => return (result, buffers),
        }
    }
}

impl IoUringSelector {
    #[cfg(test)]
    pub(crate) async fn socket_read<B: IoBufMut>(
        &self,
        socket: &impl SocketSource,
        buffer: B,
        cancellation: &Cancellation,
    ) -> BufferResult<B> {
        let controller = self.route();
        let (result, buffer) = retry_operation(
            self,
            &controller,
            socket,
            buffer,
            |buffer| {
                self.operation(
                    Arc::clone(&controller),
                    retain_socket(socket.attempts()),
                    buffer,
                    false,
                    |buffer| buffer.as_mut().as_mut_ptr(),
                    cancellation,
                )
            },
            Wait,
            Interest::Readable,
            cancellation,
        )
        .await;
        (operation_result(result, cancellation), buffer)
    }
}

impl IoUringSelector {
    pub(crate) async fn socket_write_owned<B: IoBuf>(
        &self,
        socket: &impl crate::retained_socket::RegisteredSource,
        buffer: B,
        operations: &mut crate::operation_state::OperationState,
        cancellation: &Cancellation,
    ) -> BufferResult<B> {
        // A ready socket completes the write at once, so it is charged first: before the checks, so that they follow
        // any give-way, and before `check_idle`, since no suspension may separate it from `begin`. A write that would
        // block gives it back; a failed check completes the write, so it keeps it.
        let progress = std::future::poll_fn(base_scheduler::budget::poll_proceed).await;
        let checked = cancellation
            .check()
            .map_err(OperationError::from)
            .and_then(|()| self.check_open().map_err(OperationError::from))
            .and_then(|()| operations.check_idle());
        if let Err(error) = checked {
            progress.made_progress();
            return (Err(error), buffer);
        }
        // A ready socket can finish synchronously without publishing a request. No access to the owned buffer survives this nonblocking syscall.
        match syscall("socket-write", || {
            crate::retained_socket::send(
                socket.registered(),
                buffer.as_ref(),
                SocketSendFlags::default(),
            )
        }) {
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                drop(progress);
            }
            result => {
                progress.made_progress();
                return (operation_result(result, cancellation), buffer);
            }
        }
        // The idle check and synchronous probe retain exclusive lane access without suspension; concurrent retirement can only leave the lane idle.
        let buffer = match operations.begin(buffer) {
            Ok(buffer) => buffer,
            Err(_) => unreachable!("exclusive idle lane cannot acquire another operation"),
        };
        let controller = self.route();
        let (result, buffer) = retry_operation(
            self,
            &controller,
            socket,
            buffer,
            |buffer| {
                self.operation(
                    Arc::clone(&controller),
                    retain_socket(socket.attempts()),
                    buffer,
                    true,
                    |buffer| buffer.as_ref().as_ptr().cast_mut(),
                    cancellation,
                )
            },
            Wait,
            Interest::Writable,
            cancellation,
        )
        .await;
        (operation_result(result, cancellation), buffer.into_inner())
    }
}

#[cfg(test)]
impl IoUringSelector {
    pub(super) async fn socket_write<B: IoBuf>(
        &self,
        socket: &impl SocketSource,
        buffer: B,
        cancellation: &Cancellation,
    ) -> BufferResult<B> {
        self.socket_write_owned(
            &socket.retain_socket(),
            buffer,
            &mut Default::default(),
            cancellation,
        )
        .await
    }
}

#[cfg(test)]
mod tests;
