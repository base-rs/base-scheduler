// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use crate::ReadinessSelector;
use crate::readiness_socket_packet_batch_reader::ReadinessSocketPacketBatchReader;
use crate::readiness_socket_packet_batch_writer::ReadinessSocketPacketBatchWriter;
use crate::readiness_socket_packet_reader::ReadinessSocketPacketReader;
use crate::readiness_socket_packet_writer::ReadinessSocketPacketWriter;
use crate::readiness_socket_stream_reader::ReadinessSocketStreamReader;
use base_scheduler::*;
use std::io;
impl SocketStreamReading for ReadinessSelector {
    fn socket_stream_reader<'scheduler>(
        &'scheduler self,
        socket: &Self::Socket,
    ) -> io::Result<
        impl SocketStreamReader
        + 'scheduler
        + use<'scheduler>,
    > {
        ReadinessSocketStreamReader::<false>::new(self, socket)
    }
    fn socket_stream_reader_with_pool<'scheduler>(
        &'scheduler self,
        socket: &Self::Socket,
        pool: Self::Pool,
    ) -> io::Result<
        impl SocketStreamReader
        + 'scheduler
        + use<'scheduler>,
    > {
        ReadinessSocketStreamReader::<false>::new(self, socket).map(|reader| reader.with_pool(pool))
    }
}
impl SocketPacketReading for ReadinessSelector {
    fn socket_packet_reader<'scheduler>(
        &'scheduler self,
        socket: &Self::Socket,
    ) -> io::Result<
        impl SocketPacketReader<
            Message: SocketReceiveMessageMut<Payload = base_scheduler::OwnedBuffer>,
        >
        + 'scheduler
        + use<'scheduler>,
    > {
        ReadinessSocketPacketReader::new(self, socket)
    }
    fn socket_packet_reader_with_pool<'scheduler>(
        &'scheduler self,
        socket: &Self::Socket,
        pool: Self::Pool,
    ) -> io::Result<
        impl SocketPacketReader<
            Message: SocketReceiveMessageMut<Payload = base_scheduler::OwnedBuffer>,
        >
        + 'scheduler
        + use<'scheduler>,
    > {
        ReadinessSocketPacketReader::new(self, socket).map(|reader| reader.with_pool(pool))
    }
}
impl SocketPacketWriting for ReadinessSelector {
    fn socket_packet_writer<'scheduler>(
        &'scheduler self,
        socket: &Self::Socket,
    ) -> io::Result<impl SocketPacketWriter + 'scheduler + use<'scheduler>> {
        ReadinessSocketPacketWriter::new(self, socket)
    }
}

impl SocketPacketBatchWriting for ReadinessSelector {
    fn socket_packet_batch_writer<'scheduler>(
        &'scheduler self,
        socket: &Self::Socket,
        capacity: usize,
    ) -> io::Result<impl SocketPacketBatchWriter + 'scheduler + use<'scheduler>> {
        ReadinessSocketPacketBatchWriter::new(self, socket, capacity)
    }
}

impl SocketPacketBatchReading for ReadinessSelector {
    fn socket_packet_batch_reader<'scheduler>(
        &'scheduler self,
        socket: &Self::Socket,
        capacity: usize,
    ) -> io::Result<impl SocketPacketBatchReader + 'scheduler + use<'scheduler>> {
        ReadinessSocketPacketBatchReader::new(self, socket, capacity)
    }
}
