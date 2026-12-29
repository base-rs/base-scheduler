// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::*;
use base_scheduler::HeapBufferPool;

// A payload range of a slot whose other bytes hold receive metadata, as a
// multishot receive's selected buffer does: the shape native addresses need.
struct Stored(OwnedBuffer, Range<usize>);
impl AsRef<[u8]> for Stored {
    fn as_ref(&self) -> &[u8] {
        &self.0.as_ref()[self.1.clone()]
    }
}
impl AsMut<[u8]> for Stored {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.0.as_mut()[self.1.clone()]
    }
}
// SAFETY: The range stays within the buffer's stable, initialized storage.
unsafe impl IoBuf for Stored {}
unsafe impl IoBufMut for Stored {}
impl MessageStorage for Stored {
    fn storage(&self) -> &[u8] {
        self.0.as_ref()
    }
}
impl NativeStorage for Stored {}

#[test]
fn native_addresses_decode_unaligned_ipv4_and_ipv6_metadata_without_exposing_it_as_payload() {
    let addresses = [
        "127.0.0.2:43210".parse().unwrap(),
        SocketAddrV6::new("fe80::1234".parse().unwrap(), 12345, 0x12345678, 9).into(),
    ];
    for expected in addresses {
        let address = socket2::SockAddr::from(expected);
        let pool = HeapBufferPool::new(1, 256).unwrap();
        let mut storage = pool.try_acquire().unwrap();
        storage.as_mut().fill(0xA5);
        let name = 1..1 + address.len() as usize;
        // SAFETY: SockAddr::from initializes the native address, whose reported length remains valid through this copy.
        let native = unsafe {
            std::slice::from_raw_parts(address.as_ptr().cast::<u8>(), address.len() as usize)
        };
        storage.as_mut()[name.clone()].copy_from_slice(native);
        storage.as_mut()[200..204].copy_from_slice(b"data");
        let payload = Stored(storage, 200..204);
        let mut message = IoUringReceiveMessage::native(
            payload,
            name,
            true,
            true,
            Some(base_scheduler::Ecn::Ce),
            Some(1200),
        );
        let pointer = message.payload().as_ptr();
        assert_eq!(message.payload(), b"data");
        let view = message.address().unwrap();
        assert_eq!(view.to_socket_address(), expected);
        drop(view);
        message.payload_mut()[0] = b'X';
        assert_eq!(message.address().unwrap().to_socket_address(), expected);
        assert!(message.truncated());
        assert!(message.control_truncated());
        assert_eq!(message.ecn(), Some(base_scheduler::Ecn::Ce));
        assert_eq!(message.segment_size(), Some(1200));
        let payload = message.into_payload();
        assert_eq!(payload.as_ref(), b"Xata");
        assert_eq!(payload.as_ref().as_ptr(), pointer);
        let frozen = payload.0.share().range(200..204);
        drop(pool);
        assert_eq!(frozen.as_ref(), b"Xata");
    }
}

#[test]
fn incomplete_empty_and_unsupported_native_addresses_have_no_ip_view() {
    for bytes in [&[][..], &[0], &[0, 0]] {
        assert!(AddressView::native(bytes).is_none());
    }
    for family in [libc::AF_INET, libc::AF_INET6] {
        assert!(AddressView::native(&(family as libc::sa_family_t).to_ne_bytes()).is_none());
    }
}

#[test]
fn portable_metadata_and_empty_payloads_use_the_same_message_contract() {
    for address in [None, Some("127.0.0.1:1234".parse().unwrap())] {
        let pool = HeapBufferPool::new(1, 8).unwrap();
        let mut payload = pool.try_acquire().unwrap();
        payload.truncate(0);
        let message = IoUringReceiveMessage::portable(OwnedSocketReceiveMessage::new(
            base_scheduler::SocketReceiveResult {
                bytes: 0,
                address,
                truncated: false,
                control_truncated: false,
                ecn: address.map(|_| base_scheduler::Ecn::Ect0),
                segment_size: address.map(|_| 1200),
                closed: false,
            },
            payload,
        ));
        // A message built from a portable result keeps its marking and segment size.
        assert_eq!(message.ecn(), address.map(|_| base_scheduler::Ecn::Ect0));
        assert_eq!(message.segment_size(), address.map(|_| 1200));
        assert_eq!(
            message.address().map(|view| view.to_socket_address()),
            address
        );
        assert!(!message.truncated());
        assert!(!message.control_truncated());
        assert!(message.payload().is_empty());
        let payload = message.into_payload();
        assert!(payload.as_ref().is_empty());
        // A pool buffer's storage is its window alone.
        assert_eq!(MessageStorage::storage(&payload), payload.data());
    }
}
