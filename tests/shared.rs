// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler::{IoBuf, Shared};
use std::{
    ops::Bound,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
};

#[test]
fn every_owner_is_shared_without_a_copy() {
    let vector = b"vector".to_vec();
    let address = vector.as_ptr();
    assert_eq!(Shared::from(vector).as_ptr(), address);
    let slice: Arc<[u8]> = Arc::from(&b"slice"[..]);
    assert_eq!(Shared::from(slice.clone()).as_ptr(), slice.as_ptr());
    let held = Arc::new(b"held".to_vec());
    assert_eq!(Shared::from(held.clone()).as_ptr(), held.as_ptr());
    let text = String::from("text");
    let address = text.as_ptr();
    assert_eq!(Shared::from(text).as_ptr(), address);
    assert_eq!(Shared::from("static"), b"static");
    assert_eq!(Shared::from(&b"array"[..]), &b"array"[..]);
    assert_eq!(Shared::from(b"array"), Shared::from_static(b"array"));
    assert!(Shared::default().is_empty());
}

// An owner returning other bytes on each call, as a careless `AsRef` might.
struct Shifting {
    calls: Mutex<usize>,
    bytes: [Vec<u8>; 2],
}

impl AsRef<[u8]> for Shifting {
    fn as_ref(&self) -> &[u8] {
        let mut calls = self.calls.lock().unwrap();
        *calls += 1;
        &self.bytes[*calls % 2]
    }
}

#[test]
fn an_owner_s_bytes_are_those_it_returned_first() {
    let owner = Arc::new(Shifting {
        calls: Mutex::new(0),
        bytes: [b"even".to_vec(), b"odd".to_vec()],
    });
    let shared = Shared::from_owner(owner.clone());
    assert_eq!(shared, b"odd");
    let _ = (*owner).as_ref();
    assert_eq!(shared.clone(), b"odd");
}

#[test]
fn ranges_share_the_owner() {
    let mut shared = Shared::from(b"0123456789".to_vec());
    let front = shared.split_to(3);
    assert_eq!(front, b"012");
    assert_eq!(shared, b"3456789");
    shared.advance(1);
    shared.truncate(4);
    assert_eq!(shared, b"4567");
    shared.truncate(10);
    assert_eq!(shared.len(), 4);
    assert_eq!(shared.range(1..3), b"56");
    assert_eq!(shared.range(..=1), b"45");
    assert_eq!(shared.range((Bound::Excluded(0), Bound::Unbounded)), b"567");
    assert_eq!(shared.range(..).as_ptr(), shared.as_ptr());
    for range in [
        (Bound::Included(3), Bound::Excluded(2)),
        (Bound::Included(0), Bound::Included(4)),
        (Bound::Excluded(usize::MAX), Bound::Unbounded),
        (Bound::Unbounded, Bound::Included(usize::MAX)),
    ] {
        let shared = shared.clone();
        assert!(catch_unwind(AssertUnwindSafe(move || shared.range(range))).is_err());
    }
    let mut short = shared.clone();
    assert!(catch_unwind(AssertUnwindSafe(move || short.advance(5))).is_err());
}

#[test]
fn unshared_vectors_are_mutable_and_taken_back() {
    let vector = b"mutable".to_vec();
    let address = vector.as_ptr();
    let mut shared = Shared::from(vector);
    shared.advance(1);
    shared.as_mut_slice().unwrap()[0] = b'U';
    assert_eq!(shared, b"Utable");
    let clone = shared.clone();
    assert!(shared.as_mut_slice().is_none());
    drop(clone);
    assert!(Shared::from_static(b"static").as_mut_slice().is_none());
    // A whole vector nothing else shares is taken back without a copy.
    let whole = Shared::from(b"whole".to_vec());
    let address_whole = whole.as_ptr();
    let taken = whole.into_vec();
    assert_eq!(taken.as_ptr(), address_whole);
    // A shared or partial one is copied.
    let whole = Shared::from(b"whole".to_vec());
    let other = whole.clone();
    assert_eq!(whole.into_vec(), b"whole");
    assert_eq!(other.range(1..).into_vec(), b"hole");
    assert_eq!(Shared::from_static(b"static").into_vec(), b"static");
    let copied = shared.into_vec();
    assert_ne!(copied.as_ptr(), address);
}

#[test]
fn shared_bytes_compare_and_print_as_bytes() {
    let shared = Shared::from(b"abc".to_vec());
    assert_eq!(shared, Shared::from_static(b"abc"));
    assert_eq!(shared, b"abc"[..]);
    assert_eq!(shared, &b"abc"[..]);
    assert_eq!(shared, b"abc".to_vec());
    assert_eq!(format!("{shared:?}"), "Shared([97, 98, 99])");
    assert_eq!(shared.as_ref(), b"abc");
}

#[test]
fn shared_bytes_are_owned_io_buffers_across_threads() {
    fn stable<B: IoBuf>(buffer: B) -> B {
        buffer
    }
    let shared = Shared::from(vec![1; 64]);
    let address = shared.as_ptr();
    let moved = std::thread::spawn(move || stable(shared)).join().unwrap();
    assert_eq!(moved.as_ptr(), address);
}
