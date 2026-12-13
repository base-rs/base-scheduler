// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use base_scheduler::{IoBuf, SharedBytes};
use std::{
    ops::Bound,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
};

#[test]
fn every_owner_is_shared_without_a_copy() {
    let vector = b"vector".to_vec();
    let address = vector.as_ptr();
    assert_eq!(SharedBytes::from(vector).as_ptr(), address);
    let slice: Arc<[u8]> = Arc::from(&b"slice"[..]);
    assert_eq!(SharedBytes::from(slice.clone()).as_ptr(), slice.as_ptr());
    let held = Arc::new(b"held".to_vec());
    assert_eq!(SharedBytes::from(held.clone()).as_ptr(), held.as_ptr());
    let text = String::from("text");
    let address = text.as_ptr();
    assert_eq!(SharedBytes::from(text).as_ptr(), address);
    assert_eq!(SharedBytes::from("static"), b"static");
    assert_eq!(SharedBytes::from(&b"array"[..]), &b"array"[..]);
    assert_eq!(
        SharedBytes::from(b"array"),
        SharedBytes::from_static(b"array")
    );
    assert!(SharedBytes::default().is_empty());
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
    let shared = SharedBytes::from_owner(owner.clone());
    assert_eq!(shared, b"odd");
    let _ = (*owner).as_ref();
    assert_eq!(shared.clone(), b"odd");
}

#[test]
fn ranges_share_the_owner() {
    let mut shared = SharedBytes::from(b"0123456789".to_vec());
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
    let mut shared = SharedBytes::from(vector);
    shared.advance(1);
    shared.as_mut_slice().unwrap()[0] = b'U';
    assert_eq!(shared, b"Utable");
    let clone = shared.clone();
    assert!(shared.as_mut_slice().is_none());
    drop(clone);
    let static_bytes = SharedBytes::from_static(b"static");
    assert_eq!(static_bytes.clone(), static_bytes);
    assert!(SharedBytes::from_static(b"static").as_mut_slice().is_none());
    // A whole vector nothing else shares is taken back without a copy.
    let whole = SharedBytes::from(b"whole".to_vec());
    let address_whole = whole.as_ptr();
    let taken = whole.into_vec();
    assert_eq!(taken.as_ptr(), address_whole);
    // A shared or partial one is copied.
    let whole = SharedBytes::from(b"whole".to_vec());
    let other = whole.clone();
    assert_eq!(whole.into_vec(), b"whole");
    assert_eq!(other.range(1..).into_vec(), b"hole");
    assert_eq!(SharedBytes::from_static(b"static").into_vec(), b"static");
    let copied = shared.into_vec();
    assert_ne!(copied.as_ptr(), address);
}

#[test]
fn shared_bytes_compare_and_print_as_bytes() {
    let shared = SharedBytes::from(b"abc".to_vec());
    assert_eq!(shared, SharedBytes::from_static(b"abc"));
    assert_eq!(shared, b"abc"[..]);
    assert_eq!(shared, &b"abc"[..]);
    assert_eq!(shared, b"abc".to_vec());
    assert_eq!(format!("{shared:?}"), "SharedBytes([97, 98, 99])");
    assert_eq!(shared.as_ref(), b"abc");
}

#[test]
fn shared_bytes_are_owned_io_buffers_across_threads() {
    fn stable<B: IoBuf>(buffer: B) -> B {
        buffer
    }
    let shared = SharedBytes::from(vec![1; 64]);
    let address = shared.as_ptr();
    let moved = std::thread::spawn(move || stable(shared)).join().unwrap();
    assert_eq!(moved.as_ptr(), address);
}

#[test]
fn shared_bytes_hash_and_compare_as_their_bytes_either_way() {
    use std::{
        collections::hash_map::DefaultHasher,
        hash::{Hash, Hasher},
    };
    let hash = |value: &dyn Fn(&mut DefaultHasher)| {
        let mut hasher = DefaultHasher::new();
        value(&mut hasher);
        hasher.finish()
    };
    let shared = SharedBytes::from(Box::<[u8]>::from(&b"abc"[..]));
    assert_eq!(
        hash(&|state| shared.hash(state)),
        hash(&|state| b"abc"[..].hash(state))
    );
    assert_eq!(b"abc"[..], shared);
    assert_eq!(&b"abc"[..], shared);
    assert_eq!(b"abc".to_vec(), shared);
    assert_eq!(*b"abc", shared);
    assert_eq!(shared, *b"abc");
    let mut foreign = SharedBytes::from_owner(Arc::new(String::from("text")));
    assert!(foreign.as_mut_slice().is_none());
    let mut slice = SharedBytes::from(Arc::<[u8]>::from(&b"slice"[..]));
    assert!(slice.as_mut_slice().is_none());
    assert_eq!(slice.clone(), b"slice");
}
