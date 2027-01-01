// Released under the MIT License.
// Copyright, 2027, by Samuel Williams.

// Kani proofs of what the ring's completions carry, for every identifier and
// every address rather than the ones a test makes. Run them with
// `cargo kani -p base-scheduler-iouring`.

use super::monitor::{State, state_of, token_of};
use super::{CANCEL_TAG, Completed, NOTIFICATION_TAG, cancellation_of, decode, following};

// What `next_identifier` can hold: it starts at zero, and moves on by two
// while below `CANCEL_TAG - 2`.
fn issuable(identifier: u64) -> bool {
    identifier % 2 == 0 && identifier <= CANCEL_TAG - 2
}

// Every identifier `next_identifier` hands out, the one it held before it
// moved on, is even and below `CANCEL_TAG`, and it holds one it could still
// hand out until it runs out at `CANCEL_TAG - 2`.
#[kani::proof]
fn each_request_identifier_is_even_and_below_the_cancel_tag() {
    assert!(issuable(0));
    let identifier = kani::any_where(|identifier: &u64| issuable(*identifier));
    match following(identifier) {
        Some(next) => {
            assert!(issuable(next));
            assert!(identifier % 2 == 0 && identifier < CANCEL_TAG);
        }
        None => assert_eq!(identifier, CANCEL_TAG - 2),
    }
}

// Each completion's `user_data` decodes to what it names: a request's and its
// cancellation's, for every identifier `next_identifier` hands out; a
// monitor's and its cancellation's, for every aligned address below
// `CANCEL_TAG`, as user space's are; and the notification's. Decoding gives
// back a request's identifier, or a monitor's token and its state, and only
// the kind for a cancellation or the notification: no two kinds share a
// `user_data`, nor do two requests or two monitors.
#[kani::proof]
fn each_user_data_decodes_to_what_it_names() {
    let request =
        kani::any_where(|identifier: &u64| identifier % 2 == 0 && *identifier < CANCEL_TAG - 2);
    assert_eq!(decode(request), Completed::Request(request));
    assert_eq!(decode(cancellation_of(request)), Completed::Cancellation);

    let address = kani::any_where(|address: &u64| {
        *address != 0 && address % align_of::<State>() as u64 == 0 && *address < CANCEL_TAG
    });
    let state = address as *const State;
    let token = token_of(state);
    assert_eq!(decode(token), Completed::Monitor(token));
    assert_eq!(state_of(token), state);
    assert_eq!(
        decode(cancellation_of(token)),
        Completed::MonitorCancellation(token)
    );

    assert_eq!(decode(NOTIFICATION_TAG), Completed::Notification);
}
