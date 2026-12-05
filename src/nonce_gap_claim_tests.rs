//! Gap claims: a claim takes only a released gap, never the high-water mark,
//! and returns to the gap set when released before or after a rejected broadcast.
//! Deps: NonceTracker and ReservedNonce from the parent module.

use super::*;

/// Tracker at 10 with 10..=13 reserved and 11 and 12 released as gaps.
fn tracker_with_gaps() -> (Arc<NonceTracker>, Vec<ReservedNonce>) {
    let tracker = Arc::new(NonceTracker::new(10));
    let mut held: Vec<ReservedNonce> = (0..4).map(|_| tracker.reserve()).collect();
    held[1].release();
    held[2].release();
    assert_eq!(tracker.gap_count(), 2);
    (tracker, held)
}

#[test]
fn claims_the_lowest_gap_in_range_and_never_the_high_water_mark() {
    let (tracker, _held) = tracker_with_gaps();

    let mut first = tracker.reserve_gap_in(0..13).expect("gap 11");
    assert_eq!(first.nonce(), 11);
    assert!(
        tracker.reserve_gap_in(13..100).is_none(),
        "no gap at or above 13"
    );
    let mut second = tracker.reserve_gap_in(12..13).expect("gap 12");
    assert_eq!(second.nonce(), 12);
    assert!(tracker.reserve_gap_in(0..u64::MAX).is_none());

    assert_eq!(tracker.peek(), 14, "a claim never advances the counter");
    assert_eq!(tracker.gap_count(), 0);
    assert!(first.commit());
    assert!(second.commit());
}

#[test]
fn a_released_claim_goes_back_to_the_gap_set() {
    let (tracker, _held) = tracker_with_gaps();
    let pending = tracker.pending_count();

    let mut claim = tracker.reserve_gap_in(0..13).expect("gap 11");
    assert_eq!(
        tracker.pending_count(),
        pending + 1,
        "a claim is a reservation"
    );
    assert!(claim.release());

    assert_eq!(tracker.pending_count(), pending);
    assert_eq!(tracker.gap_count(), 2);
    assert_eq!(tracker.effective_next_nonce(), 11);
}

#[test]
fn a_rejected_broadcast_of_a_claim_goes_back_to_the_gap_set() {
    let (tracker, _held) = tracker_with_gaps();

    let mut claim = tracker.reserve_gap_in(11..12).expect("gap 11");
    assert!(claim.mark_broadcasting());
    assert!(claim.release_rejected_broadcast());

    assert_eq!(tracker.effective_next_nonce(), 11);
    assert_eq!(
        tracker.reserve().nonce(),
        11,
        "the next reservation reuses it"
    );
}

#[test]
fn a_committed_claim_leaves_no_gap_behind() {
    let (tracker, _held) = tracker_with_gaps();

    let mut claim = tracker.reserve_gap_in(11..12).expect("gap 11");
    assert!(claim.mark_broadcasting());
    assert!(claim.commit());
    drop(claim);

    assert_eq!(tracker.effective_next_nonce(), 12);
    assert_eq!(tracker.gap_count(), 1);
}
