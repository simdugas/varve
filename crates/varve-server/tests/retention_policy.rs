use std::time::Duration;

use varve_server::retention::{Actions, Policy, evaluate};
use varve_server::storage::SegmentInfo;

const SEC: i64 = 1_000_000;

fn closed(base: u64, bytes: u64, oldest: i64, newest: i64) -> SegmentInfo {
    SegmentInfo {
        base_offset: base,
        bytes,
        oldest_ts: Some(oldest * SEC),
        newest_ts: Some(newest * SEC),
        closed: true,
    }
}

fn active(base: u64, bytes: u64, oldest: Option<i64>, newest: Option<i64>) -> SegmentInfo {
    SegmentInfo {
        base_offset: base,
        bytes,
        oldest_ts: oldest.map(|t| t * SEC),
        newest_ts: newest.map(|t| t * SEC),
        closed: false,
    }
}

fn by_bytes(n: u64) -> Policy {
    Policy {
        max_bytes: Some(n),
        max_age: None,
    }
}

fn by_age(secs: u64) -> Policy {
    Policy {
        max_bytes: None,
        max_age: Some(Duration::from_secs(secs)),
    }
}

const NOTHING: Actions = Actions {
    drop_before: None,
    roll: false,
};

fn log() -> Vec<SegmentInfo> {
    vec![
        closed(0, 100, 0, 9),
        closed(10, 100, 10, 19),
        closed(20, 100, 20, 29),
        closed(30, 100, 30, 39),
        active(40, 50, Some(40), Some(45)),
    ]
}

#[test]
fn no_policy_never_acts() {
    let p = Policy {
        max_bytes: None,
        max_age: None,
    };
    assert_eq!(evaluate(&log(), &p, 1_000_000 * SEC), NOTHING);
}

#[test]
fn size_drops_the_oldest_closed_segments_until_the_total_fits() {
    let a = evaluate(&log(), &by_bytes(250), 0);
    assert_eq!(a.drop_before, Some(20));
    assert!(!a.roll);
    assert_eq!(evaluate(&log(), &by_bytes(450), 0), NOTHING);
    assert_eq!(evaluate(&log(), &by_bytes(449), 0).drop_before, Some(10));
}

#[test]
fn size_never_drops_the_active_segment_so_overshoot_is_bounded_by_it() {
    let a = evaluate(&log(), &by_bytes(10), 0);
    assert_eq!(a.drop_before, Some(40), "every closed segment goes");
    let a = evaluate(&[active(0, 500, Some(0), Some(1))], &by_bytes(10), 0);
    assert_eq!(a, NOTHING);
}

#[test]
fn age_drops_closed_segments_whose_newest_batch_is_too_old() {
    assert_eq!(
        evaluate(&log(), &by_age(15), 35 * SEC).drop_before,
        Some(20)
    );
    assert_eq!(
        evaluate(&log(), &by_age(16), 35 * SEC).drop_before,
        Some(10)
    );
}

#[test]
fn age_is_measured_from_the_newest_batch_not_the_oldest() {
    let segs = [closed(0, 10, 0, 99), active(10, 10, Some(100), Some(100))];
    assert_eq!(evaluate(&segs, &by_age(10), 100 * SEC), NOTHING);
}

#[test]
fn age_rolls_the_active_segment_once_its_oldest_data_is_too_old() {
    let segs = [active(0, 10, Some(0), Some(50))];
    let a = evaluate(&segs, &by_age(30), 40 * SEC);
    assert_eq!(
        a,
        Actions {
            drop_before: None,
            roll: true
        }
    );
    assert_eq!(evaluate(&segs, &by_age(30), 30 * SEC), NOTHING);
    let empty = [active(0, 0, None, None)];
    assert_eq!(evaluate(&empty, &by_age(1), 1_000 * SEC), NOTHING);
}

#[test]
fn a_low_traffic_topic_expires_entirely_after_a_roll_and_a_drop() {
    let segs = [active(0, 10, Some(0), Some(5))];
    assert!(evaluate(&segs, &by_age(60), 70 * SEC).roll);
    let segs = [closed(0, 10, 0, 5), active(3, 0, None, None)];
    let a = evaluate(&segs, &by_age(60), 100 * SEC);
    assert_eq!(a.drop_before, Some(3));
    assert!(!a.roll);
}

#[test]
fn size_and_age_together_drop_the_union() {
    let p = Policy {
        max_bytes: Some(350),
        max_age: Some(Duration::from_secs(5)),
    };
    assert_eq!(evaluate(&log(), &p, 25 * SEC).drop_before, Some(20));
    assert_eq!(evaluate(&log(), &p, 0).drop_before, Some(10));
}

#[test]
fn a_backwards_clock_drops_nothing_by_age() {
    assert_eq!(evaluate(&log(), &by_age(1), -100 * SEC), NOTHING);
}

#[test]
fn a_closed_segment_without_timestamps_stops_age_retention_but_not_size() {
    let mut segs = log();
    segs[1].oldest_ts = None;
    segs[1].newest_ts = None;
    assert_eq!(
        evaluate(&segs, &by_age(1), 1_000 * SEC).drop_before,
        Some(10)
    );
    assert_eq!(evaluate(&segs, &by_bytes(250), 0).drop_before, Some(20));
}
