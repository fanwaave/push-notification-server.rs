//! Proposed atomic retry fence; no production retry grants.
//! Authoritative no-effect evidence is an external oracle. Contradictory
//! evidence after reservation quarantines the key; it cannot undo an effect.
use std::collections::{BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Phase {
    Claimed,
    Reviewed,
    Reserved,
    Dispatched,
    Terminal,
    Quarantined,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct State {
    phase: Phase,
    snapshots: u8,
    owner: u8,
    grants: u8,
    dispatches: u8,
}

const INITIAL: State = State {
    phase: Phase::Claimed,
    snapshots: 0,
    owner: 0,
    grants: 0,
    dispatches: 0,
};

fn successors(s: State, stale_grant: bool) -> Vec<(State, bool)> {
    use Phase::*;
    let mut next = Vec::new();
    if s.phase == Claimed {
        next.push((
            State {
                phase: Reviewed,
                ..s
            },
            false,
        ));
    }
    if matches!(s.phase, Claimed | Reviewed) {
        next.push((
            State {
                phase: Terminal,
                owner: 0,
                ..s
            },
            false,
        ));
    }
    if matches!(s.phase, Reserved | Dispatched) {
        next.push((
            State {
                phase: Quarantined,
                owner: 0,
                ..s
            },
            false,
        ));
    }
    for worker in 1..=2 {
        let bit = 1 << (worker - 1);
        if s.phase == Reviewed && s.snapshots & bit == 0 {
            next.push((
                State {
                    snapshots: s.snapshots | bit,
                    ..s
                },
                false,
            ));
        }
        // A snapshot is not a grant. The atomic transition must still see
        // Reviewed at its linearization point, and may succeed only once.
        if s.snapshots & bit != 0
            && (s.phase == Reviewed || (stale_grant && s.grants < 2 && s.phase != Claimed))
        {
            next.push((
                State {
                    phase: Reserved,
                    snapshots: s.snapshots & !bit,
                    owner: worker,
                    grants: s.grants + 1,
                    ..s
                },
                true,
            ));
        }
    }
    if s.phase == Reserved && s.owner != 0 {
        next.push((
            State {
                phase: Dispatched,
                owner: 0,
                dispatches: s.dispatches + 1,
                ..s
            },
            false,
        ));
    }
    if s.snapshots != 0 || s.owner != 0 {
        next.push((
            State {
                snapshots: 0,
                owner: 0,
                ..s
            },
            false,
        ));
    }
    next
}

fn safe(s: State) -> bool {
    s.grants <= 1 && s.dispatches <= 1 && s.dispatches <= s.grants
}

fn explore(stale_grant: bool) -> (BTreeSet<State>, usize, usize, usize) {
    let mut seen = BTreeSet::from([INITIAL]);
    let mut queue = VecDeque::from([INITIAL]);
    let mut edges = 0;
    let mut violations = 0;
    let mut stale = 0;
    while let Some(s) = queue.pop_front() {
        for (n, grant) in successors(s, stale_grant) {
            edges += 1;
            let stale_transition = grant && s.phase != Phase::Reviewed;
            stale += usize::from(stale_transition);
            violations += usize::from(!safe(n) || stale_transition);
            if seen.insert(n) {
                queue.push_back(n);
            }
        }
    }
    (seen, edges, violations, stale)
}

#[test]
fn atomic_fence_rejects_stale_reservations_and_duplicate_grants() {
    let (states, edges, violations, stale) = explore(false);
    assert_eq!((states.len(), edges, violations, stale), (23, 42, 0, 0));
    assert!(states.iter().copied().all(safe));
    assert!(states.iter().any(|s| s.dispatches == 1));
    assert!(
        states
            .iter()
            .any(|s| s.phase == Phase::Terminal && s.snapshots != 0)
    );
    assert!(states.iter().any(|s| s.phase == Phase::Quarantined));
    assert!(
        states
            .iter()
            .any(|s| s.phase == Phase::Reserved && s.owner == 0)
    );
}

#[test]
fn stale_snapshot_mutation_exposes_counterexamples() {
    let (states, edges, violations, stale) = explore(true);
    assert_eq!((states.len(), edges, violations, stale), (34, 70, 28, 12));
    assert!(states.iter().any(|s| s.grants > 1));
}
