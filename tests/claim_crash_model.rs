//! Bounded model of initial claim publication, not a filesystem power-cut test.
use std::collections::{BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Phase {
    Idle,
    Staged,
    Linked,
    Synced,
    Done,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct State {
    workers: [Phase; 2],
    linked: bool,
    durable: bool,
    grants: u8,
}

const INITIAL: State = State {
    workers: [Phase::Idle; 2],
    linked: false,
    durable: false,
    grants: 0,
};

#[derive(Clone, Copy, Debug)]
enum Action {
    Stage(usize),
    Link(usize),
    Sync(usize),
    Grant(usize),
    CrashRetain,
    CrashLoseUnsynced,
}

const ACTIONS: [Action; 10] = [
    Action::Stage(0),
    Action::Stage(1),
    Action::Link(0),
    Action::Link(1),
    Action::Sync(0),
    Action::Sync(1),
    Action::Grant(0),
    Action::Grant(1),
    Action::CrashRetain,
    Action::CrashLoseUnsynced,
];

fn advance(s: State, action: Action, unsafe_early_grant: bool) -> Option<State> {
    // Local copies are model state, not production-owned mutable memory.
    let mut next = s;
    match action {
        Action::Stage(w) if s.workers[w] == Phase::Idle => {
            next.workers[w] = Phase::Staged;
        }
        Action::Link(w) if s.workers[w] == Phase::Staged => {
            if s.linked {
                next.workers[w] = Phase::Done;
            } else {
                next.linked = true;
                next.workers[w] = Phase::Linked;
            }
        }
        Action::Sync(w) if s.workers[w] == Phase::Linked => {
            next.durable = true;
            next.workers[w] = Phase::Synced;
        }
        Action::Grant(w)
            if s.workers[w] == Phase::Synced
                || (unsafe_early_grant && s.workers[w] == Phase::Linked) =>
        {
            next.grants = s.grants.checked_add(1)?;
            next.workers[w] = Phase::Done;
        }
        Action::CrashRetain => {
            next.workers = [Phase::Idle; 2];
        }
        Action::CrashLoseUnsynced if !s.durable => {
            next.workers = [Phase::Idle; 2];
            next.linked = false;
        }
        _ => return None,
    }
    Some(next)
}

fn safe(s: State) -> bool {
    s.grants <= 1 && (!s.durable || s.linked) && (s.grants == 0 || s.durable)
}

#[test]
fn exhaust_two_worker_claim_crash_histories() {
    let mut seen = BTreeSet::from([INITIAL]);
    let mut queue = VecDeque::from([INITIAL]);
    let mut edges = 0;
    while let Some(s) = queue.pop_front() {
        assert!(safe(s), "invalid state: {s:?}");
        for action in ACTIONS {
            if let Some(next) = advance(s, action, false) {
                edges += 1;
                assert!(safe(next), "{s:?} -> {action:?} -> {next:?}");
                assert!(!s.durable || next.durable);
                assert!(next.grants >= s.grants);
                if seen.insert(next) {
                    queue.push_back(next);
                }
            }
        }
    }
    assert!(seen.len() >= 20 && edges >= 40, "vacuous model");
    assert!(seen.iter().any(|s| s.grants == 1));
    assert!(seen.iter().any(|s| s.durable && s.grants == 0));
    assert!(seen.iter().any(|s| s.linked && !s.durable));
    eprintln!("claim crash model: {} states, {edges} edges", seen.len());
}

#[test]
fn early_grant_mutation_has_duplicate_dispatch_counterexample() {
    use Action::*;
    let mut state = INITIAL;
    for action in [
        Stage(0),
        Link(0),
        Grant(0),
        CrashLoseUnsynced,
        Stage(1),
        Link(1),
        Sync(1),
        Grant(1),
    ] {
        state = advance(state, action, true).expect("mutant witness");
    }
    assert_eq!(state.grants, 2);
    assert!(!safe(state));
    let linked = advance(
        advance(INITIAL, Stage(0), false).unwrap(),
        Link(0),
        false,
    )
    .unwrap();
    assert!(advance(linked, Grant(0), false).is_none());
}
