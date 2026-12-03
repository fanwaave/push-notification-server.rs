//! Proposed protocol model, not a refinement proof of the current handler.
//! One durable job key, two competing workers, atomic journal transitions,
//! and an external authoritative terminal receipt when recovery is possible.
use std::collections::{BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Journal {
    Empty,
    Claimed,
    Recorded,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Local {
    Idle,
    Reserved(u8),
    Observed(u8),
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Settlement {
    Open,
    Ack,
    Term,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct State {
    journal: Journal,
    local: Local,
    dispatches: u8,
    result: bool,
    dlq: bool,
    settlement: Settlement,
}

const INITIAL: State = State {
    journal: Journal::Empty,
    local: Local::Idle,
    dispatches: 0,
    result: false,
    dlq: false,
    settlement: Settlement::Open,
};

#[derive(Clone, Copy, Debug)]
enum Action {
    Claim(u8),
    Dispatch(u8),
    Record(u8),
    Crash,
    RecoverEvidence,
    PublishResult,
    PublishDlq,
    FailStorage,
    FailResult,
    FailDlq,
    Ack,
    Term,
}

const ACTIONS: [Action; 15] = [
    Action::Claim(0),
    Action::Claim(1),
    Action::Dispatch(0),
    Action::Dispatch(1),
    Action::Record(0),
    Action::Record(1),
    Action::Crash,
    Action::RecoverEvidence,
    Action::PublishResult,
    Action::PublishDlq,
    Action::FailStorage,
    Action::FailResult,
    Action::FailDlq,
    Action::Ack,
    Action::Term,
];

fn step(s: State, action: Action) -> Option<State> {
    if s.settlement != Settlement::Open {
        return None;
    }
    match action {
        Action::Claim(worker) if s.journal == Journal::Empty => Some(State {
            journal: Journal::Claimed,
            local: Local::Reserved(worker),
            ..s
        }),
        Action::Dispatch(worker) if s.local == Local::Reserved(worker) => Some(State {
            local: Local::Observed(worker),
            dispatches: s.dispatches.checked_add(1)?,
            ..s
        }),
        Action::Record(worker) if s.local == Local::Observed(worker) => Some(State {
            journal: Journal::Recorded,
            local: Local::Idle,
            ..s
        }),
        Action::Crash => Some(State {
            local: Local::Idle,
            ..s
        }),
        // This is an explicit oracle assumption, not an inference from a
        // timeout: authoritative terminal evidence for this exact key exists.
        Action::RecoverEvidence
            if s.journal == Journal::Claimed && s.local == Local::Idle && s.dispatches == 1 =>
        {
            Some(State {
                journal: Journal::Recorded,
                ..s
            })
        }
        Action::PublishResult if s.journal == Journal::Recorded => {
            Some(State { result: true, ..s })
        }
        Action::PublishDlq if s.journal == Journal::Recorded => Some(State { dlq: true, ..s }),
        Action::FailStorage if s.journal != Journal::Recorded => Some(s),
        Action::FailResult | Action::FailDlq if s.journal == Journal::Recorded => Some(s),
        Action::Ack if s.result => Some(State {
            settlement: Settlement::Ack,
            ..s
        }),
        Action::Term if s.dlq => Some(State {
            settlement: Settlement::Term,
            ..s
        }),
        _ => None,
    }
}

fn invariant(s: State) -> bool {
    s.dispatches <= 1
        && (s.journal != Journal::Empty || s.dispatches == 0)
        && (s.journal != Journal::Recorded || s.dispatches == 1)
        && (s.local == Local::Idle || s.journal == Journal::Claimed)
        && (!matches!(s.local, Local::Reserved(_)) || s.dispatches == 0)
        && (!matches!(s.local, Local::Observed(_)) || s.dispatches == 1)
        && (!(s.result || s.dlq) || s.journal == Journal::Recorded)
        && (s.settlement != Settlement::Ack || s.result)
        && (s.settlement != Settlement::Term || s.dlq)
}

fn trace(actions: &[Action]) -> State {
    actions.iter().fold(INITIAL, |s, action| {
        step(s, *action).expect("witness transition must exist")
    })
}

#[test]
fn exhaustive_terminal_reconciliation_safety() {
    // Worklist mutation is isolated to the finite model checker, not the
    // service protocol. Every enabled transition is independently checked.
    let mut seen = BTreeSet::from([INITIAL]);
    let mut pending = VecDeque::from([INITIAL]);
    let mut edges = 0;
    while let Some(s) = pending.pop_front() {
        assert!(invariant(s), "invalid reachable state: {s:?}");
        for action in ACTIONS {
            if let Some(next) = step(s, action) {
                edges += 1;
                assert!(invariant(next), "{s:?} -> {action:?} -> {next:?}");
                assert!(next.journal >= s.journal);
                assert!(next.dispatches >= s.dispatches);
                assert!(!s.result || next.result);
                assert!(!s.dlq || next.dlq);
                assert_eq!(s.settlement, Settlement::Open);
                if seen.insert(next) {
                    pending.push_back(next);
                }
            }
        }
    }
    assert!(seen.len() >= 15 && edges >= 30, "vacuous exploration");
    assert!(seen.iter().any(|s| s.settlement == Settlement::Ack));
    assert!(seen.iter().any(|s| s.settlement == Settlement::Term));
    eprintln!(
        "terminal reconciliation: {} states, {edges} edges",
        seen.len()
    );
}

#[test]
fn crash_and_dual_publication_failure_witnesses() {
    use Action::*;
    let stranded = trace(&[Claim(0), Crash]);
    assert!(step(stranded, Claim(1)).is_none());
    assert!(step(stranded, Dispatch(1)).is_none());
    assert!(step(stranded, RecoverEvidence).is_none());
    let unknown = trace(&[Claim(0), Dispatch(0), FailStorage, Crash]);
    assert!(step(unknown, Claim(1)).is_none());
    assert!(step(unknown, Dispatch(1)).is_none());
    assert!(step(unknown, Ack).is_none());
    assert!(step(unknown, Term).is_none());
    let recovered = trace(&[
        Claim(0),
        Dispatch(0),
        FailStorage,
        Crash,
        RecoverEvidence,
        FailResult,
        FailDlq,
    ]);
    assert_eq!(recovered.journal, Journal::Recorded);
    assert!(step(recovered, Ack).is_none());
    assert!(step(recovered, Term).is_none());
    assert!(step(recovered, Claim(1)).is_none());
    let terminated = trace(&[
        Claim(1),
        Dispatch(1),
        Record(1),
        FailResult,
        FailDlq,
        Crash,
        PublishDlq,
        Term,
    ]);
    assert_eq!(terminated.settlement, Settlement::Term);
    assert_eq!(terminated.dispatches, 1);
    assert!(ACTIONS.iter().all(|a| step(terminated, *a).is_none()));
    let acked = trace(&[Claim(0), Dispatch(0), Record(0), PublishResult, Ack]);
    assert_eq!(acked.settlement, Settlement::Ack);
    assert!(step(trace(&[Claim(0)]), Dispatch(1)).is_none());
}

#[test]
fn negative_controls_reject_forged_receipts_and_duplicate_dispatch() {
    let recorded = trace(&[Action::Claim(0), Action::Dispatch(0), Action::Record(0)]);
    let corrupt = [
        State {
            dispatches: 2,
            ..recorded
        },
        State {
            settlement: Settlement::Term,
            ..recorded
        },
        State {
            settlement: Settlement::Ack,
            ..recorded
        },
        State {
            result: true,
            ..INITIAL
        },
        State {
            dlq: true,
            ..INITIAL
        },
        State {
            journal: Journal::Recorded,
            ..INITIAL
        },
    ];
    assert!(corrupt.into_iter().all(|s| !invariant(s)));
}
