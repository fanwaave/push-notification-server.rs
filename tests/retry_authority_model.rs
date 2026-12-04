//! Bounded two-attempt protocol proposal. Authoritative no-effect evidence
//! is an explicit oracle; a timeout or transient failure cannot supply it.
use std::collections::{BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Journal {
    Empty,
    Claimed,
    NoEffect,
    Accepted,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Local {
    Idle,
    Reserved(usize),
    Dispatched(usize),
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct State {
    journal: [Journal; 2],
    local: Local,
    calls: [u8; 2],
    accepted: u8,
}

const INITIAL: State = State {
    journal: [Journal::Empty; 2],
    local: Local::Idle,
    calls: [0; 2],
    accepted: 0,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mutation {
    None,
    AmbiguousRetry,
    Regrant,
    RetryAfterAccepted,
}

fn successors(s: State, mutation: Mutation) -> Vec<State> {
    let mut next = Vec::new();
    if s.journal[0] == Journal::Empty {
        next.push(State {
            journal: [Journal::Claimed, s.journal[1]],
            local: Local::Reserved(0),
            ..s
        });
    }
    let first = s.journal[0];
    if s.journal[1] == Journal::Empty
        && (first == Journal::NoEffect
            || (mutation == Mutation::AmbiguousRetry && first == Journal::Claimed)
            || (mutation == Mutation::RetryAfterAccepted && first == Journal::Accepted))
    {
        next.push(State {
            journal: [first, Journal::Claimed],
            local: Local::Reserved(1),
            ..s
        });
    }
    if let Local::Reserved(i) = s.local {
        if s.calls[i] < 2 {
            let mut calls = s.calls;
            calls[i] += 1;
            next.push(State {
                local: Local::Dispatched(i),
                calls,
                ..s
            });
        }
    }
    if let Local::Dispatched(i) = s.local {
        for evidence in [Journal::NoEffect, Journal::Accepted] {
            let mut journal = s.journal;
            journal[i] = evidence;
            next.push(State {
                journal,
                local: Local::Idle,
                accepted: s.accepted + u8::from(evidence == Journal::Accepted),
                ..s
            });
        }
    }
    if s.local != Local::Idle {
        next.push(State {
            local: Local::Idle,
            ..s
        });
    }
    if mutation == Mutation::Regrant && first == Journal::Claimed && s.local == Local::Idle {
        next.push(State {
            local: Local::Reserved(0),
            ..s
        });
    }
    next
}

fn safe(s: State) -> bool {
    s.calls.iter().all(|&n| n <= 1)
        && s.accepted <= 1
        && (s.calls[1] == 0 || s.journal[0] == Journal::NoEffect)
}

fn explore(mutation: Mutation) -> (BTreeSet<State>, usize, usize) {
    let mut seen = BTreeSet::from([INITIAL]);
    let mut queue = VecDeque::from([INITIAL]);
    let mut edges = 0;
    let mut violations = 0;
    while let Some(s) = queue.pop_front() {
        for next in successors(s, mutation) {
            edges += 1;
            violations += usize::from(!safe(next));
            if seen.insert(next) {
                queue.push_back(next);
            }
        }
    }
    (seen, edges, violations)
}

#[test]
fn bounded_retry_requires_authoritative_no_effect() {
    let (states, edges, violations) = explore(Mutation::None);
    assert_eq!((states.len(), edges, violations), (13, 12, 0));
    assert!(states.iter().copied().all(safe));
    assert!(states.iter().any(|s| s.calls == [1, 1]));
    assert!(states.iter().any(|s| {
        s.journal[0] == Journal::Claimed && s.local == Local::Idle && s.calls[0] == 1
    }));
    assert!(states.iter().any(|s| s.journal[1] == Journal::Accepted));
}

#[test]
fn retry_authority_mutations_are_nonvacuously_rejected() {
    for (mutation, expected) in [
        (Mutation::AmbiguousRetry, (25, 26, 8)),
        (Mutation::Regrant, (25, 27, 12)),
        (Mutation::RetryAfterAccepted, (19, 18, 4)),
    ] {
        let (states, edges, violations) = explore(mutation);
        assert_eq!((states.len(), edges, violations), expected, "{mutation:?}");
        assert!(states.iter().any(|s| !safe(*s)));
    }
}
