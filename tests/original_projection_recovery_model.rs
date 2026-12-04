//! Bounded original-message projection recovery model. A trusted accepted
//! receipt is an explicit assumption; no provider retry is authorized.
//! Broker acknowledgment loss can leave a stored projection without proof.
use std::collections::{BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mutation {
    None,
    Regrant,
    LateClaim,
    EarlyAck,
}

// delivery, journal (0 empty/1 claimed/2 accepted), volatile phase,
// provider calls, stored output records, confirmed publication, source ack.
type State = [u8; 7];

fn successors(s: State, limit: u8, mutation: Mutation) -> Vec<(State, bool)> {
    let [d, c, l, calls, stored, confirmed, ack] = s;
    if ack != 0 {
        return Vec::new();
    }
    let mut next = Vec::new();
    // Phase 1 receives source delivery; 2 owns claim; 3 invoked provider;
    // 4 can project accepted receipt; 5 has confirmed output publication.
    if l == 0 && d < limit {
        next.push(([d + 1, c, 1, calls, stored, 0, 0], false));
    }
    if l == 1
        && ((c == 0 && (d == 1 || mutation == Mutation::LateClaim))
            || (c == 1 && mutation == Mutation::Regrant))
    {
        next.push(([d, 1, 2, calls, stored, 0, 0], d != 1));
    }
    if l == 1 && c == 2 {
        next.push(([d, c, 4, calls, stored, 0, 0], false));
    }
    if l == 2 && calls < 2 {
        next.push(([d, c, 3, calls + 1, stored, 0, 0], false));
    }
    if l == 3 {
        next.push(([d, 2, 4, calls, stored, 0, 0], false));
    }
    if l == 4 && stored < limit {
        // Server may store the event but the client may lose its puback.
        next.push(([d, c, 0, calls, stored + 1, 0, 0], false));
        next.push(([d, c, 5, calls, stored + 1, 1, 0], false));
    }
    if l == 5 || (l == 4 && mutation == Mutation::EarlyAck) {
        next.push(([d, c, 0, calls, stored, confirmed, 1], false));
    }
    if l != 0 {
        // Crash/failure loses volatile phase, not durable evidence.
        next.push(([d, c, 0, calls, stored, 0, 0], false));
    }
    next
}

fn safe(s: State) -> bool {
    let [_, journal, _, calls, stored, confirmed, ack] = s;
    calls <= 1 && (ack == 0 || (journal == 2 && stored > 0 && confirmed == 1))
}

fn explore(limit: u8, mutation: Mutation) -> (BTreeSet<State>, usize, usize) {
    let initial = [0; 7];
    let mut seen = BTreeSet::from([initial]);
    let mut queue = VecDeque::from([initial]);
    let mut edges = 0;
    let mut violations = 0;
    while let Some(s) = queue.pop_front() {
        for (n, late_claim) in successors(s, limit, mutation) {
            edges += 1;
            violations += usize::from(!safe(n) || late_claim);
            if seen.insert(n) {
                queue.push_back(n);
            }
        }
    }
    (seen, edges, violations)
}

#[test]
fn original_projection_recovery_preserves_one_provider_call_and_ack_order() {
    for (limit, expected) in [(2, (29, 34)), (3, (51, 64)), (16, (792, 1182))] {
        let (states, edges, violations) = explore(limit, Mutation::None);
        assert_eq!((states.len(), edges), expected);
        assert_eq!(violations, 0);
        assert!(states.iter().copied().all(safe));
        assert!(states.iter().any(|s| s[0] > 1 && s[6] == 1));
        assert!(
            states
                .iter()
                .any(|s| s[0] == limit && s[2] == 0 && s[6] == 0)
        );
        assert!(states.iter().any(|s| s[4] > 1));
    }
    for limit in 2..=16 {
        assert_eq!(explore(limit, Mutation::None).2, 0);
    }
}

#[test]
fn projection_recovery_mutations_expose_counterexamples() {
    for (mutation, expected) in [
        (Mutation::Regrant, (79, 109, 35)),
        (Mutation::LateClaim, (55, 74, 2)),
        (Mutation::EarlyAck, (57, 70, 6)),
    ] {
        let (states, edges, violations) = explore(3, mutation);
        assert_eq!((states.len(), edges, violations), expected, "{mutation:?}");
    }
}
