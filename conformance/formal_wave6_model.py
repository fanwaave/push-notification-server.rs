#!/usr/bin/env python3
"""Exhaustive finite *abstract* JetStream disposition model, NOT runtime proof.

Checks result-before-Ack, durable dead-letter-before-Term, redaction,
retry exhaustion, and both result/DLQ publication failures. The service
may deliver to a provider more than once: this is NOT an exactly-once proof.
A retryable provider outcome may become accepted on a fresh delivery.
This remains an idealized ordering contract, not a refinement proof of the
production terminal-provider failure policy.
Use explicit exceptions so python -O cannot disable a formal gate.
"""
from collections import deque
from typing import NamedTuple

MAX_ATTEMPTS = 3
OUTCOMES = ("accepted", "retryable", "poison")
TERMINAL = frozenset(("acked", "termed", "unresolved"))
PHASES = frozenset(("received", "result_published", "publish_failed",
                    "dead_published", "dlq_publish_failed", "nak", *TERMINAL))


class ModelViolation(ValueError):
    pass


class State(NamedTuple):
    outcome: str
    attempt: int
    phase: str
    result_published: bool = False
    dead_letter_published: bool = False
    raw_payload_in_audit: bool = False


def require(condition, reason):
    if not condition:
        raise ModelViolation(reason)


def check_state(s):
    require(s.outcome in OUTCOMES, "unknown outcome")
    require(type(s.attempt) is int and 1 <= s.attempt <= MAX_ATTEMPTS,
            "invalid delivery attempt")
    require(s.raw_payload_in_audit is False, "raw payload leaked to audit")
    require(s.phase in PHASES, "unknown disposition phase")
    if s.phase == "received":
        require(not s.result_published and not s.dead_letter_published,
                "a new delivery cannot inherit earlier receipts")
    if s.phase == "result_published":
        require(s.result_published and s.outcome != "poison",
                "invalid result-published phase")
    if s.phase == "dead_published":
        require(s.dead_letter_published, "dead-letter phase lacks receipt")
    if s.phase == "publish_failed":
        require(not s.result_published, "failed result publication has a receipt")
    if s.phase == "dlq_publish_failed":
        require(not s.dead_letter_published, "failed DLQ publication has a receipt")
    if s.phase == "nak":
        require(s.attempt < MAX_ATTEMPTS, "NAK would exceed attempt limit")
    if s.phase == "acked":
        require(s.outcome == "accepted" and s.result_published,
                "Ack before durable accepted result")
    if s.phase == "termed":
        require(s.dead_letter_published, "Term before durable redacted dead letter")
        if s.outcome != "poison":
            require(s.result_published, "retryable Term before result")
    if s.phase == "unresolved":
        # A result may have published before dead-letter publication failed;
        # this outcome must never be promoted to successful Ack/Term.
        require(not s.dead_letter_published, "unresolved state cannot claim DLQ success")


def successors(s):
    check_state(s)
    if s.phase in TERMINAL:
        return ()
    def make(phase, result=None, dead=None):
        return State(
            s.outcome, s.attempt, phase,
            s.result_published if result is None else result,
            s.dead_letter_published if dead is None else dead,
            False,
        )
    if s.phase == "received":
        if s.outcome == "poison":
            return (make("dead_published", dead=True), make("dlq_publish_failed"))
        # Explicitly include independent result-publish failure.
        return (make("result_published", result=True), make("publish_failed"))
    if s.phase == "result_published":
        if s.outcome == "accepted":
            return (make("acked"),)
        if s.attempt < MAX_ATTEMPTS:
            return (make("nak"),)
        return (make("dead_published", dead=True), make("dlq_publish_failed"))
    if s.phase in ("publish_failed", "dlq_publish_failed"):
        # At the final attempt, a failed durable publication must be
        # surfaced as unresolved, never converted to a false success.
        return (make("nak"),) if s.attempt < MAX_ATTEMPTS else (make("unresolved"),)
    if s.phase == "dead_published":
        return (make("termed"),)
    if s.phase == "nak":
        # Only a retryable provider outcome can become accepted on redelivery.
        # A poison envelope is immutable; receipts never cross attempts.
        outcomes = ("retryable", "accepted") if s.outcome == "retryable" else (s.outcome,)
        return tuple(State(outcome, s.attempt + 1, "received") for outcome in outcomes)
    raise ModelViolation("unrecognized phase " + s.phase)


def check_transition(before, after):
    check_state(before)
    check_state(after)
    require(after.attempt >= before.attempt, "attempt count regressed")
    if before.outcome != after.outcome:
        require(before.outcome == "retryable" and before.phase == "nak" and
                after.outcome == "accepted" and after.phase == "received",
                "outcome changed outside a fresh retryable delivery")
    if after.phase == "acked":
        require(before.phase == "result_published", "Ack without published result")
    if after.phase == "termed":
        require(before.phase == "dead_published", "Term without published DLQ")
    if after.phase == "received" and before.phase == "nak":
        require(after.attempt == before.attempt + 1, "redelivery attempt not advanced")
        require(not after.result_published and not after.dead_letter_published,
                "redelivery inherited previous publish receipt")
    if before.phase in TERMINAL:
        raise ModelViolation("terminal disposition must not transition")
    require(after in successors(before), "transition is not in the declared state machine")


def verify():
    starts = tuple(State(outcome, 1, "received") for outcome in OUTCOMES)
    queue = deque((s, ()) for s in starts)
    seen = set()
    edges = 0
    reached = set()
    explored_edges = set()
    while queue:
        state, trace = queue.popleft()
        if state in seen:
            continue
        seen.add(state)
        reached.add(state.phase)
        check_state(state)
        next_states = successors(state)
        require(state.phase not in TERMINAL or not next_states,
                "terminal state was not absorbing")
        for next_state in next_states:
            check_transition(state, next_state)
            edges += 1
            explored_edges.add((state, next_state))
            queue.append((next_state, trace + (state,)))
    require(len(seen) >= 20 and edges >= 20, "vacuous bounded exploration")
    require({"acked", "nak", "termed", "publish_failed",
             "dlq_publish_failed", "unresolved"} <= reached,
            "missing adversarial witness")
    # Require the entire mixed-outcome witness, not merely both outcome labels.
    recovered = (
        State("retryable", 1, "received"),
        State("retryable", 1, "result_published", True),
        State("retryable", 1, "nak", True),
        State("accepted", 2, "received"),
        State("accepted", 2, "result_published", True),
        State("accepted", 2, "acked", True),
    )
    require(all(edge in explored_edges for edge in zip(recovered, recovered[1:])),
            "missing retryable-to-accepted recovery witness")
    require((recovered[3], State("accepted", 2, "publish_failed")) in explored_edges,
            "missing publication-failure branch after recovery")
    return len(seen), edges


def mutation_controls():
    rejected = 0
    corrupt = (
        State("accepted", 1, "acked", False),
        State("poison", 1, "acked", True),
        State("retryable", 3, "termed", True, False),
        State("accepted", 1, "acked", True, False, True),
        State("accepted", 0, "received"),
        State("accepted", MAX_ATTEMPTS + 1, "received"),
        State("forged", 1, "received"),
        State("retryable", 3, "unresolved", True, True),
        State("accepted", 1, "received", True),
        State("retryable", 3, "nak"),
        State("poison", 1, "result_published", True),
        State("accepted", 1, "unknown"),
    )
    for bad in corrupt:
        try:
            check_state(bad)
        except ModelViolation:
            rejected += 1
        else:
            raise ModelViolation("mutated invalid state was accepted: " + repr(bad))
    invalid_edges = (
        (State("accepted", 1, "received"), State("accepted", 1, "acked", True)),
        (State("retryable", 1, "received"), State("retryable", 1, "termed", True, True)),
        (State("retryable", 2, "nak"), State("retryable", 2, "received")),
        (State("accepted", 1, "acked", True), State("accepted", 2, "received")),
        (State("retryable", 1, "received"), State("retryable", 1, "nak")),
        (State("accepted", 1, "result_published", True), State("accepted", 1, "nak", True)),
        (State("retryable", 1, "received"), State("accepted", 1, "result_published", True)),
        (State("poison", 1, "nak"), State("accepted", 2, "received")),
        (State("retryable", 1, "nak", True), State("accepted", 2, "received", True)),
        (State("accepted", 1, "nak"), State("retryable", 2, "received")),
    )
    for before, after in invalid_edges:
        try:
            check_transition(before, after)
        except ModelViolation:
            rejected += 1
        else:
            raise ModelViolation("mutated invalid transition was accepted")
    require(rejected == 22, "missing negative controls")
    return rejected


if __name__ == "__main__":
    states, transitions = verify()
    negative = mutation_controls()
    print(
        f"bounded NATS disposition: {states} states / {transitions} transitions, "
        f"{negative} adversarial rejects; compiler/runtime NOT_EXECUTED"
    )
