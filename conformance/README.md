# Formal NATS disposition and AttoLang reference

Run the model with `python3 conformance/formal_wave6_model.py`.

This is a **bounded, exhaustive abstract model** of the NATS v1 result,
Ack/Nak, redacted dead-letter and Term ordering. It explores successful result
publication, publish failure, retries through a finite attempt limit, and poison
envelopes. A failed result publication may not Ack; if the final result cannot
be published, the modeled state is `unresolved` and requires operational
reconciliation rather than falsely claiming success. Terminal states are
absorbing. Exploration witnesses enforce non-vacuity.

`push_disposition_guards.atto` is a pure AttoLang reference policy for the
same admission boundary; it is **not compiler-executed or wired into Rust**.
Future integration must compare real Rust dispositions and compiled AttoLang
output against common trace vectors, including NATS redelivery and final-attempt
failures, on exact source heads.

**Scope:** This model cannot prove provider side effects exactly-once, durable
JetStream storage, credential redaction in real payloads, or physical delivery.
The service is at-least-once. The existing Rust tests and live NATS CI remain
required to prove concrete behavior.

## Proposed terminal reconciliation protocol (DEN-1875)

`cargo test --locked --test terminal_reconciliation_model -- --nocapture`
explores one durable job key with two competing workers, atomic claims and
journal commits, volatile worker crashes, independent publication failures,
and recovery from externally verified terminal evidence. It forbids a second
modeled dispatch and Ack/Term without the corresponding durable publication.
Unknown outcomes remain unresolved rather than redispatched; a crash after
claim but before dispatch may strand work. No liveness, real storage, provider
exactly-once, or production refinement is claimed. A durable claim alone cannot
atomically bridge an external provider side effect and a local journal write.
An implementation needs authoritative provider idempotency/evidence or manual
reconciliation for ambiguous outcomes, key scoping and retention, atomic
storage semantics, and live fault injection. The current handler is unchanged.

Receipt admission now validates canonical digest shape, provider/fingerprint
agreement, bounded identifiers, state/reason/attempt consistency and provider
codes before ledger insertion. `record_for_job` additionally binds evidence to
the trusted job's canonical receipt key and identity. This is a structural
and scope check, not proof of provider authenticity; the in-memory ledger
is not durable storage and is not yet wired into JetStream settlement.

### Local terminal evidence store

The Unix-only `LocalReceiptStore` provides an opt-in insert-once terminal
receipt primitive: bounded validated records, private pre-provisioned directory,
staging file sync, exclusive hard link and directory sync. Reopening validates
against the trusted original job. It assumes a stable trusted directory and
local filesystem supporting hard links and durable sync; it is not safe against
an attacker with write access to that directory or its parents. Stale staging
files are not authoritative and need operator-managed cleanup. Tests cover
reopen, competing writers, conflicts, partial staging, corrupt final records and
symlink refusal; no power-cut or distributed-storage proof is claimed. This is
not a durable dispatch claim, retention policy, or live NATS integration. No
change to the service's read-only root filesystem or settlement path.

### One-shot initial dispatch reservation

`claim_initial` adds a separately persisted initial reservation under the same
scoped key. Only the first durable exclusive link returns Acquired; replay,
restart, malformed claim, or an existing terminal receipt cannot authorize a
new initial dispatch. This does not implement retryable attempts or a lease;
interrupted reservations intentionally strand work until reviewed reconciliation.
All callers must participate, and independent terminal receipt writes must be
coordinated: the two files do not form an atomic multi-record transaction.
No provider execution or settlement code uses this primitive yet.

The independent `claim_crash_model` Rust test explores two workers around
stage, exclusive link, sync, grant and whole-system crash. Unsynced links
may survive or disappear. Grant must follow durable publication; a negative
mutation granting early produces a duplicate-dispatch counterexample. This
models the relevant file/directory sync contract, not actual power loss,
filesystem failure modes or distributed ownership. It assumes the file
contents were synced before link and the trusted directory remains stable.

### Live publication acknowledgment boundary

The push handler now sends the expected stream with each result/dead-letter
publication, and checks the returned broker acknowledgment for that stream,
a nonzero sequence and a nonduplicate result. This narrows the existing
publication success condition; it is not a durable local publication receipt,
not a proof of broker storage configuration or physical persistence, and does
not fix the documented dual-publication failure Term policy. No source-message
settlement is newly authorized by an ambiguous acknowledgment.

### Live dual-publication failure witness

The ignored live NATS test deliberately constrains both output streams to one
byte, forcing actual publication rejection. It observes the broker's Term
advisory for the exact input stream sequence, one mock provider call, and zero
stored output events. This is a characterization of the current known gap,
not a desired safety property. Replace the witness with a no-premature-Term
invariant when reviewed durable reconciliation is wired into the handler.

### Source delivery metadata admission

The live handler rejects unavailable or invalid delivery metadata before
processing a job, publishing an event or settling the source. The parsed
stream and consumer must match the configured names; both sequence numbers
and the delivery attempt must be positive. Invalid metadata no longer
silently defaults to attempt one. The broker connection is trusted; matching
names and sequences alone do not establish durable identity across stream
recreation, or authenticate arbitrary producer-supplied receipts.

### Source-scoped publication evidence (opt-in)

The local Unix store can persist insert-once publication evidence scoped by
operator-provisioned stream epoch, stream name, sequence, payload digest and
result/DLQ kind. Within a publication kind, the same epoch/stream/sequence with changed
payload fails closed. Result and DLQ slots are independent; this does not
implement a cross-kind atomic journal.
Evidence includes output stream, sequence and output digest; callers still
must authenticate the publisher and verify route/bytes. The operator must
rotate the epoch on stream recreation. This primitive does not grant settlement
or fix the live dual-failure gap, and is not a distributed journal.

The verified lookup additionally requires the expected output stream and exact
output digest. A 128-case product of seven binding dimensions admits only the
exact matching stored record. This is bounded lookup-policy verification, not
a proof of publisher authority, live settlement, or broker retention.

### Opt-in live single-attempt protected dispatch

On Unix, callers can explicitly select a trusted local store with
`NatsConfig::with_single_attempt_store` and max_deliver=1. Every participating
worker claims the job before invoking the provider; only a new durable claim
permits dispatch. Terminal classification is persisted before output events;
when both output publications fail, the protected path leaves the source
unsettled and retains the receipt instead of sending Term. No blind redispatch
is permitted. The default runtime is unchanged and retains its defect witness.
This is not production-ready general recovery: no automatic replay/projection,
no retry scheduling, no multi-node fencing, no cross-record transaction, no
storage-failure liveness, no broker-retention guarantee. Invalid admitted jobs
or ambiguous claims can strand work. All relevant dispatchers must participate
in the same trusted local store; mixing protected and unprotected workers is
unsupported. Operator intervention and provider evidence remain necessary.

### Exact-payload accepted replay (protected mode only)

New protected claims persist the SHA-256 digest of the exact original envelope
alongside the claim version. A same-key changed envelope, legacy unbound claim,
or ambiguous claim without a terminal record cannot authorize recovery. When
an operator republishes the identical envelope as a new first delivery, a
bound confirmed Delivered receipt can reconstruct a canonical accepted result
without dispatching again. The output omits provider details and gets a new
emission timestamp; consumers must tolerate duplicate output projections.
Non-accepted outcomes and broker redelivery remain blocked. This does not
settle the original source message, enable automatic broker replay, or grant
exactly-once publication. Existing v1 claims require manual reconciliation.

The live fault test restores the output stream, rejects a changed envelope
under the same key, then republishes the exact original bytes and requires a
canonical accepted result with an unchanged provider invocation counter.

### Cross-process bound-claim restart regression

The test executable launches itself in two separate OS processes with an
isolated test directory. The writer acquires a v2 claim and persists accepted
evidence, exits; the reader reopens the store, denies a new grant, recovers the
exact receipt, and rejects a changed digest. This is a clean process-exit
persistence test, not a power-loss, SIGKILL-at-fsync, or live broker restart test.

### Bounded retry authority proposal

The independent two-attempt model explores durable claim, volatile dispatch,
explicit authoritative no-effect or acceptance evidence, and loss of volatile
state. A second claim requires confirmed no-effect from the first attempt.
The model rejects three mutations: retry on ambiguous claim, regrant after
crash, and retry after confirmed acceptance. It assumes honest authoritative
provider evidence; a timeout, transient status, or missing receipt is not
proof of no effect. This is a proposal, not production retry authorization,
provider idempotency, multi-worker refinement, or a liveness guarantee.

### Protected broker configuration admission

Protected dispatch checks the actual broker consumer snapshot returned by
get-or-create, rather than assuming requested settings were applied. It requires
matching source stream/consumer/durable/filter, explicit acknowledgment,
one delivery, matching ack wait, no additional filters, no backoff, full
payloads and pull delivery. This is a startup/reconnect admission check, not
a fence against administrative configuration changes after admission. Legacy
consumer behavior remains unchanged; no automatic retry authorization added.

The live drift regression pre-creates a durable consumer configured for three
deliveries and publishes a synthetic job before starting protected dispatch.
Startup must reject the actual broker snapshot with zero provider calls and no
terminal receipt. This tests admission, not post-start administrative fencing.

### Abrupt process termination regression

A parent test kills a separate writer process after confirmed durable claim or
terminal record publication. A new store must deny regrant in both cases and
recover only the terminal case. This tests process death after the storage
operation returns, not a crash inside fsync or physical power loss.

### Evidence-only first-attempt observation journal

A new immutable local observation slot binds a claimed first attempt to its
exact envelope digest, a caller-supplied authority identifier and a digest of
externally retained evidence. Missing/legacy claims, changed digest, malformed
records, conflicting observations and known terminal receipts deny lookup or
insertion. The observation is NOT authenticated evidence, proof that dispatch
occurred, or retry authority. Existing dispatch claims are never regranted.
Terminal records supersede observations, but independent files are not an
atomic transaction; no live retry or settlement path uses this API.

### Competing process observation admission

Two independent OS processes attempt conflicting first-attempt observations
for the same bound key. Exactly one insert may win, the other must report a
conflict; the stored authority matches the winner. Neither observation
regrants dispatch, and a later terminal receipt denies further observation
lookup. This tests immutable local evidence, not atomic retry admission or
an authenticated provider attestation.

### Atomic retry fence proposal

A separate bounded two-reviewer state model requires an atomic Reviewed to
Reserved transition, rather than trusting a snapshot. Terminal evidence
before reservation blocks it; contradictory evidence after reservation
quarantines the key. Crash clears volatile owner/snapshots without regrant.
The strict model checks one grant and one dispatch at most; the stale
snapshot mutation violates both revision admission and uniqueness. The model
assumes an authoritative no-effect oracle and a single atomic durable state;
it does not implement those assumptions, undo an external effect, or grant
production retry authority. Liveness and storage refinement remain open.

### Durable offline retry arbitration slot

A separate immutable slot arbitrates ReviewReservation versus TerminalVeto
for an existing exact-payload claim. Both contend for one exclusive hard
link, and a review reservation must hash the entire stored observation.
Identical repeat insertion is idempotent; conflicting choices fail closed.
The slot is historical evidence only, not a dispatch token. Terminal receipt
storage remains independent, so a later terminal record can coexist with a
review reservation; no live retry path reads this API. Provider authority,
atomic terminal/dispatch integration, quarantine transitions and filesystem
fault refinement are still required before enabling retries.

### Opt-in original-message projection recovery

The Unix protected configuration can select a separate bounded broker delivery
budget (2 through 16) while retaining exactly one initial provider invocation.
Only first deliveries may acquire the claim. Subsequent deliveries can only
read an exact payload-bound confirmed accepted receipt; absent, ambiguous,
nonaccepted or mismatched evidence fails closed. Accepted result publication
failure before the delivery budget expires leaves the original message
unsettled for broker redelivery. Provider retry policy remains single-attempt.
This is bounded result projection recovery, not provider retry or exactly-once
publication; duplicate result projections remain possible. Existing single-
attempt configuration and legacy mode remain unchanged. All workers must
participate with the same trusted store. No automatic configuration rollout.
