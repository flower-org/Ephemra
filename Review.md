# Ephemra — project review

**Follow-up through `e01ca15` (EPH-01–05):** EPH-03 and EPH-04 are resolved at the protocol level.
EPH-01, EPH-02 and EPH-05 have remaining edge cases detailed in section 3. The ratings and test
counts below are the original baseline, not a fresh run. This follow-up reviewed the code, tests and design.

**My overall impression is very positive, especially for something written in a single day.** This is a genuinely interesting distributed systems project, not just a heartbeat table with a cleanup job attached.

The most important design decision you've made is separating **the passage of time, evidence of liveness, agreement on expiration, and the actual deletion transaction**. That gives the protocol substantially better properties than conventional timestamp-based database leases.

However, I would distinguish between two things:

- **A production-quality ephemeral membership and resource cleanup mechanism:** I think you're relatively close.
- **A coordination primitive suitable for correctness-critical distributed locks and leader election:** There are still some important issues to resolve.

I reviewed the implementation, protocol documentation, SQL schema, Flower integration, public API, simulation scenarios, and MySQL integration tests.

## 1. Overall assessment

| Area | Rating | Assessment |
|---|---:|---|
| Concept | 9/10 | Solves a real problem without introducing another infrastructure dependency |
| Protocol design | 8/10 | Sound foundation, with some important assumptions around quorum and timing |
| Implementation quality | 8.5/10 | Clean separation of responsibilities, readable and disciplined |
| Correctness | 7/10 | Good normal-path behavior, several concerning failure scenarios |
| Galera suitability | 7.5/10 | Designed with certification conflicts in mind, needs real multi-primary verification |
| Public API | 8.5/10 | Small, expressive, relatively difficult to misuse |
| Operational practicality | 7.5/10 | Very practical for modest deployments; needs operational controls |
| Scalability | 6.5/10 | Good for small groups, potentially expensive for large ones |
| Test architecture | 9/10 | Deterministic distributed simulations are particularly impressive |
| Documentation | 9/10 | Exceptionally thorough, although some guarantees are overstated |
| Production readiness | 6.5/10 | Promising early implementation, not yet something I'd trust with exclusive ownership |

These are engineering judgments, not benchmark results.

---

# 2. What I particularly like

## 2.1. Heartbeat versions instead of timestamp-based expiration

This is probably my favorite part of the protocol.

A conventional implementation would do something like:

```sql
DELETE FROM ephemeral_node
WHERE last_heartbeat_at < NOW() - INTERVAL 10 SECOND;
```

That is easy to implement, but introduces dependencies on:

- Database server clocks.
- Clock synchronization between Galera members.
- Wall-clock corrections.
- The relationship between client and server time.

Instead, Ephemra effectively asks:

> Have I personally observed the same heartbeat version for at least N seconds?

Using:

```java
long stallNanos = now - seen.sinceNanos;
```

and:

```sql
heartbeat_version = heartbeat_version + 1
```

This is a much better abstraction.

It means clock offsets don't directly determine whether a node has stopped heartbeating. A newly started voter also cannot immediately expire nodes based on historical timestamps.

It must acquire its own evidence.

**I would preserve this design.**

## 2.2. The conditional deletion transaction

The fundamental deletion logic in `MySqlEphemraStore.java` is well thought out:

```sql
SELECT ...
WHERE ephemeral_node_id = ?
  AND heartbeat_version = ?
  AND (...) >= ?
FOR UPDATE
```

Followed by:

1. Execute the application hook.
2. Delete associated marks.
3. Delete the node.
4. Commit.

The heartbeat version is effectively an optimistic concurrency token, combined with pessimistic locking during the actual deletion.

This addresses the most obvious race:

| Event | Outcome |
|---|---|
| Heartbeat commits before deletion | Version changes; deletion no longer qualifies |
| Deletion commits before heartbeat | Heartbeat updates zero rows |
| Two local voters delete concurrently | Row locking serializes them |
| Two Galera members delete concurrently | Conflicting writes should be resolved by certification |

The important property is that a heartbeat is an `UPDATE`, not an upsert.

**A deleted instance cannot accidentally resurrect itself.**

That's exactly what you want.

## 2.3. Instance identity is separate from entity identity

Another excellent decision.

```text
Entity: worker-1
    ├── Instance: UUID-A  (lost)
    ├── Instance: UUID-B  (lost)
    └── Instance: UUID-C  (currently active)
```

You don't reuse the identity of a lost instance.

This avoids an entire class of ABA-style problems where an old operation accidentally acts on a newly established session with the same name.

It also allows cleanup of an old instance after its replacement has already been established.

This is a particularly good fit for database-backed coordination.

## 2.4. Measuring the owner's deadline from heartbeat transmission

In `HeartbeatFlow`:

```java
long sentNanos = node.nanoTime();
```

and later:

```java
instance.lastSuccessSentNanos.accumulateAndGet(
    inFlight.sentNanos(), Math::max);
```

Measuring the deadline from when a successful heartbeat was **sent**, rather than when its acknowledgment was received, is the correct conservative approach.

Consider:

```text
Heartbeat sent:          00:00:00
Heartbeat committed:     00:00:01
Acknowledgment received: 00:00:05
```

Using acknowledgment time would grant the owner an additional five seconds of perceived validity that it has not necessarily earned.

Your implementation avoids that.

There is still a deadline enforcement issue discussed below, but the underlying choice is correct.

## 2.5. Transactional delete hooks

This is where Ephemra potentially becomes more useful than ZooKeeper for some applications.

With ZooKeeper, a typical application has to coordinate:

```text
ZooKeeper session expired
        ↓
Application notices
        ↓
Application updates MySQL
        ↓
Application releases resources
```

That introduces a cross-system consistency problem.

With Ephemra, you can do:

```text
BEGIN
    Lock expired node
    Release job claims
    Update application state
    Delete ephemeral node
COMMIT
```

Everything commits together.

For applications whose authoritative state is already in MySQL or Galera, this is a compelling advantage.

**I would make transactional application cleanup one of the primary selling points of the project.**

## 2.6. Separation of protocol and infrastructure

The package structure is sensible:

```text
ephemra/
    Public API

    flow/
        HeartbeatFlow
        ExpirySweepFlow
        EphemeralNodesObservationState
        NodeRuntime

    store/
        EphemraStore
        Protocol records

    mysql/
        MySqlEphemraStore
        MySqlTables
```

In particular:

- Vert.x doesn't leak into the protocol implementation.
- The storage API is small.
- The observation state doesn't perform database I/O.
- The heartbeat and expiry processes have independent execution.
- The database implementation is replaceable.

I don't see a reason for a substantial architectural rewrite.

---

# 3. Correctness issues and possible bugs

These are the findings I would prioritize.

| ID | Severity | Finding |
|---|---|---|
| EPH-01 | High · partial | A delayed heartbeat result can make an expired local ID current again |
| EPH-02 | High · partial | Local validity checks work, but the fencing example allows acquisition by a deleted instance |
| EPH-03 | Resolved | Sweep waits are bounded and interruptible; underlying I/O remains EPH-08 |
| EPH-04 | Resolved | Timestamp anomalies are diagnostic and no longer veto expiration |
| EPH-05 | Medium · partial | Adaptive quorum documented; the clock-jump guard rounds down for non-divisible intervals |
| EPH-06 | 🟠 Medium-high | Old and new instance logic can overlap after wrap-up timeout |
| EPH-07 | 🟠 Medium-high | Unexpected Flow termination can leave a node appearing established |
| EPH-08 | 🟠 Medium-high | Abandoned database operations can accumulate |
| EPH-09 | 🟠 Medium | Sweep operations can be initiated after voter loss |
| EPH-10 | 🟠 Medium | Delete hook invocation is not exactly once |
| EPH-11 | 🟠 Medium | Failed causal-read configuration is silently tolerated operationally |
| EPH-12 | 🟡 Low-medium | Configuration consistency is not enforced |
| EPH-13 | 🟡 Low-medium | Shutdown has a child-Flow registration race |
| EPH-14 | 🟡 Low | Entity rows accumulate indefinitely |

## Follow-up findings

### EPH-01 — Check the previous deadline before renewing

`HeartbeatFlow.AFTER_ESTABLISH` now rejects late inserts, and `HEARTBEAT` checks validity before
sending. But `AFTER_HEARTBEAT` updates `lastSuccessSentNanos` **before** checking validity. It checks
the proposed deadline, not the one callers were relying on.

With the defaults, establish at t=0, send at t=3 and let success win the event-bus wait at t=4.
Delay the transit until t=8. At t=7 the public API reports the ID expired. At t=8 the transit moves
the deadline to t=10, so the same ID becomes current again without a loss or establishment event.
This does not resurrect a deleted SQL row. It breaks continuity of the local validity signal.

If expiry is final, check the old deadline before publishing the new send time and abandon on expiry.
Use one monotonic sample for the send decision and send timestamp. Test a success **already delivered**
to the bus with a delayed transit, not only a future completed after the wait timed out.

### EPH-02 — Fence acquisition as well as use

`NodeRuntime.currentNodeId()`, `isCurrent()` and `remainingValidity()` now handle a frozen scheduler.
The new simulation checks all three before loss notification. `established()` still maps the already
completed `nextEstablished` until `lost()` replaces it. A **new** call during that gap can return the
expired ID. Make it wait for the next valid instance or explicitly document it as an event, not a
validity check. Add this call to the frozen-node simulation.

More importantly, the [fencing example](docs/design.md#guarantees-and-fencing) acquires a claim
by checking only that it is free. A process can pause before acquisition, have its instance deleted
and its cleanup committed, then resume and claim the free row with the deleted UUID. It receives a
fresh generation, so the example's subsequent owner/generation check succeeds. No future deletion
of that UUID will release the claim.

Require acquisition and deletion to serialize on the instance as well as the claim. For example,
conditionally increment a dedicated counter on the existing node row in the acquisition transaction,
require one affected row, then claim the resource. Do not increment the heartbeat version for this.
Verify that deletion first prevents acquisition and acquisition first results in cleanup, including
across Galera members. A local validity check alone cannot enforce this ordering.

### EPH-03 — Sweep progress fixed; resource reclamation is separate

`ExpirySweepFlow` now races reads, mark writes and deletes against `sweepTimeout`, loss and close.
`NodeRuntime.bounded` also fails a copy of a hung hook future so the transaction can roll back.
The simulations cover resuming after a hung read, closing during a read and progressing past a hung
delete hook. These address the original Flow stall. They do not prove that locks or pool slots
are reclaimed: the hook uses JDK `orTimeout`, not the simulation clock. Verify rollback and connection
reuse with a real database and a one-connection pool. Keep abandoned SQL work under EPH-08.

### EPH-04 — Timestamp anomalies no longer block cleanup

`EphemeralNodesObservationState.check` reports inconsistent mark times without rejecting matching
votes. The simulations now require deletion despite both a future heartbeat timestamp and a mark
time mismatch. This removes the permanent veto without suppressing diagnostics.

### EPH-05 — The read-count guard needs ceiling division

The design now accurately describes a local adaptive majority, not consensus. The same `stalled`
predicate governs both marking and removal from the live set. The new observation tests cover
`N=10s, T=2s`, where the division is exact.

`ObservedEphemeralNodeState.stalled` uses integer division. With `N=10s, T=6s`, one further read
is enough. If the observer's monotonic clock jumps forward by 5s just before that read, it measures
11s after only 6s of real observation. A target with its next heartbeat due at 6.5s and a 7s local
deadline can still be current. The observer can mark it and drop other unchanged voters early.
Use `ceil(N/T)` further reads (for positive nanoseconds, `1 + (N - 1) / T`) and test both the marks
and the live set with non-divisible intervals. This guard assumes the scheduler actually spaces
reads by T; it is not an independent clock if the scheduler jumps too.

<details>
<summary>Original EPH-01–05 findings before the fixes (historical)</summary>

## EPH-01. Successful heartbeat or establishment accepted after deadline

**Severity: High**

**Locations:**
- `flow/HeartbeatFlow.java:130-139`
- `flow/HeartbeatFlow.java:218-243`

The successful heartbeat path does this:

```java
if (error == null && inFlight.future().getNow(false)) {
  instance.lastSuccessSentNanos.accumulateAndGet(
      inFlight.sentNanos(), Math::max);
  return PAUSE;
}
```

Notice that there is no check against the previous local loss deadline before accepting the result.

The implementation relies on:

```java
bus.next(NodeRuntime.nanos(attemptNanos))
```

to enforce timing.

But a scheduled timeout is not the same thing as an absolute deadline.

Consider the default settings:

```text
H = 3 seconds
N = 10 seconds
Local loss deadline = 7 seconds
```

Possible execution:

```text
t=0     Successful heartbeat
t=3     Another heartbeat sent
t=5     Flower scheduler becomes stalled
t=7     Local deadline passes
t=8     Database operation completes
t=9     Scheduler resumes
```

Depending on which completion wins the event bus race, the Flow can accept that heartbeat even though the previous deadline has already passed.

A similar issue exists during establishment.

An insert can successfully complete, its handling can be delayed, and `node.established(instance)` can be called for an instance whose local validity has already expired.

In the extreme case, voters could already have deleted that instance before the callback runs.

**Recommended fix:** Treat the monotonic deadline as authoritative, and the scheduled timeout only as a mechanism for waking the Flow.

At a minimum, check the deadline:

- Before publishing an established instance.
- Before sending another heartbeat.
- Before accepting a heartbeat success.
- Before initiating voting operations.

A conservative implementation should prefer losing an instance unnecessarily over retaining one whose validity is uncertain.

---

## EPH-02. Process pauses and the absence of fencing

**Severity: High for locks and leadership; less important for membership**

This is more of a fundamental distributed systems limitation than a conventional implementation bug.

Suppose:

```text
Process A holds leadership.
Process A freezes for 30 seconds.
```

During that time:

```text
t=7     A's local deadline passes, but A is frozen
t=10+   Voters expire A
t=12    Process B acquires leadership
t=30    Process A resumes
```

When A resumes, there is no guarantee that its heartbeat Flow executes before its application logic.

A worker thread might resume first.

That means A can continue performing operations based on leadership that it no longer owns, before `onLost()` executes.

The public API currently exposes:

```java
String currentNodeId()
```

which just returns the published instance:

```java
EphemeralNodeInstance instance = current;
return instance == null ? null : instance.nodeId;
```

It doesn't even check whether the local deadline has already elapsed.

The existing paused-process simulation correctly demonstrates eventual recovery, but it does not establish that application operations are safe immediately after resumption.

### Why this matters

The following invariant is stronger than what Ephemra currently provides:

> At most one process can perform operations as the leader.

Ephemra can establish that only one particular ephemeral row survives a deletion. It cannot independently prevent an old process from acting on previously acquired authority.

### Recommended approach

Introduce or explicitly document **fencing**.

For operations entirely inside MySQL, this could be an ownership predicate enforced within the application transaction.

For example, a resource claim could carry:

```text
resource_id
owner_node_id
ownership_generation
```

Every operation must be conditional on the current ownership.

For external resources, a monotonically increasing fencing token can allow the receiving system to reject operations from previous owners.

The existing UUID is useful for identity checking, but it is not itself a monotonically ordered fencing token.

I would also consider adding a deadline-aware local API:

```java
boolean isEstablished();

boolean isCurrent(String nodeId);

Duration remainingValidity();
```

These would improve usability, although they do not replace transactional fencing.

**My recommendation is not to implement leader election inside Ephemra yet. Provide the primitives needed to implement it safely, and clearly state the guarantees.**

---

## EPH-03. A hung sweep can permanently disable voting

**Severity: High**

**Locations:**
- `flow/ExpirySweepFlow.java:132`
- `flow/ExpirySweepFlow.java:165`
- `flow/ExpirySweepFlow.java:194`
- `flow/NodeRuntime.java:135-142`

The heartbeat Flow has sophisticated timeout handling.

The sweep Flow does not.

For example:

```java
static CompletableFuture<EphemeralNodesSnapshot> READ(
    @In NodeRuntime node) {
  return node.store.readEphemeralNodesSnapshot();
}
```

Likewise:

```java
return node.store.upsertMark(mark);
```

and:

```java
return node.delete(request);
```

All three wait indefinitely for the returned future.

Consider:

1. A voting node starts a snapshot query.
2. The connection becomes stuck.
3. The future never completes.
4. Heartbeats continue successfully through other pooled connections.

The result:

- The voter remains alive in everyone else's view.
- It contributes to the quorum denominator.
- It never produces another mark.
- It never deletes anything.
- It cannot process its instance-loss event.
- Its `close()` can wait indefinitely.

This can become an availability failure for the entire group.

For example:

```text
3 voters configured
2 voters have hung sweeps
3 voters still heartbeat

Required quorum: 2
Working voters: 1

No node can be expired.
```

The especially problematic part is that the database still reports all three voters as healthy.

A delete hook returning a never-completing future causes a similar problem, potentially while holding an open transaction and row locks.

**Recommended fix:**

Introduce bounded sweep operations, with explicit handling of:

- Snapshot timeout.
- Mark timeout.
- Delete transaction timeout.
- Delete hook timeout.
- Voter loss.
- Close signal.

For transactions, don't merely stop awaiting the `CompletableFuture`. Ensure the underlying transaction is rolled back or its connection is otherwise reclaimed safely.

This is one of the first things I would fix.

---

## EPH-04. A clock anomaly can create an immortal ephemeral node

**Severity: High**

**Location:** `flow/EphemeralNodesObservationState.java:134-145, 187-204`

The implementation avoids rewriting a mark if one already exists for the same version.

```java
boolean alreadyMarked =
    nodeMarks.stream()
        .anyMatch(
            m -> m.markerNodeId().equals(self)
                && m.observedVersion() == node.heartbeatVersion());
```

The timestamp consistency check then does:

```java
Instant earliestPlausible =
    node.lastHeartbeatAt().plusMillis(mark.elapsedMs());

if (mark.markedAt()
    .plus(env.config.timestampTolerance())
    .isBefore(earliestPlausible)) {
  blocked = true;
}
```

Now consider this scenario.

A node's clock is 60 seconds ahead.

```text
Actual time:               12:00:00
Stored last heartbeat:     12:01:00

Node crashes.

Voters mark it at:         12:00:10
Observed stall:            10 seconds
Timestamp tolerance:       30 seconds
```

The consistency check becomes:

```text
12:00:10 + 30s < 12:01:00 + 10s

12:00:40 < 12:01:10

Mismatch.
```

Correctly reported.

But what happens an hour later?

Exactly the same comparison.

Both timestamps and the recorded elapsed duration are immutable. The mark isn't rewritten because the heartbeat version hasn't changed.

The heartbeat version won't change because the node is dead.

**The node can remain undeletable forever under the same surviving voters.**

The existing simulation `futureHeartbeatTimestampIsReportedOnceAndBlocksExpiry()` verifies the initial blocking behavior, but not eventual recovery.

This may be an intentional fail-safe policy, but it needs an explicit recovery mechanism. Currently, a temporary wall-clock problem can have a permanent impact on liveness.

There is also an important contradiction here:

> Liveness is determined independently of wall-clock synchronization.

In practice, the decision to mark is independent, but successful expiration is not.

### Recommended solution

I would choose between two explicit policies:

| Policy | Behavior |
|---|---|
| Strict | Block expiration and require explicit administrative resolution |
| Availability-oriented | Require a fresh independent observation period or stronger corroboration, then allow expiration despite the anomaly |

Another option is to restart the observation period after a timestamp anomaly becomes resolvable, replacing the old mark with freshly measured evidence.

Simply rewriting the timestamp while retaining the original elapsed duration is not sufficient.

Whatever policy you choose, make it explicit and observable.

---

## EPH-05. The quorum is not a conventional distributed quorum

**Severity: High as a guarantee mismatch**

**Location:** `flow/EphemeralNodesObservationState.java:167-180, 236-249`

Your quorum is:

```text
Q = max(minQuorum, floor(L / 2) + 1)
```

Where `L` is the number of live voters according to the checking voter.

I understand why you've chosen this design.

A fixed quorum produces a problem:

```text
5 voting nodes
4 processes crash
1 survivor

Fixed majority = 3

Nobody can clean up the cluster.
```

Your approach allows the survivor to eventually remove the dead voters.

That's useful.

However, it also means that a single voter can decide that every other voter is dead, reduce its own quorum to one, and then delete nodes on its own.

Consider:

```text
A, B, C are voting nodes.
D is a non-voting node.
```

Voter A experiences an erroneous jump in its monotonic time between observations, during an interval in which no other node has yet performed its next heartbeat.

It concludes:

```text
B stalled
C stalled
D stalled
```

Its live set becomes:

```text
{A}
```

Therefore:

```text
L = 1
Q = 1
```

A can now mark and delete D if D's version hasn't changed before the deletion transaction.

The version guard is valuable, but it only checks whether a newer heartbeat exists. It does not establish that sufficient real time has passed.

With the default 30-second timestamp tolerance, an erroneous stall judgment of just over 10 seconds is not necessarily rejected by the timestamp checks either.

This contradicts the statement in `docs/design.md`:

> One voter has a fast clock or a bug — It marks early, but can't reach Q alone while other voters are live.

The other voters might actually be live, but A does not consider them live.

### What the current protocol actually guarantees

It requires a majority of the voters considered live by the deleting voter.

It does not guarantee:

- Majority agreement across a common membership view.
- Intersection between the voter sets of different observers.
- Protection against a single faulty voter with the default configuration.
- Independent agreement between different processes.

The last point is also important because a single process can own multiple voting nodes.

### My recommendation

Keep the adaptive quorum, but describe it accurately.

Potentially support distinct policies:

| Policy | Use case |
|---|---|
| Adaptive majority, minimum 1 | Availability-oriented membership cleanup |
| Adaptive majority, minimum 2 | Protection against a single erroneous voter instance |
| Fixed membership majority | Stronger agreement, reduced availability |
| Distinct entity quorum | Agreement across independent process identities |

For practical production deployments, I would recommend at least:

```java
.minQuorum(2)
```

with voters distributed across independent processes and preferably failure domains, provided the application can tolerate expiration stopping when fewer than two survive.

I would not necessarily change the library default. A minimum of one is useful for simple deployments.

But I would document that tradeoff very prominently.

---

</details>

## EPH-06. Wrap-up timeout does not prevent overlapping instance logic

**Severity: Medium-high**

**Locations:**
- `flow/HeartbeatFlow.java:314-323`
- `flow/NodeRuntime.java:245`
- `EphemeralNodeListener.java`

The documentation says:

> The old and the new node's logic don't overlap.

However, the implementation explicitly continues after a timeout.

```java
if (fired.isEmpty()) {
  bus.unregister(wrapUp);
  node.warn(...);
  return ESTABLISH;
}
```

Unregistering the future does not cancel the underlying application work.

Consider:

```text
t=0    Instance A lost
t=0    onLost(A) begins asynchronous shutdown
t=10   Wrap-up timeout
t=11   Instance B established
t=20   Shutdown of A finally completes
```

The old and new instances have overlapped for nine seconds.

Potential consequences include:

- The old instance releases resources belonging to its replacement.
- An old shutdown operation stops a newly started service.
- Two generations of a worker execute simultaneously.
- A late loss hook changes application state after re-establishment.

There's a second concern here:

```java
wrapUp.handle((v, e) -> null);
```

An exceptionally completed listener future is silently converted into success. Synchronous listener exceptions are logged, but asynchronous ones are discarded.

### Recommended fix

Make the policy explicit:

```text
On wrap-up timeout:
    CONTINUE
    STOP
    WAIT_INDEFINITELY
```

Depending on the application, all three are reasonable.

For correctness-critical workloads, I would prefer stopping rather than proceeding after an unsuccessful shutdown.

At a minimum:

- Report asynchronous failures.
- Document that timeout permits overlap.
- Require cleanup to be scoped to the lost node ID.

---

## EPH-07. Unexpected Flow termination isn't supervised

**Severity: Medium-high**

**Location:** `flow/NodeRuntime.java:135-158`

Flows are tracked:

```java
public void trackFlow(CompletableFuture<?> flow) {
  flows.add(flow);
}
```

And during close:

```java
ended.add(flow.handle((result, error) -> null));
```

But I don't see a lifecycle supervisor observing unexpected Flow completion.

Suppose a heartbeat step encounters an unexpected runtime exception, for example a synchronous exception from a custom store implementation.

The heartbeat Flow can terminate exceptionally.

What happens to:

```java
current
nextEstablished
listener.onLost(...)
```

There is no general mechanism in `NodeRuntime` that guarantees these are transitioned to a failed state.

Consequently:

- An established node could continue reporting its old ID.
- A caller waiting for establishment could wait indefinitely.
- A voting sweep could die while heartbeats continue.
- `close()` could report normal completion despite an underlying failure.

This is particularly relevant because both flows use:

```java
@DisableDefaultEventProfiles(all = true)
```

which deliberately removes the application's default Flower event profiles.

The design document states:

> A failure in one step is logged or reported and never ends a Flow.

That is true of many expected asynchronous failures, not every unexpected failure.

**Recommended fix:** Attach explicit completion supervision to both tracked Flows.

Unexpected heartbeat termination should fail closed, invalidate the current identity and notify the application. Unexpected sweep termination should either cause the voting node to relinquish its voting identity or trigger a controlled restart.

---

## EPH-08. Abandoned database operations can accumulate

**Severity: Medium-high**

**Location:** `flow/HeartbeatFlow.java:218-280`

The timeout strategy is good for responsiveness:

```java
bus.unregister(inFlight.future());
```

However, this only disconnects the future from the Flow's event handling.

It does not necessarily cancel:

- A queued pool acquisition.
- A database query.
- A running transaction.
- The underlying network request.

The revised design acknowledges that abandoning a wait does not release a connection.
This also applies to the new bounded sweep waits.

Under a hung connection:

```text
t=3    Heartbeat 1 sent
t=6    Heartbeat 1 abandoned
t=6    Heartbeat 2 sent
t=7    Instance abandoned
t=7    New establishment starts
...
```

Heartbeat 1 and heartbeat 2 may both still exist.

Similarly, an abandoned `ensureEntity()` chain can later proceed to insert a node even after its attempt has timed out.

This latter behavior is partially anticipated by the protocol, since voters eventually remove those rows.

The concern is resource consumption during a prolonged outage:

- Pool exhaustion.
- Queued database operations.
- Delayed bursts of old writes after recovery.
- Ghost voting instances.
- Lower effective availability when a degraded database needs less load, not more.

### Recommendations

- Bound pool wait queues.
- Document required connection and query timeouts.
- Bound abandoned work per node.
- Check whether an establishment attempt is still relevant before issuing the subsequent insert.
- Consider separate pool capacity for heartbeats and sweeps.
- Expose metrics for abandoned operations.

The heartbeat deadline should remain independent of the database timeout. Both mechanisms are needed, for different reasons.

---

## EPH-09. Voter loss can race with the next sweep step

**Severity: Medium**

**Location:** `flow/ExpirySweepFlow.java`, `votesAs`, `WRITE_MARK` and `DELETE`

`votesAs` now checks the loss signal, closing state and monotonic deadline.

However, this check occurs when choosing the next transition.

There is a gap between choosing a transition and executing its step.

```text
Sweep checks stillVoting → true
              ↓
Heartbeat Flow loses its instance
              ↓
Previously selected WRITE_MARK or DELETE executes
```

Neither operation checks the voter again immediately before submitting the database operation.

The foreign keys help prevent a deleted voter from persisting marks, but a locally lost instance can remain physically present for several more seconds.

**Recommended improvement:** Recheck the voter identity, closing state and remaining deadline inside the actual write/delete steps.

For stronger guarantees, the delete transaction should also ensure that its initiating voter is still an eligible database participant.

There will always be some possibility of an already submitted database operation completing after local loss. The documentation should distinguish that from starting new operations after loss.

---

## EPH-10. Delete hooks are not invoked exactly once

**Severity: Medium — mostly a contract issue**

**Locations:**
- `DeleteHook.java`
- `mysql/MySqlEphemraStore.java`
- `docs/design.md`, Delete hooks section

The implementation provides an excellent guarantee, but the wording is too strong.

On Galera:

```text
Voter A → Galera member 1
Voter B → Galera member 2

Both lock their local version of the row.
Both execute the hook.
Both attempt to commit.

One commits.
The other is rolled back by certification.
```

Even on single-server MySQL, a hook can execute, fail later in the transaction, and be retried on the next tick.

Therefore:

| Guarantee | Supported |
|---|---|
| Node successfully deleted once | Yes, under the database assumptions |
| Transactional cleanup committed once with deletion | Yes |
| Java hook invoked exactly once | No |
| External side effects performed exactly once | No |

The Galera section of the design document actually explains this correctly, but other sections and the JavaDoc contradict it.

I would use the following wording consistently:

> The hook may be invoked multiple times. Its transactional database changes commit atomically with the node deletion, at most once per node instance.

For external notifications, use a transactional outbox.

```text
Delete transaction:
    Release claims
    Insert outbox event
    Delete ephemeral node
    Commit
```

Then deliver the outbox event independently with appropriate deduplication.

The existing integration test `concurrentDeletesHaveExactlyOneWinner()` explicitly asserts:

```java
assertEquals(1, hookRuns.get());
```

That's appropriate for the single-server locking scenario, but not a portable assertion across multiple Galera writers.

---

## EPH-11. Galera causal-read initialization fails open

**Severity: Medium**

**Location:** `mysql/MySqlEphemraStore.java:120-133`

```java
if (ar.failed()) {
  LOGGER.log(
      Level.WARNING,
      "Ephemra: enabling wsrep_sync_wait failed",
      ar.cause());
}
connection.close();
```

The connection is returned to the pool even when the required session setting fails.

The application therefore believes it configured causal reads but may operate without them.

The version check remains an important protection, so this is not automatically a false-deletion bug.

However, it can undermine:

- Freshness of snapshots.
- Live voter estimation.
- Anomaly detection.
- Consistency of application reads performed by hooks.
- The documented operating assumptions.

I would support explicit modes:

```text
DISABLED
BEST_EFFORT
REQUIRED
```

In required mode, initialization failure should prevent that connection from being used for Ephemra operations, rather than merely emit a warning.

---

## EPH-12. Configuration consistency is assumed rather than enforced

**Severity: Low-medium for managed deployments; potentially high for mixed deployments**

**Location:** `EphemraConfig.java`

Configuration is per node.

This permits:

```text
Owner:
    expiryThreshold = 60 seconds
    local loss timeout = 55 seconds

Voters:
    expiryThreshold = 10 seconds
```

The owner can still believe its instance is valid long after voters have deleted it.

Similarly:

```text
Voter A: minQuorum = 3
Voter B: minQuorum = 1
```

The weaker voter can perform a deletion the stronger voter considers unacceptable.

The documentation says nodes should use the same configuration, which is reasonable during early development.

For production, I would consider persistent group metadata:

```text
ephemra_group_config
    protocol_version
    expiry_threshold_ms
    minimum_quorum
    quorum_policy
    ...
```

Not every setting needs to be shared. Heartbeat intervals and retry delays can reasonably differ within compatible bounds.

But safety-related settings should either be validated or negotiated explicitly.

This also matters during rolling upgrades.

---

## EPH-13. Shutdown can miss a child Flow

**Severity: Low-medium**

**Location:** `flow/NodeRuntime.java:135-142`, `flow/HeartbeatFlow.java:78-86`

The node's `close()` takes a snapshot of the currently registered Flow futures.

```java
for (CompletableFuture<?> flow : flows) {
  ended.add(flow.handle((result, error) -> null));
}
```

The sweep Flow is registered asynchronously from the heartbeat Flow's `START` step.

An immediate:

```java
EphemeralNode node = builder.voting(true).start();
node.close();
```

can race with the registration of the sweep.

The close future may therefore fail to include the sweep in its wait set, unless Flower independently guarantees that the parent's completion awaits all such child Flows.

The close signal should still eventually stop the child, but the advertised completion semantics deserve a stronger lifecycle barrier.

I would add a dedicated immediate-start-and-close regression scenario.

---

## EPH-14. Entity rows are permanent

**Severity: Low**

**Location:** `mysql/MySqlEphemraStore.java`, `ensureEntity()`

The entity is created if missing, but not removed when its last ephemeral instance disappears.

This is reasonable if entities represent permanent logical identities.

For example:

```text
worker-1
worker-2
worker-3
```

However, if an application uses process-generated entity IDs, the entity table will grow indefinitely.

This doesn't require an immediate algorithmic change. I would explicitly document that entity lifecycle is owned by the application.

---

# 4. Galera-specific assessment

I think you have paid substantially more attention to Galera semantics than most initial implementations would.

## Things you got right

| Decision | Assessment |
|---|---|
| Client-generated UUIDs | Good |
| InnoDB throughout | Correct |
| Primary keys on replicated tables | Correct |
| Version-guarded deletion | Essential |
| Local `FOR UPDATE` combined with certification | Appropriate |
| Explicit deletion of marks | Good |
| Small transactions per expired node | Good |
| Conflict handling through error 1213 | Appropriate starting point |
| Causal-read support | Important |
| Avoiding server-clock-based expiration | Excellent |
| Separating Galera quorum from Ephemra quorum | Correct |

## What I would investigate most seriously

### 4.1. Application-level write skew

The README's example:

```sql
UPDATE ephemeral_entity
SET status = 'OFFLINE'
WHERE ephemeral_entity_id = ?
AND NOT EXISTS (
    SELECT 1
    FROM ephemeral_node
    WHERE owner_entity_id = ?
      AND ephemeral_node_id <> ?
)
```

is intuitively correct, but application invariants involving the absence of other rows require careful concurrency analysis on Galera.

For instance:

```text
Transaction A:
    Delete the last existing node for entity E
    Mark E offline

Transaction B:
    Insert a new node for entity E
```

These can execute on different database members.

Ephemra's establishment currently performs:

```text
ensureEntity()
insertNode()
```

as separate database operations.

There is no atomic entity-online transition coupled to the node insertion.

A successful new insertion does not itself guarantee that an application-maintained status ends up `ONLINE`.

Likewise, two concurrent deletions of two different nodes of one entity can each observe the other node and decide not to update the entity status.

The two deletions need not conflict on the same node row.

This is a classic concern when an application invariant depends on a set of rows rather than one shared write.

**Recommendation:** Document an entity-serialization pattern in which all membership-changing transactions affecting a shared application invariant also update a common entity generation or equivalent coordination row.

Alternatively, derive online status directly from the existence of nodes instead of maintaining a redundant materialized status.

### 4.2. Real multi-primary testing

The existing MySQL integration suite is useful, but its configuration is based on one endpoint.

The following distinction matters:

```text
Four concurrent connections to one Galera member
```

is not equivalent to:

```text
Two connections to Galera member A
Two connections to Galera member B
```

The first exercises largely local locking behavior.

The second exercises Galera certification behavior.

Before calling Ephemra production-ready for Galera, I would want dedicated tests with connections pinned to different members.

Particularly:

- Concurrent deletes on different members.
- Heartbeat versus delete on different members.
- Mark insertion versus voter deletion.
- Concurrent deletion of multiple instances belonging to one entity.
- Certification failure after a successful hook invocation.
- Delayed replication application.
- Member departure and rejoin.
- Primary-component loss and recovery.
- Database connectivity loss with outstanding operations.

The existing design is a strong starting point, but those behaviors shouldn't be inferred entirely from single-endpoint MySQL results.

---

# 5. Scalability and performance

This is the largest architectural tradeoff I see.

A voting node currently reads all ephemeral nodes and all their marks:

```sql
FROM ephemeral_node n
LEFT JOIN ephemeral_node_mark m
    ON m.marked_node_id = n.ephemeral_node_id
```

Let:

```text
P = number of ephemeral nodes
V = number of voting nodes
M = number of existing marks
H = heartbeat interval
T = sweep interval
```

Approximately:

```text
Heartbeat writes per second = P / H

Snapshot queries per second = V / T

Snapshot data processing = O(V × (P + M) / T)
```

With the default settings:

```text
H = 3 seconds
T = 2 seconds
```

### Healthy steady state

| Total nodes | Voters | Heartbeats/sec | Approx. snapshot rows/sec |
|---:|---:|---:|---:|
| 10 | 3 | 3.3 | 15 |
| 100 | 3 | 33 | 150 |
| 1,000 | 5 | 333 | 2,500 |
| 10,000 | 5 | 3,333 | 25,000 |
| 1,000 | 1,000 | 333 | 500,000 |
| 10,000 | 10,000 | 3,333 | 50,000,000 |

These are rough logical row counts, excluding marks, retries, SQL overhead, replication, network serialization, and the time spent processing each tick.

The important conclusion:

**The number of voters matters enormously.**

If every node is a voter, steady-state snapshot work becomes quadratic.

### Mass failure

Consider:

```text
10,000 ephemeral nodes
5 voters
5,000 nodes crash
```

Potentially:

```text
25,000 marks created
5,000 successful delete transactions
Additional competing delete attempts
```

The snapshot now includes potentially tens of thousands of joined records.

Each voter also processes mark writes and delete attempts sequentially.

If an individual mark operation takes 2 ms:

```text
5,000 × 2 ms = 10 seconds
```

for one voter just to write its own marks, before reaching its deletion phase.

Under actual Galera load it may be more.

The benefit is that you avoid unbounded concurrency. The downside is that the detection and cleanup latency under mass failure can become considerably longer than the nominal threshold.

### Stale mark accumulation

Marks are retained when the target resumes heartbeating.

This is correct from a versioning perspective, but can become expensive over a long-running deployment.

If many nodes experience intermittent stalls, the mark table can gradually approach:

```text
O(P × V)
```

even when the system is presently healthy.

Every voter continues reading those stale marks.

### Local processing complexity

In `EphemeralNodesObservationState.check()`:

```java
List<String> live = new ArrayList<>(liveVoters);
```

followed by:

```java
live.contains(mark.markerNodeId())
```

For every matching mark, that's a linear search through the voter list.

For a stalled node with many voter marks, the local check can become quadratic in the number of voters.

A `Set` for membership checking would be preferable.

### My recommendation

For the first production version:

- Recommend **3–5 voting nodes per group**, not necessarily every participant.
- Keep most nodes non-voting.
- Measure sweep duration.
- Introduce bounded batching of mark writes.
- Consider limiting deletion attempts per tick.
- Consider randomized contention reduction between voters.
- Introduce stale-mark cleanup if production measurements justify it.
- Avoid optimizing the snapshot architecture prematurely for small groups.

I would not complicate the protocol for tens of thousands of voters unless that is a genuine target use case.

For a few hundred workers and three voters, this design looks entirely practical.

---

# 6. Flower integration

I actually think Ephemra is a very good demonstration of Flower's usefulness.

## HeartbeatFlow

The state machine is understandable:

```text
START
  ↓
ESTABLISH ←─────────────┐
  ↓                     │
PAUSE ←───────────┐     │
  ↓               │     │
HEARTBEAT ────────┘     │
  ↓                     │
EPHEMERAL_NODE_LOST ────┘
```

With failed establishment routed through backoff.

The structure is more verbose than a conventional asynchronous loop, but it has real advantages:

- Explicit states.
- Explicit transitions.
- Independently identifiable waits.
- Visible failure handling.
- Generated diagrams.
- Straightforward deterministic scheduling.

The event bus usage is especially appropriate here.

The alternative would probably be a collection of chained `CompletableFuture` calls and timer cancellation logic, which would be considerably harder to review.

## ExpirySweepFlow

Also well structured:

```text
AWAIT_INSTANCE
      ↓
     WAIT
      ↓
     READ
      ↓
  WRITE_MARK ↺
      ↓
    DELETE ↺
      ↓
     WAIT
```

Separating the heartbeat Flow from the expiry sweep is the right decision.

A slow sweep must never directly delay that voter's heartbeat.

Sweep waits are now bounded. The remaining concerns are abandoned I/O (EPH-08) and the gap between transition selection and write submission (EPH-09).

## NodeRuntime

This is the one class I would watch as the project grows.

It currently owns:

- Lifecycle publication.
- Listener invocation.
- Hook execution.
- Flow tracking.
- Timing calculations.
- Logging.
- Diagnostics.
- Store access.
- Voting state.

It is still manageable at its current size, but it's starting to become the central convergence point for unrelated responsibilities.

I wouldn't split it immediately. I would, however, centralize lifecycle state transitions and unexpected termination handling there.

## Generated diagrams

The generated Flow diagrams and the test ensuring they stay synchronized with the annotations are excellent.

That's a particularly good engineering practice for a protocol-oriented project where the state machine is part of the correctness argument.

---

# 7. Public API and usability

## What works well

This is a good API:

```java
EphemeralNode node = Ephemra
    .node(flower, store, "worker-1")
    .voting(true)
    .listener(listener)
    .deleteHook(deleteHook)
    .start();
```

The user doesn't need to understand:

- Flower step configuration.
- The voting mark table.
- The heartbeat counter.
- Expiry transaction structure.
- Retry state machines.
- Internal thread coordination.

The reusable builder is convenient.

I also like:

```java
node.established()
```

returning a future rather than blocking startup.

And:

```java
node.close()
```

returning an asynchronous completion result.

The fact that Ephemra doesn't own or shut down the Flower engine or database pool is correct.

## What I would improve

### 7.1. Make lifecycle state observable

The current public API provides:

```java
ownerEntityId()
voting()
currentNodeId()
isCurrent(nodeId)
remainingValidity()
established()
close()
```

I would add an explicit state model.

```java
public enum NodeState {
  ESTABLISHING,
  ESTABLISHED,
  WRAPPING_UP,
  RETRYING,
  CLOSING,
  CLOSED,
  FAILED
}
```

And something like:

```java
NodeState state();

boolean isEstablished();

boolean isClosed();
```

Currently, a null `currentNodeId()` can mean several different operational conditions.

These distinctions matter when integrating health checks.

### 7.2. Provide a public diagnostics snapshot

Currently:

```java
isVotingNow()
lastLiveVoters()
```

are available on the internal `NodeRuntime`, not on the public interface.

I would expose an immutable diagnostics record, for example:

```java
public record NodeDiagnostics(
    NodeState state,
    String currentNodeId,
    boolean voting,
    boolean sweepActive,
    Duration lastSuccessfulHeartbeatAge,
    Duration lastSuccessfulSweepAge,
    int liveVoters,
    int effectiveQuorum,
    int consecutiveFailures
) {}
```

This is particularly important for detecting the scenario where the node is heartbeating but is no longer successfully voting.

### 7.3. Clarify establishment semantics

A caller could reasonably write:

```java
String id = node.established().join();
```

and assume that the returned ID remains valid until they explicitly close it.

The documentation explains automatic replacement, but the API could convey this more strongly.

One possible improvement is to expose an instance handle:

```java
EphemeralInstance instance = node.establishedInstance().join();
```

With:

```java
instance.nodeId();
instance.lost();
instance.isCurrent();
```

Then callers performing asynchronous work can bind it to a particular generation.

The current listener-based approach remains useful. The two APIs could coexist.

### 7.4. Group-level configuration

Currently, each node independently receives:

- Its config.
- Its voting role.
- Its delete hook.
- Its anomaly handler.
- Its store.

This makes inconsistent setup possible.

In particular:

```java
.voting(true)
```

without specifying a hook creates a voter with:

```java
DeleteHook.none()
```

That voter can win a deletion and commit it without performing the application cleanup configured on other voters, assuming the schema permits the deletion.

The documentation warns voters to use the same hook, but the API doesn't help enforce that.

I would consider introducing an optional group abstraction:

```java
EphemraGroup<SqlConnection> group = Ephemra
    .group(flower, store)
    .config(config)
    .deleteHook(deleteHook)
    .onAnomaly(anomalyHandler)
    .build();

EphemeralNode worker = group
    .node("worker-1")
    .start();

EphemeralNode voter = group
    .node("voter-1")
    .voting(true)
    .start();
```

This would also create a natural place for:

- Configuration validation.
- Metrics.
- Protocol versioning.
- Group-wide shutdown.
- Membership queries.
- Shared hook definitions.

I would preserve the current simple builder as a convenience API.

### 7.5. Add a minimal membership query API

If this is intended as a general ephemeral node library, users will eventually want:

```java
group.nodes();

group.nodesOf("worker-1");

group.exists(nodeId);

group.isOnline("worker-1");
```

Currently, consumers need to go through the storage SPI or write SQL.

Providing a read-oriented public API would make Ephemra useful for membership without requiring knowledge of internal tables.

It should distinguish physical row existence from stronger claims about current owner health.

---

# 8. Database schema review

The current schema is small and understandable.

```text
ephemeral_entity
ephemeral_node
ephemeral_node_mark
```

That's an advantage.

## Primary and secondary indexes

The choices are reasonable:

```sql
PRIMARY KEY (marked_node_id, marker_node_id)
```

supports checking marks on a target.

```sql
KEY idx_marker (marker_node_id)
```

supports deleting marks made by a disappearing voter.

```sql
KEY idx_owner (owner_entity_id)
```

supports membership lookup by entity.

I wouldn't introduce a large number of additional indexes without profiling.

## UUID storage

Currently:

```sql
ephemeral_node_id VARCHAR(64)
```

This is convenient and readable.

However, the code generates standard UUIDs, which fit into:

```sql
CHAR(36)
```

or:

```sql
BINARY(16)
```

A compact representation would reduce:

- Primary key size.
- Secondary index size.
- Foreign key storage.
- Mark table size.
- Snapshot transfer overhead.

For early development, I would probably keep string IDs.

But I would explicitly specify the identifier collation.

### Identifier equality

The schema inherits its database's default character set and collation.

That means identifiers that Java considers different can be equal in MySQL.

For example:

```text
Worker-A
worker-a
```

Depending on the collation, these may refer to the same database entity but different Java strings.

This matters particularly for user-provided entity identities.

Either define a case-insensitive identity policy intentionally or specify a compatible binary/case-sensitive collation and normalization rules.

## Entity foreign key

The node table has an owner index but no foreign key to `ephemeral_entity`.

The application creates the entity before inserting the node, but the database doesn't enforce that relationship.

This may be intentional to avoid additional locking or Galera interactions.

I would document whether:

```text
Every ephemeral node must have an existing entity.
```

is a database invariant or simply an application convention.

## Configurable tables

`MySqlTables` is nicely implemented.

I like that the schema file remains the source of truth rather than maintaining separate copies of the DDL in Java and SQL.

The table rendering is more disciplined than simple string concatenation, and independent table groups are operationally useful.

---

# 9. Test quality

The test architecture deserves special attention.

The original review recorded these test results before EPH-01–05:

| Suite | Tests | Recorded failures |
|---|---:|---:|
| `EphemraSimulationTest` | 28 | 0 |
| `EphemraConfigTest` | 3 | 0 |
| `EphemraFlowerTest` | 2 | 0 |
| `FlowDiagramsTest` | 1 | 0 |
| `MySqlEphemraStoreIT` | 14 | 0 |
| `MySqlTablesTest` | 4 | 0 |
| **Total** | **52** | **0** |

These are the existing report artifacts, not a fresh execution. I couldn't independently rerun the suite because Java and Gradle weren't available in this environment.

## The simulation framework is particularly good

Using:

```text
Simulated process A
    Flower engine
    Virtual scheduler
    Connection wrapper

Simulated process B
    Flower engine
    Virtual scheduler
    Connection wrapper

Shared simulated database
```

is exactly the kind of setup I'd want for this project.

It allows deterministic reproduction of:

- Process pauses.
- Complete crashes.
- Database unavailability.
- Hanging heartbeat operations.
- Delayed completions.
- Session loss.
- Re-establishment.
- Quorum changes.
- Clock skew.
- Hook failures.
- Shutdown behavior.

And importantly, you're exercising the actual production Flows.

You're not maintaining a separate simplified model of the heartbeat protocol.

That's a strong foundation.

## Missing scenarios I would add next

| Priority | Suggested test |
|---|---|
| P0 | `delayedSuccessTransitCannotRestoreExpiredLocalValidity` |
| P0 | `deletedInstanceCannotAcquireFreeClaim` |
| P0 | `clockJumpWithNonDivisibleIntervalsDoesNotShrinkLiveSetEarly` |
| P0 | `pausedVoterCannotDeleteBeforeProcessingItsOwnLoss` |
| P0 | `timedOutDeleteHookRollsBackAndReleasesOnlyPooledConnection` |
| P1 | `establishedDuringPendingLossDoesNotReturnExpiredId` |
| P0 | `unexpectedHeartbeatFlowFailureInvalidatesNode` |
| P0 | `singleFaultyVoterCannotExpireHealthyNodesUnderStrictPolicy` |
| P1 | `wrapUpTimeoutAllowsNoUnreportedOverlap` |
| P1 | `failedAsyncListenerIsReported` |
| P1 | `immediateCloseAfterStartWaitsForAllFlows` |
| P1 | `lateEnsureEntityDoesNotStartObsoleteInsert` |
| P1 | `differentExpiryConfigurationsAreRejected` |
| P1 | `voterWithHungSweepDoesNotCountAsHealthyIndefinitely` |
| P1 | `manySimultaneousFailuresEventuallyConverge` |
| P1 | `repeatedDatabaseOutagesDoNotAccumulateUnboundedWork` |

I would also add randomized simulation with reproducible seeds.

For example, randomly choosing between:

```text
Pause process
Resume process
Disconnect database
Reconnect database
Delay heartbeat
Delay snapshot
Advance reference clock
Change monotonic clock rate
Close node
Start node
Fail hook
```

Then continuously assert protocol invariants.

Particularly:

- No instance is successfully deleted twice.
- A deleted instance is never recreated.
- A committed newer heartbeat invalidates older marks.
- A node never reuses a lost identity.
- A listener never receives two establishment events without an intervening loss for the same node handle.
- No deletion commits below the configured minimum quorum.
- Under restored connectivity and stable clocks, the system eventually converges.

Your deterministic scheduler makes this unusually feasible.

---

# 10. Practicality: where I would use Ephemra

## Excellent fit

| Use case | Suitability |
|---|---|
| Worker membership | Excellent |
| Tracking connected services | Excellent |
| Database job claim cleanup | Excellent |
| Releasing abandoned application resources | Excellent |
| Recovering work after process failure | Excellent |
| Tracking multiple instances of a logical entity | Excellent |
| Service online/offline indication | Very good |
| Database-backed worker coordination | Very good |

## Good fit with additional application safeguards

| Use case | Requirement |
|---|---|
| Distributed locking | Transactional ownership validation |
| Leader election | Explicit election algorithm and fencing |
| Exclusive job execution | Ownership generation or equivalent predicate |
| Singleton scheduled tasks | Idempotency and fencing |
| External resource ownership | Receiver-enforced fencing |

## Not an ideal fit

| Use case | Reason |
|---|---|
| Sub-second failure detection | Polling and voting latency |
| Very large fully voting clusters | Snapshot amplification |
| Coordination independent of database availability | The database is the authority |
| General-purpose ZooKeeper replacement | No watches, hierarchical namespace, ordered nodes, or equivalent coordination API |
| Exactly-once external side effects | Database transactions cannot enforce external execution semantics |

I would position the project as:

> **A database-native ephemeral session and transactional resource reclamation library for MySQL, MariaDB and Galera.**

That's more precise and, in my opinion, more compelling than presenting it primarily as a ZooKeeper replacement.

---

# 11. Is the voting mechanism worth the complexity?

This is the most interesting architectural question.

Galera already provides database-level agreement and write ordering.

You could construct a much simpler system:

```text
Heartbeat version
        ↓
Single observer notices stalled version
        ↓
Conditional delete transaction
```

Why introduce voting?

Your voting mechanism provides protection against an individual observer making an incorrect failure judgment, provided the quorum configuration actually requires independent corroboration.

That is a legitimate benefit.

It also enables:

- Distributed cleanup responsibility.
- No dedicated master cleanup process.
- Redundancy.
- Multiple independent elapsed-time observations.
- Configurable availability versus caution.

Those are good properties.

However, you should recognize that there are two distinct problems being solved:

```text
Failure detection:
    Has the owner stopped making progress?

Database serialization:
    Is it still safe to delete that exact version?
```

Ephemra's voters address the first.

Galera and the conditional transaction address the second.

The voting protocol is not a consensus protocol in the Raft or Paxos sense, and it doesn't need to become one.

**I would keep voting.** I would also make it straightforward to operate with one designated voter for applications that don't require independent failure corroboration.

The current design already largely supports this.

---

# 12. Operational recommendations

Before production deployment, I'd want some basic metrics.

| Metric | Why |
|---|---|
| Heartbeat success latency | Detect database degradation |
| Time since last successful heartbeat | Detect approaching loss |
| Local instance losses by reason | Identify instability |
| Establishment retry count | Identify persistent configuration or database problems |
| Sweep duration | Detect expiry lag |
| Time since last successful sweep | Detect stuck voters |
| Live voter count | Understand effective membership |
| Effective quorum | Understand current deletion requirements |
| Outstanding marks | Detect stalled cleanup |
| Oldest pending expiration | Detect undeletable nodes |
| Successful deletions | Measure cleanup |
| Certification conflicts | Detect contention |
| Delete hook failures | Identify application cleanup problems |
| Wrap-up timeouts | Identify generation overlap risk |
| Abandoned database operations | Detect resource pressure |
| Clock anomalies | Identify timing failures |

I would keep the core library independent of Micrometer or Prometheus and expose an optional interface or diagnostics snapshots.

I'd also consider startup jitter for heartbeats and sweeps.

If hundreds of nodes start together after a deployment, their operations can synchronize:

```text
t=0   Hundreds of inserts
t=2   All voters read
t=3   Hundreds of heartbeats
t=4   All voters read
t=6   All heartbeats and all sweeps
```

A small amount of bounded jitter can improve database load distribution without materially changing the protocol.

---

# 13. Suggested development roadmap

## Phase 1 — Correctness hardening

I would do these before adding new features.

1. Prevent delayed heartbeat handling from restoring expired local validity.
2. Fence claim acquisition in the example and clarify `established()` during pending loss.
3. Cover non-divisible stall intervals and check eligibility at sweep write submission.
4. Verify transaction rollback and pool recovery after timeouts.
5. Supervise unexpected Flow termination.
6. Correct exactly-once and non-overlap guarantees.
7. Report asynchronous listener failures.
8. Add regression simulations for those behaviors.

## Phase 2 — Galera verification

1. Create a real three-member Galera test environment.
2. Pin independent voters to different database members.
3. Exercise certification conflicts and cross-member races.
4. Verify transactional hook semantics.
5. Verify behavior during membership changes and replication delays.
6. Validate connection initialization and recovery.

## Phase 3 — Operational maturity

1. Public diagnostics and health state.
2. Metrics integration points.
3. Group-level configuration.
4. Configuration compatibility checks.
5. Bounded resource consumption.
6. Measured mass-expiration performance.
7. Deployment and configuration guidance.

## Phase 4 — Higher-level coordination primitives

Only after the underlying session lifecycle is hardened:

- Membership API.
- Ownership and fencing helpers.
- Database-backed locks.
- Leader election.
- Job claim management.

I would consider placing these in separate modules rather than expanding the core session protocol indefinitely.

---

# 14. Final verdict

What I find most impressive is that the project already has a coherent distributed systems model.

You've addressed several things that are easy to overlook:

- Local monotonic observation.
- Version-based liveness evidence.
- Conservative owner deadlines.
- Non-resurrection of expired instances.
- Distinct entity and instance identities.
- Transactional resource reclamation.
- Galera certification conflicts.
- Independent heartbeat and voting processes.
- Deterministic distributed failure simulation.

The remaining problems are not primarily code cleanliness problems. They're the difficult boundaries of distributed systems: scheduler stalls, ambiguous completion, independent failure detection, transaction visibility, and the difference between losing authority and actually ceasing to act.

Those are exactly the problems I would expect to be working on after establishing a sound initial architecture.

**I would continue developing Ephemra. I would not redesign it from scratch.**

The strongest idea here is not simply that you can implement ephemeral nodes on Galera. It is that you can make the expiration of a distributed session and the reclamation of its application resources **one atomic database transaction**.

That is a genuinely useful capability, and I think it warrants a standalone project.