# Ephemra — project review

The ratings in the first table and the 52-test report are the original baseline. Sections 1,
3 and 9 include the current assessment through `cd9ce33`.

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

**Current verdict:** I'd pilot Ephemra for worker membership and transactional cleanup with
independent voters. The strongest improvement is that the owner, the sweep and the application
can now distinguish loss of local validity, loss of voting capacity and committed changes in
the database. I would fix the lifecycle lock issue below before deploying applications that
coordinate multiple node handles, and verify certification on separate Galera members before
depending on exclusive ownership.

| Updated area | Rating | What changed |
|---|---:|---|
| Correctness | 8/10 | Expiry is final, close wins before publication, and membership changes write a common entity row. Cross-node callbacks still need attention. |
| Public API | 9/10 | Validity checks, `onFailed`, transactional insert hooks and `SweepHealth` make the lifecycle easier to use. |
| Operational practicality | 8.5/10 | Independent pools, bounded abandoned work and sweep metrics make outages easier to manage. Group compatibility remains manual. |
| Production readiness | 7.5/10 | Suitable for a controlled membership pilot. Multi-primary behavior and recovery under load are not yet demonstrated by the available reports. |

The Galera and scalability ratings stay unchanged. The design now addresses membership write
skew, but the cross-member test was skipped, and every voter still reads the full group.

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

Renewal also checks the previous deadline before extending it.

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
| EPH-09 | 🟠 Medium | Sweep operations can be initiated after voter loss |
| EPH-10 | 🟠 Medium | Delete hook invocation is not exactly once |
| EPH-11 | 🟠 Medium | Failed causal-read configuration is silently tolerated operationally |
| EPH-12 | 🟡 Low-medium | Configuration consistency is not enforced |
| EPH-13 | 🟡 Low-medium | Shutdown has a child-Flow registration race |
| EPH-14 | 🟡 Low | Entity rows accumulate indefinitely |
| EPH-18 | 🟠 Medium-high | Inline `established()` continuations can deadlock two node handles |
| EPH-19 | 🟡 Medium | The Galera membership test can mistake unrelated failures for certification conflicts |
| EPH-20 | 🟡 Low | Concurrent sweep health sampling can report negative ages |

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

**Location:** `mysql/MySqlEphemraStore.java`, `enableCausalReads()`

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

TODO: add config to Node itself in store?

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

**Location:** `flow/NodeRuntime.java:232-239`, `flow/HeartbeatFlow.java:81`

The node's `close()` takes a snapshot of the currently registered Flow futures.

```java
CompletableFuture.allOf(flows.toArray(new CompletableFuture<?>[0]))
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

**Location:** `mysql/MySqlEphemraStore.java`, `insertNodeVertx()`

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

With `membership_version`, an entity row is also the serialization point for membership changes.
Do not prune it while nodes still reference it. `deleteVertx()` currently ignores the affected
row count of `bumpEntitySql`. If that row is missing, the delete can proceed without the shared
write. Check for one updated row or explicitly enforce the parent-row invariant before pruning.

---

## EPH-18. Inline establishment continuations can deadlock two nodes

**Severity: Medium-high.** `flow/NodeRuntime.java:219–239,314–323,428–435,569–571`.
This is a source-level concurrency finding, not a reproduced outage.

The listener queue runs outside the lifecycle lock, but the public future is a second path
to application code. `established()` returns a `thenApply` stage of `nextEstablished`.
Completing that future under `synchronized (this)` can execute dependent, non-async callbacks
inline. Consider two pending establishments on separate Flower threads:

```java
a.established().thenRun(() -> b.close());
b.established().thenRun(() -> a.close());
```

If both reach their continuations together, A's thread holds A's monitor and requests B's in
`close()`. B's thread holds B's monitor and requests A's. Neither application callback calls
`join()` or waits for I/O, yet both heartbeat Flows can stop progressing. Exceptional completion
under the same lock can also invoke `whenComplete` callbacks.

**Recommendation:** Decide publication, failure and close under the lock, then deliver the
captured future completions outside it in lifecycle order. Preserve the decision that close
wins over an unpublished instance. Avoid simply rereading `nextEstablished` after unlocking:
loss may already have replaced it.

**Regression:** Attach non-async continuations before publication and record
`Thread.holdsLock(node)` inside each callback. Require `false` for success, failure and close.
Exercise simultaneous publication and cross-close with a bounded two-thread test; a single
virtual scheduler cannot cover this interleaving.

---

## EPH-19. The Galera membership test can pass for the wrong reason

**Severity: Medium (test confidence).** `mysql/MySqlEphemraStoreIT.java:796–892`.

`onGaleraConcurrentMembershipChangesConflictAndSettle` checks that the two attempts did not
**both** commit, then retries missing changes. This allows zero initial winners. In the replacement
race, `succeeded()` also treats every `ExecutionException` as a losing insert. A transient client
failure followed by a successful retry can satisfy the final assertions without demonstrating
that the shared entity write caused a certification conflict.

**Recommendation:** Separate convergence from conflict verification. Keep the final assertions
on both members. In the controlled two-writer case, verify that both reached the barrier, record
the actual database outcomes before retrying, and require the expected winner and conflict.
Do not classify a timeout or an unrelated SQL error as certification. Since `delete()` maps
several outcomes to `false`, capture the cause at the store boundary in the test.

---

## EPH-20. Sweep health can report a negative age

**Severity: Low (diagnostics).** `flow/NodeRuntime.java:265`, `flow/SweepTicks.java:87,110–115`.

`sweepHealth()` samples the clock before entering the synchronized `snapshot()` method. A
concurrent sweep can publish a newer snapshot or tick timestamp in between. Subtracting that
timestamp from the earlier sample returns a negative `Duration`. This affects monitoring,
not the expiry decision.

Sample the clock while holding the same lock as the timestamps, or clamp both ages to zero.
Test a health read paused after sampling while the sweep records a later completion.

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

Ephemra now increments `membership_version` on the same entity row in both transactions.
The README's insert and delete hooks update status in those transactions, so concurrent
membership changes for one entity conflict even when they affect different node rows.

Alternatively, derive online status directly from the existence of nodes instead of maintaining a redundant materialized status.

### 4.2. Real multi-primary testing

Before release, run `onGaleraConcurrentMembershipChangesConflictAndSettle` against two distinct
Galera members. The recorded run skipped it because `EPHEMRA_GALERA_HOST_2` was unset.
Verify the endpoints resolve to distinct members and distinguish conflicts from other failures
as described in EPH-19. A matched `fence()` update is not proof of a committed acquisition.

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

Heartbeat and sweep Flows now have separate limits on abandoned operations. The gap between sweep transition selection and write submission remains (EPH-09).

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
abandonedHeartbeatOperations()
abandonedSweepOperations()
sweepHealth()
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

`sweepHealth()` now provides an immutable snapshot of sweep progress, failure streaks and
operation outcomes. Its `votingNow()` flag describes lifecycle state, not voting capacity.
Use the ages and counters together. The following accessors remain internal:

```java
isVotingNow()
lastLiveVoters()
```

are available on the internal `NodeRuntime`, not on the public interface.

For group-level troubleshooting, I would complement `SweepHealth` with lifecycle and quorum
information, for example:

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

Use a disposable database: `MySqlEphemraStoreIT` drops and recreates tables. On distinct Galera
members, verify committed cleanup, no orphan claims and rejection of deletes based on superseded
heartbeat versions. Test rollback and reuse of a one-connection pool after a hook timeout;
simulation time alone does not exercise JDK `orTimeout`.

The test architecture deserves special attention.

The original review recorded these test results:

| Suite | Tests | Recorded failures |
|---|---:|---:|
| `EphemraSimulationTest` | 28 | 0 |
| `EphemraConfigTest` | 3 | 0 |
| `EphemraFlowerTest` | 2 | 0 |
| `FlowDiagramsTest` | 1 | 0 |
| `MySqlEphemraStoreIT` | 14 | 0 |
| `MySqlTablesTest` | 4 | 0 |
| **Total** | **52** | **0** |

**Latest available XML reports:** 88 tests across nine suites, **87 passed, one skipped,
zero failures or errors**. These are recorded results, not a fresh execution. Java and Gradle
weren't available in this environment.

| Coverage | Passed | Skipped |
|---|---:|---:|
| Distributed simulations | 46 | 0 |
| MySQL store integration | 20 | 1 |
| Instance, observation and runtime lifecycle | 11 | 0 |
| Configuration, Flower, diagrams and table names | 10 | 0 |

The skipped case is the two-member Galera membership race in section 4.2. The simulations
cover late results, terminal failure, close before publication and degraded voting. They
complement rather than replace concurrent JVM and multi-primary database tests.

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
| P0 | `establishmentContinuationsRunOutsideLifecycleMonitor` |
| P0 | `galeraMembershipRaceRejectsNonConflictFailures` |
| P1 | `concurrentSweepHealthAgesAreNonNegative` |
| P0 | `galeraConcurrentFenceAndDeleteLeaveNoOrphanClaim` |
| P1 | `oneEarlySchedulerTickPreservesOwnerLossOrderingWithDefaultMargin` |
| P0 | `pausedVoterCannotDeleteBeforeProcessingItsOwnLoss` |
| P0 | `timedOutDeleteHookRollsBackAndReleasesOnlyPooledConnection` |
| P0 | `singleFaultyVoterCannotExpireHealthyNodesUnderStrictPolicy` |
| P1 | `immediateCloseAfterStartWaitsForAllFlows` |
| P1 | `differentExpiryConfigurationsAreRejected` |
| P1 | `manySimultaneousFailuresEventuallyConverge` |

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

- **Fencing:** `MySqlEphemraStore.fence()` writes the instance during acquisition. Publish
  ownership only after commit: a matched update is not a cluster-wide lock. Existing groups
  need `fence_count BIGINT NOT NULL DEFAULT 0` on each node table; `CREATE TABLE IF NOT EXISTS`
  does not migrate an existing table.
- **Lifecycle:** `KEEP_WAITING` can delay shutdown indefinitely. `CONTINUE` permits overlap.
  Scope cleanup to the lost ID. `onFailed` can run on the thread completing a wrap-up, so
  listeners should not depend on Flower thread affinity.
- **Timing:** `N + T` is not a worst-case bound. Observing the final heartbeat can take almost
  `T`, followed by `ceil(N/T)` successful intervals and possibly another snapshot to see peer
  marks. Measure backlog recovery and heartbeat latency during mass departures.
- **Capacity:** Per-Flow limits do not bound a shared pool globally. Under `CONTINUE`, pending
  loss-hook transactions are outside those limits.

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

Prioritize EPH-18 before adding new lifecycle callbacks. The public future and the listener
queue need the same guarantee that application code runs outside the lifecycle monitor.

I would do these before adding new features.

1. Surface the `tickInterval ≤ safetyMargin` recommendation in configuration guidance and simulate an early scheduler tick.
2. Document the `fence_count` migration and the distinction between a matched fence and a committed claim.
3. Check voter eligibility at sweep write submission.
4. Verify transaction rollback and pool recovery after timeouts.
5. Correct exactly-once guarantees.
6. Add regression simulations for those behaviors.

## Phase 2 — Galera verification

1. Create a real three-member Galera test environment.
2. Pin independent voters to different database members.
3. Exercise certification conflicts and cross-member races.
4. Verify transactional hook semantics.
5. Verify behavior during membership changes and replication delays.
6. Validate connection initialization and recovery.

## Phase 3 — Operational maturity

1. Extend public sweep diagnostics with lifecycle state and effective quorum.
2. Metrics integration points.
3. Group-level configuration.
4. Configuration compatibility checks.
5. Measure shared-pool pressure with per-Flow limits and slow insert hooks.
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