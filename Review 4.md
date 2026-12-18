# Ephemra production review

17 December 2026 · Ephemra `13bb43b` · Flower `e40b112` · Poplavok `63f9f85`

**Hold the release.** An ordinary slow statement can cause a hook to commit changes after its transaction rolls back. Separately, a recoverable timing race can stop a voter permanently. Both failures were reproduced. The heartbeat and conditional delete protocol is worth keeping. The highest priority is making the transaction and asynchronous wait boundaries reliable.

Poplavok currently pins `6a2e24a`. This review covers the newer checkout. A fresh checkout of the parent alone will miss several fixes and the config column. Finding numbers follow the existing reviews. Line numbers refer to the revisions above.

| Priority | Finding | Consequence |
|---|---|---|
| Blocker | EPH-22 · Hook timeout | A surviving node can have a committed deletion event. A later connection borrower can inherit writes. |
| High | EPH-28 · Duplicate establishment event | A voter fails before its first read. This is reproducible with the same future throughout. |
| High | EPH-29 · Abandoned operation can reappear | A timeout can deliver the previous operation to an unrelated step. |
| High | EPH-30 · Mixed group policies | Two voters can agree to delete an instance its owner still considers valid. |
| High | EPH-31 · Repeated slow candidates | Healthy cleanup can starve indefinitely despite every query eventually finishing. |
| Medium | EPH-23, EPH-24 | Accepted timing settings can invalidate a clock assumption. Short outages trigger avoidable instance churn. |
| Medium | EPH-32 · Shutdown visibility | A caller requesting shutdown can still obtain the old id as current. |

## Evidence

I examined the public API, both Flows, lifecycle supervision, observation and quorum logic, SQL, schema, hook contracts, Flower event bus, local Vert.x 4.5.10 sources, tests and design notes. I found no Java consumers outside the module in this checkout. Application integration remains unverified.

| Check | Result |
|---|---|
| Gradle 8.14.8, JDK 17, offline rebuild, isolated MariaDB 11.8.9 | 110 passed, only the two-member case skipped |
| Full `:Ephemra:test --rerun` with two local Galera members | **111 passed, no skips**, including 26 database tests |
| Additional cross-member fence versus delete test | 20 of 20 races settled correctly, 10 in each commit order |
| Additional timeout, scheduling and failure simulations | Counterexamples below, outside the checked-in suite |

Both members ran on one host. The results cover actual database conflicts, not a network partition, multi-host recovery, sustained load or Oracle MySQL. The extra probes were temporary. The reproductions below are proposed regression tests. No runtime changes were made.

## Findings and acceptance tests

### EPH-22 · A timed-out hook can keep writing

[NodeRuntime.java, lines 156–186](src/main/java/com/flower/ephemra/flow/NodeRuntime.java#L156) wraps a copy of the hook future in `orTimeout`. [MySqlEphemraStore.java, lines 274–298](src/main/java/com/flower/ephemra/mysql/MySqlEphemraStore.java#L274) gives the hook the pooled connection. The timeout fails the copy. The original chain can still submit SQL.

I used a one-connection pool and the real `NodeRuntime.delete` path. Insert a target and a voter, mark version zero, and request deletion with quorum one. Set `sweepTimeout` to 200 ms. Use an InnoDB outbox and chain these operations through the supplied connection.

1. Insert an early outbox row.
2. Run `SELECT SLEEP(0.8)`.
3. In the success continuation, insert a late outbox row. Return the whole chain.

**Observed on MariaDB** — delete failed with `TimeoutException`, the target survived, the early row rolled back and the late row committed. In a second run I replaced the sleep with a gate, waited for rollback, borrowed the only connection, began another transaction and opened the gate. That transaction saw the late row. Rolling it back removed the row.

Vert.x 4.5.10 `TransactionImpl.wrap` calls `checkEnd()` before delivering the statement result. On a pending rollback the end handler clears `SqlConnectionBase.tx`. The continuation can then schedule SQL outside the original transaction. Insert and loss hooks use the same pattern. Only deletion was exercised in these two probes.

**Required change** — make the store own the lifetime of hook SQL. Serialize expiry and statement submission on the connection context. Reject operations after expiry or completion, including execution of query objects created earlier. A proxy checking only calls to `SqlConnection` leaves previously obtained queries usable. Keep rollback and pool return under store control. Test both sequences above for all three hook types, also with a pre-created prepared query. Verify persisted state from an independent connection and prove the next borrower receives no writes. Increasing timeouts reduces frequency without restoring atomicity.

### EPH-28 · A normal insert can stop its own voter

[ExpirySweepFlow.java, lines 72–113](src/main/java/com/flower/ephemra/flow/ExpirySweepFlow.java#L72) registers the establishment future again after a timeout. Flower's `FlowEventBus.onFired` removes it from the registered set **when queued**. Registering that completed future again queues it twice. The first event starts voting. The second reaches `AFTER_WAIT`, which accepts loss or close and throws at line 421. Supervision then stops both Flows.

**Reproduction** — use the existing simulation machinery with defaults, hold the insert, let the voter enter its wait, then schedule release of the insert on the same scheduler at exactly 2 s, after the wait timer was scheduled. Advance to 4 s. I got `unexpected future on the event bus`, zero reads, a null current id and `onFailed`. No replacement of the establishment future was involved.

A regression test can use this sequence inside `EphemraSimulationTest`.

```java
SimProcess p = new SimProcess("A", Duration.ZERO, EphemraConfig.DEFAULTS);
p.connection.holdInserts = true;
Recorder events = new Recorder();
NodeRuntime voter = p.start(true, events);
p.scheduler.schedule(() -> {
  p.connection.holdInserts = false;
  p.connection.releaseHeld();
}, 2, java.util.concurrent.TimeUnit.SECONDS);
advanceSeconds(4.1);
assertTrue(events.nodeFailures.isEmpty());
assertNotNull(voter.currentNodeId());
assertTrue(p.connection.readsSent.get() > 0);
```

**Required change** — register once and wait for establishment or close. Both are already signalled, so periodic polling is unnecessary. Alternatively retain the registration and repeat only the wait. Repeated unregister/register cycles leave completion callbacks attached to the original future. Exercise both sides of the boundary, repeated failed inserts and shutdown.

### EPH-29 · Unregister can lose a race with timeout

[NodeRuntime.java, lines 393–400](src/main/java/com/flower/ephemra/flow/NodeRuntime.java#L393) assumes unregister removes any pending delivery. In Flower `FlowEventBus.java:108–116, 224–239, 270–301`, an event can be outside both the registered set and the queue while delivery is in progress.

**Reproduced at the bus and runtime boundary** — pause delivery using Flower's existing `beforeDeliver` test hook. Let the 200 ms timer win. In the timeout continuation call `NodeRuntime.abandon` and then `bus.next(Duration.ZERO)`. It returned the abandoned operation. Settling the expired waiter requeued the very event that unregister had missed. This is distinct from EPH-28 and needs only a single registration. I did not measure how frequently it occurs under load.

[HeartbeatFlow.java, lines 286–303 and 412–417](src/main/java/com/flower/ephemra/flow/HeartbeatFlow.java#L286) treats an unrelated event as an invalid close signal. The sweep has equivalent checks. A recoverable database timeout can therefore become terminal.

**Required change** — settle completed pending deliveries under the bus lock before removing events, and define unregister semantics for in-flight delivery. Test both timeout and successful delivery orderings with the latch. Preserve genuine close and loss events. If Flower cannot change, isolate each operation wait so stale results cannot reach another step.

### EPH-30 · One table group needs one compatible policy

[EphemraConfig.java, lines 47–73](src/main/java/com/flower/ephemra/EphemraConfig.java#L47) checks local settings. [EphemeralNodesObservationState.java, lines 134–191](src/main/java/com/flower/ephemra/flow/EphemeralNodesObservationState.java#L134) uses the observing voter's settings for all targets. Config visibility is useful but does not prevent a rollout from mixing incompatible participants.

**Simulation** — two voters used the defaults with `minQuorum(2)`. A healthy owner used a 30 s expiry, 15 s heartbeat and 3 s margin. At 14.5 s the row was deleted, `isCurrent(id)` returned true and `remainingValidity()` was 12.5 s. The first heartbeat was due at 15 s. The version guard worked exactly as written. No version change was due yet.

This violates the documented same-config deployment assumption. It is an operational hazard even with correct clocks and independent voters. A related hazard is enabling a voter with the default empty delete hook. It can win and leave claims without a cleanup path if no foreign key prevents deletion.

**Required control** — before a pilot, enforce a common deployment profile for timings, quorum floor and application hook version. For a reusable library, validate group policy at admission with an explicit rule for legacy rows and rolling upgrades. A mismatch should be observable before a voter can delete. Distinguish safety settings from purely local tuning such as pool size.

### EPH-31 · A bounded queue still needs fair retries

[ExpirySweepFlow.java, lines 281–348](src/main/java/com/flower/ephemra/flow/ExpirySweepFlow.java#L281) drops the rest of the tick on rejection. The [planner](src/main/java/com/flower/ephemra/flow/EphemeralNodesObservationState.java#L134) rebuilds the queue in snapshot order. [AbandonedWork.java, lines 28–46](src/main/java/com/flower/ephemra/flow/AbandonedWork.java#L28) correctly enforces the cap.

**Simulation** — a default voter saw three dead rows in stable order. The first two delete operations each failed after 15 s, modelling a server lock wait. The third would succeed immediately. With 5 s waits and two outstanding slots, after 300 simulated seconds the first two had 19 and 18 attempts. The third had **zero**. All three marks existed. The voter stayed alive and reported 54 withheld operations. The current hung-hook test covers one slow target with room left for the next.

**Required change** — keep the cap. Resume from the first unattempted target on the next fresh snapshot, or back off individual slow targets and avoid duplicate in-flight attempts. Revalidate version and eligibility each time. Test sustained contention at and above the cap for marks and deletes, including a changing set of rows. Alert on oldest eligible work and repeated withholding.

## Timing, API and operations

- **EPH-23.** The [clock-jump argument](docs/design.md#1-mark) budgets one early tick. The constructor accepts a 5 s tick with a 3 s margin and 10 s expiry. Two further reads are then required. One early tick could leave little more than 5 s of real observation against 7 s of local validity. This is conditional on the clock fault model. Enforce the documented sufficient condition `tickInterval <= safetyMargin` or validate an equivalent bound. Keep room for drift. The existing ceiling test uses a 6 s tick and will need adjustment.
- **EPH-24.** [HeartbeatFlow.java, lines 186–192 and 282–295](src/main/java/com/flower/ephemra/flow/HeartbeatFlow.java#L186) waits a whole interval after a fast failure. In simulation an outage from 2.999 to 6.001 s caused two failed sends and a replacement at 7 s despite recovery. Reserve time for a bounded retry with jitter and a minimum delay. Avoid a tight loop near expiry. Keep the original send-time deadline.
- **EPH-32.** [NodeRuntime.java, lines 214–266](src/main/java/com/flower/ephemra/flow/NodeRuntime.java#L214) blocks publication on close but leaves the existing instance visible until loss processing. Before running the scheduler again I observed a pending close, a non-null current id and a successful new `established()` call. Define whether withdrawal starts at request or completion. Prefer immediately withdrawing authority from new callers and keeping the old id for wrap-up. Test all four validity APIs while shutdown is pending.
- **EPH-25.** [Failure handling](src/main/java/com/flower/ephemra/flow/NodeRuntime.java#L374) invokes `onFailed` through a non-async completion. The final wrap-up can finish on a Vert.x or timer thread. Either dispatch through Flower or narrow the thread guarantee. Keep callbacks non-blocking.
- **EPH-26 and EPH-27.** The [latency estimate](docs/design.md#configuration) is optimistic. Under ideal scheduling allow up to one interval to see a version, then `ceil(N/T)` more intervals, and potentially another to observe peer marks. With defaults this is about 14 s before additional query and scheduling costs. A voter includes its own planned mark, so the extra tick is conditional. No finite worst case exists without progress assumptions. An abandoned heartbeat may commit after local loss and restart the observation period.
- **Health.** A single healthy voter with a floor of two can complete every tick while cleanup is impossible. Conflicts, quorum misses and lost races share a normal false result. Expose effective quorum, live voter count, stalled targets, matching marks, oldest pending cleanup and last successful heartbeat. Alert separately on insufficient votes, failures and backlog. A heartbeat or a completed tick alone cannot establish progress.

## Architecture and practical fit

**Keep the protocol core.** Unique instance ids separate ownership from process identity. Measuring validity from send time conservatively accounts for latency. Expiry is latched. Stalled versions require elapsed monotonic time and repeated reads. The final conditional transaction protects against intervening heartbeats, and the two foreign keys keep marks tied to their endpoints. Splitting heartbeats from sweeps, ordering notifications outside locks and supervising both Flows are good decisions. The recent shutdown and health fixes have targeted regression tests.

**Understand the quorum.** It is a majority of each observer's live set, with a floor. Two views need not intersect. This is sensible for eventual database cleanup. The database orders conflicting writes. Do not use the vote count as a leadership certificate. Three independent voters with a floor of two are a useful starting point if losing two may halt cleanup. Multiple voters in one process share a failure domain.

**Fencing showed useful evidence.** I held a fenced acquisition open on one Galera member while the other reached its delete hook. Both paths used the real store with causal waiting disabled during the race. I alternated which could finish first, checked the losing member's conflict counters and verified both members after synchronization. When deletion won, acquisition failed. When acquisition won, the first delete lost and retry released the claim. All 20 runs settled. Promote this to CI. [The fence Javadoc](src/main/java/com/flower/ephemra/mysql/MySqlEphemraStore.java#L310) overstates protection on Galera. A successful statement can still lose at commit. Wait for commit before acting, and check the claim generation on every protected use. External systems must enforce their own fencing.

**Usability.** The reusable builder and separate local listeners and SQL hooks are approachable. The README's first example starts one voter with the default floor and discards the shutdown future. Lead with a complete deployment example, including identical hooks, bounded pools, startup failure reporting and awaiting shutdown before closing resources. Explain that row existence includes closed, abandoned and unacknowledged instances. A membership query reports retained rows, not proof of present availability. Default `KEEP_WAITING` can stall restart indefinitely. Reserve `CONTINUE` for id-scoped work that can overlap.

**Schema and releases.** The scratch database inherited `utf8mb4_uca1400_ai_ci`. Owner `E` matched a query for `e`. Choose and test identity semantics, including trailing spaces, consistently across application and node tables. Ship a migration and readiness check for `config`, `fence_count`, keys and indexes. Fresh-table creation cannot upgrade an existing deployment. Publish compatible Flower and Ephemra revisions together. The current Gradle subproject works in this tree. Independent consumption needs a documented build or versioned artifacts.

## Capacity evidence

[The snapshot query](src/main/java/com/flower/ephemra/mysql/MySqlEphemraStore.java#L84) returns one row per mark or one for an unmarked node. Each voter transfers and decodes a full snapshot every tick. The join repeats the 251-byte default config for every mark even though Java parses each node once. The planner copies the live set per stalled target and does a linear membership lookup per matching-version mark. The sweep issues marks and deletes serially.

One warm connection to a local Galera member, 10 warmups then 50 sequential calls to `readEphemeralNodesSnapshot()` per case, including decoding, gave these measurements.

| Nodes | Stale marks | Median | p95 |
|---:|---:|---:|---:|
| 1,001 | 0 | 25.4 ms | 43.4 ms |
| 1,001 | 2,991 | 29.0 ms | 33.7 ms |

These short runs measure one read path. The p95 variation is too noisy to rank the cases. They exclude concurrent voters, application load, mark and delete work and network latency. For 1,000 simultaneous losses and three voters, expect up to 3,000 initial mark attempts and competing delete transactions. Even 5 ms per serial mark costs one voter 5 s before deletes begin. Measure mass failure and recovery at the intended scale before promising a fleet size. Start with fair scheduling, set lookups and shared immutable voter lists. Preserve snapshot consistency if optimizing reads.

## Release decision

1. **Before any deployment relying on cleanup**, fix EPH-22, EPH-28 and EPH-29 and add the deterministic regression cases. Keep a real database test for late writes. The in-memory transaction model cannot expose pool reuse.
2. **Before a controlled membership pilot**, enforce compatible policies, validate timing, demonstrate fair progress under slow queries, and define shutdown behavior. Exercise upgrade and rollback against a populated schema. Run the database tests in CI with explicit checks that the required cases ran. The integration suite drops tables and belongs on isolated databases.
3. **Before critical claims or leadership**, retain the cross-member fence tests, test protected use versus release, commit acknowledgement loss, member lag and failover, and verify the application's resource fencing. Test Oracle MySQL independently if advertised. Establish cleanup and recovery targets under load.

The strongest first use is coarse membership and recovery of database-owned work that can tolerate delayed cleanup. Immediate presence, hard expiry deadlines and unfenced external side effects require guarantees beyond this design.
