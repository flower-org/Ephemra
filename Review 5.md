# Ephemra production review, 17 December 2026

**Hold release.** Ephemra `5241ab5` adds only review documents over `13bb43b`. Flower is still at `e40b112`. The transaction integrity and voter failures in [Review 4](Review%204.md) remain open. The parent now pins the reviewed Ephemra commit.

This was a manual follow-up focused on lifecycle, asynchronous waits and transaction boundaries. No dedicated Guardian runner or checklist was available. Finding numbers below refer to Review 4 where earlier reports reuse IDs.

## EPH-34 · Medium · Repeated losses can accumulate pending transactions under CONTINUE

A node with a loss hook can keep establishing through a healthy heartbeat pool while the sweep pool cannot start a transaction. Each loss adds another request. A finite pool queue or acquisition timeout can limit this backlog. With no such limit, the application can retain pending work for every lost instance and run delayed cleanup when the pool recovers.

[NodeRuntime.java](src/main/java/com/flower/ephemra/flow/NodeRuntime.java#L161) bounds the future returned by the hook. [MySqlEphemraStore.java](src/main/java/com/flower/ephemra/mysql/MySqlEphemraStore.java#L329) first needs a connection and transaction before it invokes that hook. The timer therefore does not cover acquisition, transaction start or completion. [HeartbeatFlow.java](src/main/java/com/flower/ephemra/flow/HeartbeatFlow.java#L384) stops waiting under CONTINUE. The next loss calls the runner again at NodeRuntime lines 519–523 without tracking the earlier request. The existing counters explicitly cover heartbeat and sweep operations only. Default KEEP_WAITING prevents repeated issuance but can leave close waiting indefinitely.

**Focused reproduction.** I drove NodeRuntime directly with a fake store retaining each runLossHook future before hook invocation. With CONTINUE, a 5 ms wrap-up timeout and maxAbandonedOperations set to one, I published and lost five distinct instances 30 ms apart. Five requests remained pending. Both operation snapshots reported zero outstanding, abandoned and withheld. This verifies runtime accounting. The probe simulated the flow's decision to continue and did not exercise a real pool.

**Recommendation.** Bound and expose pending loss transactions separately. At capacity, apply backpressure before establishing another instance so cleanup is preserved. Release capacity only when the underlying transaction settles. Cover this with a full heartbeat flow test that stalls acquisition across several loss cycles, then drains the queue and checks that each lost id receives cleanup once.

## EPH-35 · Medium · Sweep read starvation under sustained write contention

Found while fixing EPH-31. The tick's snapshot read is issued through the same `maxAbandonedOperations` budget as marks and deletes ([ExpirySweepFlow.java](src/main/java/com/flower/ephemra/flow/ExpirySweepFlow.java), `READ`). When slow marks or deletes, e.g. ones waiting on a row lock, hold every slot, the read is withheld and the tick ends. Stall detection needs `N` of unchanged version and `ceil(N/T)` further reads, so it advances only on the ticks that find a free slot.

**Observed in simulation.** I used T = 500 ms, N = 5 s, sweepTimeout = 2 s and two slots, with two targets whose deletes each waited 7 s on a lock and were retried indefinitely. A third node that stopped heartbeating was not seen as stalled within 20 s. Without contention, a stall is seen after about 6 s. Detection is delayed, not prevented. Once a node is stalled, the EPH-31 queue still bounds when it gets a slot.

**Trade-offs.** Reserving one of the two existing slots for reads halves write capacity. Adding a separate read slot raises the resource budget. Neither removes the delay from sequential waits within a tick: each abandoned mark or delete still holds the Flow for up to `sweepTimeout` before the next item.

**Recommendation.** Measure first. Record the interval between successful snapshots under sustained contention (`SweepHealth.sinceLastSnapshot` exposes the latest one), then decide whether independent read capacity is justified. Track alongside the oldest-pending-work metric deferred from EPH-31. No new configuration until the measurement justifies it.

## Release gates carried forward

- **Blocker, EPH-22.** NodeRuntime lines 171–186 still time out a copy of the hook future. The original chain can continue using the connection after rollback. Require a database test with a delayed first statement, a chained write and connection reuse. Verify no write escapes rollback and the next borrower sees clean state.
- **High, EPH-28 and EPH-29.** ExpirySweepFlow lines 81–112 can register the same establishment again. Flower's FlowEventBus removes registration before delivery at line 254. Require the tied insert and timer regression plus the unregister during delivery case from Review 4. Verify voting continues and no abandoned result reaches a later wait.

These gates are based on source inspection and the prior reproductions. I did not rerun those reproductions.

## Validation

Gradle 8.14.8 and JDK 17, offline `:Ephemra:test --rerun-tasks` succeeded. JUnit reported 85 passed, 26 skipped, zero failures or errors. All skips were in MySqlEphemraStoreIT. This run provides no MySQL or Galera integration evidence.
