# Ephemra production review

17 December 2026 · Ephemra `13bb43b` · Flower `e40b112` · Poplavok `63f9f85`

Poplavok currently pins `6a2e24a`. This review covers the newer checkout. A fresh checkout of the parent alone will miss several fixes and the config column. Finding numbers follow the existing reviews. Line numbers refer to the revisions above.

## Evidence

I examined the public API, both Flows, lifecycle supervision, observation and quorum logic, SQL, schema, hook contracts, Flower event bus, local Vert.x 4.5.10 sources, tests and design notes. I found no Java consumers outside the module in this checkout. Application integration remains unverified.

| Check | Result |
|---|---|
| Gradle 8.14.8, JDK 17, offline rebuild, isolated MariaDB 11.8.9 | 110 passed, only the two-member case skipped |
| Full `:Ephemra:test --rerun` with two local Galera members | **111 passed, no skips**, including 26 database tests |
| Additional cross-member fence versus delete test | 20 of 20 races settled correctly, 10 in each commit order |

Both members ran on one host. The results cover actual database conflicts, not a network partition, multi-host recovery, sustained load or Oracle MySQL. The extra probes were temporary. No runtime changes were made.

## Timing, API and operations

- **EPH-25.** [Failure handling](src/main/java/com/flower/ephemra/flow/NodeRuntime.java#L374) invokes `onFailed` through a non-async completion. The final wrap-up can finish on a Vert.x or timer thread. Either dispatch through Flower or narrow the thread guarantee. Keep callbacks non-blocking.
- **EPH-26 and EPH-27.** The [latency estimate](docs/design.md#configuration) is optimistic. Under ideal scheduling allow up to one interval to see a version, then `ceil(N/T)` more intervals, and potentially another to observe peer marks. With defaults this is about 14 s before additional query and scheduling costs. A voter includes its own planned mark, so the extra tick is conditional. No finite worst case exists without progress assumptions. An abandoned heartbeat may commit after local loss and restart the observation period.
- **Health.** A single healthy voter with a floor of two can complete every tick while cleanup is impossible. Conflicts, quorum misses and lost races share a normal false result. Expose effective quorum, live voter count, stalled targets, matching marks, oldest pending cleanup and last successful heartbeat. Alert separately on insufficient votes, failures and backlog. A heartbeat or a completed tick alone cannot establish progress.

## Architecture and practical fit

**Keep the protocol core.** Unique instance ids separate ownership from process identity. Measuring validity from send time conservatively accounts for latency. Expiry is latched. Stalled versions require elapsed monotonic time and repeated reads. The final conditional transaction protects against intervening heartbeats, and the two foreign keys keep marks tied to their endpoints. Splitting heartbeats from sweeps, ordering notifications outside locks and supervising both Flows are good decisions. The recent shutdown and health fixes have targeted regression tests.

**Understand the quorum.** It is a majority of each observer's live set, with a floor. Two views need not intersect. This is sensible for eventual database cleanup. The database orders conflicting writes. Do not use the vote count as a leadership certificate. Three independent voters with a floor of two are a useful starting point if losing two may halt cleanup. Multiple voters in one process share a failure domain.

**Fencing showed useful evidence.** I held a fenced acquisition open on one Galera member while the other reached its delete hook. Both paths used the real store with causal waiting disabled during the race. I alternated which could finish first, checked the losing member's conflict counters and verified both members after synchronization. When deletion won, acquisition failed. When acquisition won, the first delete lost and retry released the claim. All 20 runs settled. External systems must enforce their own fencing.

**Usability.** The reusable builder and separate local listeners and SQL hooks are approachable. The README's first example starts one voter with the default floor and discards the shutdown future. Lead with a complete deployment example, including identical hooks, bounded pools, startup failure reporting and awaiting shutdown before closing resources. Explain that row existence includes closed, abandoned and unacknowledged instances. A membership query reports retained rows, not proof of present availability. Default `KEEP_WAITING` can stall restart indefinitely. Reserve `CONTINUE` for id-scoped work that can overlap.

**Schema and releases.** Ship a migration and readiness check for `config`, `fence_count`, keys and indexes. Fresh-table creation cannot upgrade an existing deployment. Publish compatible Flower and Ephemra revisions together. The current Gradle subproject works in this tree. Independent consumption needs a documented build or versioned artifacts.

## Capacity evidence

[The snapshot query](src/main/java/com/flower/ephemra/mysql/MySqlEphemraStore.java#L84) returns one row per mark or one for an unmarked node. Each voter transfers and decodes a full snapshot every tick. The join repeats the 251-byte default config for every mark even though Java parses each node once. The planner copies the live set per stalled target and does a linear membership lookup per matching-version mark. The sweep issues marks and deletes serially.

One warm connection to a local Galera member, 10 warmups then 50 sequential calls to `readEphemeralNodesSnapshot()` per case, including decoding, gave these measurements.

| Nodes | Stale marks | Median | p95 |
|---:|---:|---:|---:|
| 1,001 | 0 | 25.4 ms | 43.4 ms |
| 1,001 | 2,991 | 29.0 ms | 33.7 ms |

These short runs measure one read path. The p95 variation is too noisy to rank the cases. They exclude concurrent voters, application load, mark and delete work and network latency. For 1,000 simultaneous losses and three voters, expect up to 3,000 initial mark attempts and competing delete transactions. Even 5 ms per serial mark costs one voter 5 s before deletes begin. Measure mass failure and recovery at the intended scale before promising a fleet size. Start with fair scheduling, set lookups and shared immutable voter lists. Preserve snapshot consistency if optimizing reads.

## Release decision

1. **Before a controlled membership pilot**, exercise upgrade and rollback against a populated schema. Run the database tests in CI with explicit checks that the required cases ran. The integration suite drops tables and belongs on isolated databases.
2. **Before critical claims or leadership**, test protected use versus release, commit acknowledgement loss, member lag and failover, and verify the application's resource fencing. Test Oracle MySQL independently if advertised. Establish cleanup and recovery targets under load.

The strongest first use is coarse membership and recovery of database-owned work that can tolerate delayed cleanup. Immediate presence, hard expiry deadlines and unfenced external side effects require guarantees beyond this design.
