# Ephemra Design

Status: **implemented** (`com.flower.ephemra`; see [Code layout](#code-layout)). Based on the handwritten
notes in `Expired nodes removal protocol.pdf`; decisions not present in the notes are collected in
[Open questions](#open-questions).

Ephemra provides ZooKeeper-style **ephemeral nodes** on top of MySQL, either a single server or a Galera
cluster. An ephemeral node exists only while its owner keeps it alive with heartbeats. When the owner stops
heartbeating, the **voting nodes** agree that the node has expired, run any expiry logic, and delete it.

The point is to get session-bound liveness (membership, locks, leader election, "who is online") from a
database you already run, without operating ZooKeeper or etcd.

Ephemra is fully non-blocking. Each node runs as Flows on a [Flower](https://github.com/flower-org/flower) engine,
and talks to the database through the Vert.x reactive MySQL client; see
[Implementation on Flower](#implementation-on-flower).

## Goals

- Ephemeral nodes that disappear when their owner stops heartbeating.
- No single voter decides expiry: a **quorum** of live voting nodes must agree.
- Expiry is a single, race-free transition; heartbeats can't revive an expired node.
- Expiry can trigger custom logic exactly once (e.g. an entity status change).
- The same protocol works on a single MySQL server and on a Galera cluster.
- Anomalies (clock skew, false expiry, inconsistent marks) are detected and reported, not silently ignored.
- Fully non-blocking: no thread ever waits on I/O or sleeps.

## Non-goals (for now)

- Hierarchical paths, sequential nodes, and watches. Callers poll or use expiry hooks.
- Sub-second failure detection. Expiry takes seconds by design.
- Replacing the database's own HA. Ephemra relies on MySQL/Galera for durability and write ordering.

## Terminology

| Term | Meaning |
|------|---------|
| **Entity** | The owner identity of nodes (`EphemeralEntity`), e.g. a process or a service instance. May be long-lived ("or not so ephemeral"); only its nodes are ephemeral. |
| **Ephemeral node** | A node kept alive by heartbeats until it's closed (`EphemeralNode`). Every node is created the same way, and is either voting or non-voting. |
| **Instance** | One row of a node, with its own id. When an instance is lost, the node continues with a new one. |
| **Voting node** | A node that also runs an expiry sweep: it marks other nodes that stopped heartbeating, and expires them once a quorum agrees. Each voting node has one vote; an entity may have any number of them. |
| **Live voter** | A voting node that the *observing* voting node has seen heartbeat within the last `N` seconds. Each voter keeps its own view; there's no shared "live" flag. |
| **Heartbeat** | An update proving a node's instance is still alive. |
| **Mark** | One voting node's vote that a node has been without a heartbeat for at least `N` seconds (`EphemeralNodeMark`). |
| **Quorum** | The number of matching marks required before a node may be expired. |
| **Reference time** | The "precise time signal" (сигнал точного времени) that timestamps are checked against. |

## Data model

The notes define three tables. The columns beyond the ids are proposals needed by the protocol below.

```
EphemeralEntity 1 ──── * EphemeralNode
       1                      1
       │                      │
       * ── EphemeralNodeMark ─*
          (markerNodeId, markedNodeId)
```

```sql
CREATE TABLE ephemeral_entity (
  ephemeral_entity_id VARCHAR(64) NOT NULL PRIMARY KEY,
  status              VARCHAR(32) NULL              -- yours to define, e.g. ONLINE / OFFLINE
) ENGINE = InnoDB;

CREATE TABLE ephemeral_node (
  ephemeral_node_id  VARCHAR(64) NOT NULL PRIMARY KEY,
  owner_entity_id    VARCHAR(64) NOT NULL,
  voting             BOOLEAN     NOT NULL,          -- whether the node votes
  heartbeat_version  BIGINT      NOT NULL,          -- incremented by every heartbeat
  last_heartbeat_at  DATETIME(3) NOT NULL,          -- UTC, owner's reference time; diagnostics only
  status             ENUM('ACTIVE', 'EXPIRED') NOT NULL,
  expired_at         DATETIME(3) NULL,
  expired_by         VARCHAR(64) NULL,              -- voting node that performed the transition
  KEY idx_owner (owner_entity_id),
  KEY idx_status (status, expired_at)
) ENGINE = InnoDB;

CREATE TABLE ephemeral_node_mark (
  marked_node_id    VARCHAR(64) NOT NULL,
  marker_node_id    VARCHAR(64) NOT NULL,           -- the voting node that marked it
  observed_version  BIGINT      NOT NULL,           -- heartbeat_version the marker saw stalled
  elapsed_ms        BIGINT      NOT NULL,           -- how long the marker saw it stalled
  marked_at         DATETIME(3) NOT NULL,           -- marker's reference time
  PRIMARY KEY (marked_node_id, marker_node_id)
) ENGINE = InnoDB;
```

Notes:

- Ids are client-generated (e.g. UUIDs), so nothing depends on `AUTO_INCREMENT` behaviour under Galera.
- All tables are InnoDB with primary keys, as Galera requires.
- `DATETIME(3)` in UTC avoids `TIMESTAMP` time-zone conversion and the 2038 limit.
- Foreign keys are optional. Deletion is done explicitly (see [Delete](#4-delete)) so it doesn't depend on
  cascade behaviour.
- Table names are configurable (`MySqlTables`), so independent groups of ephemeral nodes can share a database,
  each in its own three tables. Voting nodes only see, vote on and expire nodes in their own tables. The names
  above are the defaults.
- SQL in this doc uses `:name` placeholders for readability. The implementation uses `?` placeholders with a
  Vert.x `Tuple`, and expands lists such as `:liveVoters` into one `?` per element.

## Protocol

### Keeping a node alive

A node is kept alive for as long as it isn't closed, as a sequence of **instances**, each a row with a new
id. This is the same for voting and non-voting nodes:

1. **Create**: insert an instance with a new id, `status = ACTIVE`, `heartbeat_version = 0`.
2. **Heartbeat** every `H` seconds:

   ```sql
   UPDATE ephemeral_node
      SET heartbeat_version = heartbeat_version + 1,
          last_heartbeat_at = :now
    WHERE ephemeral_node_id = :id AND status = 'ACTIVE';
   ```

   If this updates 0 rows, there's no `ACTIVE` row with the instance's id: it's **lost** (and an anomaly, if the
   node believed itself healthy).
3. **Local loss deadline**: if no heartbeat completes for `N - safetyMargin` seconds, measured on the node's
   monotonic clock from when it *sent* its last successful heartbeat, the instance is lost, even if the
   database is unreachable. Voting nodes can't start measuring before that heartbeat committed, so this keeps
   a node from relying on an instance that voters may already have expired.
4. **Lost means gone**: on any loss, the node's listener is told (`EphemeralNodeListener.onLost`), and stops
   acting on anything the node represented (lock, leadership, membership). The node waits for that wrap-up,
   at most `wrapUpTimeout`, and then starts again at step 1 with a **new** instance. A lost instance is
   never revived, since voters may already have acted on its expiry, and the old and new instances' logic
   never overlap.
5. **Failed attempts**: if creating an instance fails, or doesn't complete within `N - safetyMargin`, it's
   lost too. It may still have been inserted, in which case voters expire it. The node retries with a new
   instance after `H`, doubling up to `N`, until it succeeds or the node is closed.

Only closing ends this. For each instance the listener sees `onEstablished`, then `onLost`, in that order;
failed attempts are reported separately (`onAttemptFailed`), so permanent errors such as a missing table are
visible.

Liveness is tracked by `heartbeat_version`, not by comparing wall-clock timestamps. `last_heartbeat_at` is kept
for diagnostics and anomaly detection.

### Voting nodes

A voting node is kept alive like any other node, and also runs an **expiry sweep** while an instance is
established, voting as that instance:

- **One node, one vote**: voters are identified by node (instance) id, not by entity. An entity can run any
  number of voting nodes, and each counts.
- **Liveness is local**: each voting node decides which other voting nodes are live by watching them in its own
  stall map (see [Mark](#1-mark)). A voter is live in that view while it's `ACTIVE` and its version has changed
  within the last `N` seconds. A voter seen for the first time counts as live until `N` passes without an
  update. A voter always counts itself as live.
- **Dead voters are voted out** like any node: marked, expired and deleted by the live voters.
- **Instance loss**: when a voting node's instance is lost, its sweep stops marking and expiring
  immediately, because the others already count it as dead. It clears its stall map, and resumes as the new
  instance once one is established.
- **No voting nodes, no expiry**: non-voting nodes only keep themselves alive. If no voting node runs, stalled
  nodes stay `ACTIVE` until one does.

### Expiry sweep

Every voting node runs the following on every tick (interval `T`). This is the protocol from the notes.

#### 1. Mark

Mark ephemeral nodes that have gone `N` seconds without activity.

- Read `(ephemeral_node_id, owner_entity_id, voting, heartbeat_version)` of all `ACTIVE` nodes; every node but
  the voter itself is observed, whoever owns it.
- Keep an in-memory map `node → (version, firstSeenMonotonic)`. When the version changes, reset the entry.
- If a node's version has stayed the same for `elapsed ≥ N` on the voter's **monotonic** clock, upsert a
  mark `(node, self, observed_version = version, elapsed_ms, marked_at)`.

The same stall map gives the voter its view of which voting nodes are live (see [Voting nodes](#voting-nodes)).

Elapsed time is measured locally, so wall-clock skew between voters and database servers doesn't affect the
decision. A voter's new instance starts with an empty map and measures again, which can only delay expiry.

#### 2. Check

A node is expired only if:

- **A quorum agrees**: at least `Q` marks exist whose `observed_version` equals the node's **current**
  `heartbeat_version`, from markers that the checking voter sees as live, excluding the node itself. A
  heartbeat bumps the version, which invalidates all older marks automatically.
- **The timestamps are consistent with the reference time**, as seen by the checking voter's clock:
  - `last_heartbeat_at` and every counted mark's `marked_at` are not ahead of the reference time by more
    than `timestampTolerance`;
  - every counted mark's `marked_at` is no earlier than `last_heartbeat_at + elapsed_ms`, within
    `timestampTolerance`. A marker that claims a longer stall than its own timestamp allows has a broken
    clock or a bug.

  A violation is an anomaly. It is reported and blocks expiry of that node until the timestamps change.

**Quorum**: a majority of the voting nodes the checking voter currently sees as live, itself included and the
node being checked excluded, but never below `minQuorum`:

```
L = |live voters in this voter's view, minus the node being checked|
Q = max(minQuorum, floor(L / 2) + 1)
```

If `Q > L`, the node can't be expired from this voter's view.

Because liveness is a local view, voters that die drop out of `L` once they stop updating for `N`. After a
mass failure the survivors can still reach quorum and vote the dead ones out. `minQuorum` sets how many voters
must agree no matter how small the live set gets. The default of 1 lets a lone surviving voter clean up;
raising it trades that availability for protection against a single faulty voter.

The quorum guards against a faulty voter (bug, stalled reads) expiring healthy nodes while other voters are
running. Votes count per node: an entity running several voting nodes has several votes.

#### 3. Mark expired

Transition the node to `EXPIRED` with a single conditional update, so it can't race with heartbeats or with
other voters (`:liveVoters` is the checking voter's view, excluding the node itself):

```sql
UPDATE ephemeral_node n
   SET n.status = 'EXPIRED', n.expired_at = :now, n.expired_by = :self
 WHERE n.ephemeral_node_id = :id
   AND n.status = 'ACTIVE'
   AND n.heartbeat_version = :observedVersion
   AND (SELECT COUNT(*) FROM ephemeral_node_mark m
         WHERE m.marked_node_id = n.ephemeral_node_id
           AND m.observed_version = :observedVersion
           AND m.marker_node_id IN (:liveVoters)) >= :quorum;
```

- Exactly one voter gets `1 row affected`. That voter runs the **expiry hooks in the same transaction**, so
  expiry logic (e.g. setting the owner entity's `status`) commits atomically with the transition and runs
  exactly once.
- Everyone else gets `0 rows` (or a Galera certification conflict, see below) and moves on.
- Once `EXPIRED`, the node's heartbeat no longer matches (`status = 'ACTIVE'`), so a late heartbeat can't
  revive the node.

Hooks must be short. Long-running work should be queued from the hook, not executed inside the transaction.

#### 4. Delete

Delete `EXPIRED` nodes whose `expired_at` is older than `tombstoneGrace`, together with all references, in one
transaction per batch:

```sql
SELECT ephemeral_node_id, ... FROM ephemeral_node
 WHERE status = 'EXPIRED' AND expired_at < :graceStart ORDER BY expired_at LIMIT :batch FOR UPDATE;
-- the delete hook, for each node: your references to it (see Delete hooks)
DELETE FROM ephemeral_node_mark WHERE marked_node_id IN (:ids);
DELETE FROM ephemeral_node WHERE ephemeral_node_id IN (:ids) AND status = 'EXPIRED';
```

Any voter may run it: the nodes are locked by the transaction that deletes them, so each one is deleted, and
its delete hook committed, exactly once. On Galera, concurrent deletes on different nodes conflict at
certification, and the loser rolls back. Batches keep transactions small. The tombstone
period lets a node tell "I was expired" from "I never existed", and gives operators time to inspect
recent expirations.

Marks whose `observed_version` no longer matches their node are stale. They are ignored by Check and are
garbage-collected in the same step.

## Anomaly reporting

The notes list three anomalies. Each is reported through a callback and logged; none is silently corrected.

| Anomaly | `Anomaly.Type` | Detected by | Likely cause |
|---------|----------------|-------------|--------------|
| A timestamp is in the future relative to the reference time by more than ±30 s | `FUTURE_TIMESTAMP` | Any voter reading `last_heartbeat_at` or `marked_at` | Clock skew on the node or marker |
| A mark doesn't match the reference time signal for delete/expire | `MARK_TIME_MISMATCH` | Check step | Marker clock skew or a buggy/stalled marker |
| "Someone marked me expired, but I'm OK" | `MARKED_WHILE_HEALTHY` | A voting node: marks exist at its own current version while it heartbeats fine | A slow or faulty marker |
| ... and its heartbeat matches no `ACTIVE` row | `EXPIRED_WHILE_HEALTHY` | Any node: heartbeat updates 0 rows before its local loss deadline | False expiry: monotonic clock drift, a voter bug, or someone else deleting rows |

`Anomaly.suspectNodeId` names the node whose clock or behaviour is suspect. Each anomaly is reported once per
node, anomaly type and suspect, not on every tick.

## Expiry hooks

When one or more ephemeral nodes expire, Ephemra can run your logic. The typical case is an entity
status change, such as marking an entity `OFFLINE` when its last node expires. Hooks:

- are set on voting nodes, and run in the transaction that performs the `ACTIVE → EXPIRED` transition, on
  the voter that won it; voting nodes of one store should use the same hook;
- receive the transaction's `SqlConnection` and the expired node with its owner entity;
- may read and write other tables in the same database, asynchronously, through that connection;
- return a future and must never block (see [Callbacks](#callbacks)).

```java
CompletableFuture<Void> onExpired(SqlConnection tx, ExpiredNode node);
```

Because the transition and the hook commit together, a hook never runs for a node that didn't expire, and
never runs twice. If the hook's future fails, the whole transaction rolls back: the node stays `ACTIVE` and
the next tick tries again.

An expired node doesn't mean its entity is gone. A node gives an instance up locally before voters expire
it and starts anew, and the entity may own other nodes, so it may already have another `ACTIVE` node. A hook that changes
an entity's status should check that within the transaction, e.g. `UPDATE ephemeral_entity SET status =
'OFFLINE' WHERE ephemeral_entity_id = ? AND NOT EXISTS (SELECT 1 FROM ephemeral_node WHERE owner_entity_id =
? AND status = 'ACTIVE')`.

## Delete hooks

Your tables may reference ephemeral nodes, in ways that differ per application. A delete hook deletes those
references when Ephemra deletes the node. Delete hooks:

- are set on voting nodes, and run in the transaction that deletes the node, on the voter that deletes it,
  before the node's row is deleted, so references can be deleted first, also under foreign keys without
  `ON DELETE CASCADE`; voting nodes of one store should use the same hook;
- receive the transaction's `SqlConnection` and the expired node (`ExpiredNode`, as for expiry hooks);
- return a future and must never block.

```java
CompletableFuture<Void> onDelete(SqlConnection tx, ExpiredNode node);
```

Each node's hook commits with its delete, exactly once. If a hook's future fails, the batch's transaction
rolls back: its nodes stay `EXPIRED` and the next tick tries again. References can also be removed with
`ON DELETE CASCADE` foreign keys, without a hook, or already at expiry, in the expiry hook.

## Loss hooks

A loss hook runs on the node that lost an instance, whatever the `LossReason`, e.g. to release rows tied to the
instance. It runs in a transaction Ephemra opens for it, committed when its future completes:

```java
CompletableFuture<Void> onLost(SqlConnection tx, LostNode node);
```

`LostNode` names the instance, its owner entity, whether the node votes, and the `LossReason`. Ephemra tells
the listener and runs the loss hook together, and waits for both, at most `wrapUpTimeout`, before
establishing a new instance. A failed hook rolls its transaction back, and is logged, not retried.

A loss hook is best effort. An instance is often lost because the database is unreachable (`ABANDON`), and then
the hook fails or times out. Cleanup that must happen belongs in an expiry or a delete hook, which voting nodes
run when they expire and delete the instance's row.

## Single server vs Galera

The protocol is the same on both. What differs is how the database behaves underneath.

### Single MySQL server

- One clock and one serialization point. The conditional update is trivially race-free.
- The server is a single point of failure. While it is down, no heartbeats succeed and nothing expires.
  Nodes still apply their local loss deadline.

### Galera cluster

- **Write anywhere, certify at commit.** Concurrent conflicting writes from different Galera nodes, such as
  two voters expiring the same node, are resolved at certification: one commits and the others fail with a
  deadlock error (`ER_LOCK_DEADLOCK`, 1213). Ephemra treats that as "someone else won"; the next tick
  re-reads and sees 0 matching rows.
- **Stale reads.** Galera applies replicated write-sets asynchronously, so a read on one node can briefly miss
  a heartbeat committed on another. The version-guarded update keeps this safe: the expire either sees the new
  version and matches 0 rows, or conflicts with the heartbeat write-set and is aborted. To reduce false marks,
  Check reads should use `wsrep_sync_wait` (causal reads).
- **Primary component.** Galera nodes outside the primary component reject queries. Ephemeral nodes connected to
  them stop heartbeating, and voters among them stop marking. The majority side expires them after `N`; they
  have already given their instances up through their local loss deadline.
- **No cluster-wide row locks.** `SELECT … FOR UPDATE` locks only on the local node. Correctness therefore
  relies on conditional updates and certification, never on pessimistic locks.
- **Clocks per node.** `NOW()` is evaluated on whichever Galera node runs the statement. Ephemra doesn't use
  database time for liveness decisions; timestamps are for diagnostics and anomaly checks only.
- **Small transactions.** Galera handles large write-sets poorly, so Delete runs in batches.

The protocol's quorum and Galera's quorum are separate. Galera's quorum decides which database nodes accept
writes; Ephemra's quorum decides which voting nodes must agree before a node expires.

## Implementation on Flower

Each node runs as Flows on a Flower engine you supply. Vert.x is used only inside `MySqlEphemraStore`, for
the reactive MySQL client, at the same version as `ViUnMySql` in
[flower-org/ViUn](https://github.com/flower-org/ViUn):

```groovy
api project(':flower')
api 'io.vertx:vertx-mysql-client:4.5.10'
api 'io.vertx:vertx-sql-client:4.5.10'
api 'io.vertx:vertx-core:4.5.10'
```

### Flows

**`HeartbeatFlow`**, one per `EphemeralNode`, keeps the node alive: a daemon that only ends when the node is
closed; see its diagram in [flows/HeartbeatFlow.md](flows/HeartbeatFlow.md).

- `START` starts the node's `ExpirySweepFlow` as a child Flow (`@FlowFactory`) if the node is voting.
- `ESTABLISH` inserts a new instance and waits for it, at most `N - safetyMargin`; on failure, `BACKOFF`
  waits before the next attempt.
- `HEARTBEAT` sends the heartbeat and waits with `next(time to deadline)` for it or the close signal. If the
  deadline passes first, the instance is given up while the query is still in flight, so a hung connection
  can't delay the decision. Ephemra doesn't rely on query timeouts for this.
- `PAUSE` never sleeps past the deadline, and wakes on close.
- On a loss, `EPHEMERAL_NODE_LOST` tells the listener and waits for its wrap-up, at most `wrapUpTimeout`, before
  `ESTABLISH` starts anew. Each instance's loss is a future, which `ExpirySweepFlow` watches.
- Waits that end for reasons other than their own future (a deadline, close) unregister that future from the
  event bus, so its late completion can't wake a later wait.

Waiting steps of both Flows follow one pattern. The Step Function registers what it waits for on the Flow's
event bus, next to the close signal, and returns `bus.next(timeout)` as is. Its Transit Function then handles
what fired, in this order: first the step's own future (its main logic; the result is read with `getNow`, as
the future has already completed), then nothing fired (the wait timed out, which it interprets from its own
state: an interval, a deadline, a retry delay), and last the close signal, handled by shared helpers. Any other
future is a bug, and fails the Flow.

**`ExpirySweepFlow`**, one per voting node, is the expiry sweep; see its diagram in
[flows/ExpirySweepFlow.md](flows/ExpirySweepFlow.md).

- `AWAIT_INSTANCE` waits until the node is established, and the sweep then votes as that instance.
- `WAIT` is `FlowEventBus.next(T)` on the Flow's `@EventBus`, with two futures registered: the instance's
  loss, and the close signal. So the sweep pauses for `T` between ticks, but wakes immediately when the
  instance is lost (stop voting, clear the stall map, back to `AWAIT_INSTANCE`) or on close.
- `READ`'s Transit Function runs Mark and Check on the stall map. `EXPIRE` loops over the candidates, one
  conditional `UPDATE` per iteration, and stops early if the instance is lost meanwhile.

`Ephemra.registerFlows(engine)` registers both Flows before `engine.initialize()`, which validates them
along with your own Flows.

The diagrams in [flows/](flows/) are generated by Flower from the Flows' annotations, including their `note`s.
`FlowDiagramsTest` fails when they're out of date; regenerate them with
`EPHEMRA_UPDATE_DIAGRAMS=1 gradle :Ephemra:test --tests com.flower.ephemra.flow.FlowDiagramsTest`.

### Rules

- No JDBC, no `Thread.sleep`, and no blocking `get()` or `join()` anywhere in Ephemra. Every database call
  returns a future; Flower continues the Flow on its scheduler when the future completes.
- All waiting is Flower's: event bus waits with timeouts, and delayed Transitions. There are no Vert.x timers.
- Public API methods and `EphemraStore` return `CompletableFuture`. `MySqlEphemraStore` converts Vert.x
  `Future`s at its boundary.
- Transactions use `Pool.withTransaction`, which commits on success, rolls back on failure, and always returns
  the connection to the pool. This is the same pattern as ViUn's `MySqlTransactions.inTransaction`.
- The caller supplies the Flower engine and the `Pool`. Ephemra never shuts down or closes them.

### Scheduling and state

- Steps of one Flow run one at a time, so `ExpirySweepFlow`'s stall map needs no locks. What a node's two Flows
  share (`NodeRuntime`: the current instance, the close signal, the published status) is thread-safe,
  because Flower may run different Flows on different threads. Nodes share nothing but the engine and the store.
- At most one tick and one heartbeat per node is in flight: the next one starts only after the previous one
  ends, so a slow database delays the node instead of piling up work.
- A failure in one step is logged or reported and never ends a Flow; the next tick still runs.
- `EphemeralNode.close()` completes the close signal; the node's Flows wake from their waits and end.
- `System.nanoTime()` provides the monotonic clock; it doesn't block.

### Database access

- Mark upserts from one tick are sent together with `executeBatch`.
- The same few statements run on every tick, so callers should enable prepared-statement caching
  (`MySQLConnectOptions.setCachePreparedStatements(true)`).
- On Galera, `wsrep_sync_wait` is a session variable. It is set on every pooled connection when the connection
  is opened, through the pool's connect handler (`MySqlEphemraStore::enableCausalReads`), rather than with an
  extra statement per tick.
- Galera certification conflicts arrive as a failed future with a `MySQLException` whose error code is 1213.
  Ephemra doesn't retry them inline; the next tick re-reads.
- Stale marks are deleted only when the tick's read found some, so a steady state adds no writes.

### Callbacks

- Hooks run inside a transaction and return a future: expiry hooks in the expire transaction, delete hooks in
  the delete transaction, and loss hooks in one of their own (see [Expiry hooks](#expiry-hooks),
  [Delete hooks](#delete-hooks) and [Loss hooks](#loss-hooks)). With `MySqlEphemraStore` they run on the
  transaction's Vert.x context. Blocking or long-running work must not run inside a hook; start it after the
  commit or queue it.
- Anomaly and `EphemeralNodeListener` callbacks run on a Flower thread and must not block.

### Code layout

| Package | Contents |
|---------|----------|
| `com.flower.ephemra` | The API: `Ephemra` (`registerFlows`, and the `node(...)` builder), `EphemeralNode`, `EphemeralNodeListener`, `LossReason`, `EphemraConfig`, `ExpiryHook`, `ExpiredNode`, `DeleteHook`, `LossHook`, `LostNode`, `Anomaly`. |
| `com.flower.ephemra.store` | The storage SPI: `EphemraStore`, and the rows and requests it exchanges (`EphemeralNodeRecord`, `NodeMark`, `ExpireRequest`). |
| `com.flower.ephemra.mysql` | `MySqlEphemraStore`, the SQL from this doc, `MySqlTables` (configurable, validated table names, and the schema's `CREATE TABLE` statements for them), and `ephemra-schema.sql`. The only package that uses Vert.x. Ephemra doesn't create tables itself. |
| `com.flower.ephemra.flow` | Internals: `HeartbeatFlow`, `ExpirySweepFlow`, `EphemeralNodesObservationState` (stall map, Mark/Check logic without I/O), `NodeRuntime` (one node: the `EphemeralNode` implementation and the state its Flows share) and `EphemeralNodeInstance`. Some are public so that `Ephemra` can run them; they aren't API. |

Dependencies point from `mysql` and `flow` to `store` and the API package; `store` depends only on the API
package. `Ephemra` is the one class that reaches into `flow`.

Tests run each simulated process on its own Flower engine, backed by a virtual-time `ScheduledExecutorService`
that can be paused to model a crashed or frozen process with all its nodes. This drives the failure scenarios
deterministically, against an in-memory store. `MySqlEphemraStoreIT` runs the store and the whole protocol
against a real database when `EPHEMRA_MYSQL_HOST` is set; see the README.

## Configuration

`EphemraConfig` fields; the builder starts from these defaults.

| Setting | `EphemraConfig` field | Meaning | Default |
|---------|-----------------------|---------|---------|
| `H` | `heartbeatInterval` | Pause between a node's heartbeats | 3 s |
| `N` | `expiryThreshold` | Stall time before a voter marks a node, or stops counting a voting node as live | 10 s (≥ 3 × `H`) |
| `T` | `tickInterval` | Pause between a voting node's Mark/Check/Expire/Delete ticks | 2 s (≤ `H`) |
| | `safetyMargin` | A node gives an instance up this much earlier than `N` | 3 s |
| | `minQuorum` | Lower bound on `Q` | 1 |
| | `timestampTolerance` | Allowed timestamp disagreement before an anomaly | 30 s |
| | `tombstoneGrace` | How long `EXPIRED` rows are kept before Delete | 60 s |
| | `deleteBatchSize` | Maximum expired nodes deleted per transaction | 100 |
| | `wrapUpTimeout` | How long `onLost`'s wrap-up may take before a new instance is established anyway | 10 s |

Failed attempts to establish an instance are retried after `H`, doubling up to `N`
(`EphemraConfig.retryDelay`).

Construction fails unless `safetyMargin < N` and `H < N - safetyMargin`; otherwise nodes would give up their
instances between heartbeats. Config is per node; nodes of one store should use the same.

Worst-case detection latency is about `N + T` plus the time to collect `Q` marks.

## Failure scenarios

| Scenario | Outcome |
|----------|---------|
| A process crashes | Its nodes' versions stop changing; after `N`, voters mark them; once `Q` marks match, one voter expires each and runs the hook. |
| A process pauses (GC, VM freeze) longer than `N` | Its instances are expired; on resume their local deadlines have passed, so each node reports a loss and establishes a new instance. |
| A node can't reach the database | It reports its instance lost at its local deadline, retries establishing new ones with backoff, and succeeds once the database is back. |
| Creating an instance fails or hangs | The attempt counts as failed after at most `N - safetyMargin`, and is retried with a new instance. A row that was inserted anyway is expired by voters. |
| A node heartbeats while being expired | Either the heartbeat commits first (version changes, expire matches 0 rows) or the expire commits first (heartbeat matches 0 rows). Never both. |
| One voter has a fast clock or a bug | It marks early, but can't reach `Q` alone while other voters are live. Mark/timestamp disagreements are reported. |
| Two voters expire the same node | One commits; the other gets 0 rows or a Galera certification conflict. Hooks run once. |
| A voter's instance is lost | Its sweep stops marking and expiring, clears its stall map, and votes as the new instance once established. |
| A node is closed | Its listener is told it's lost (`CLOSED`); the row is left for voters to expire. |
| Galera partition | Minority side can't write; majority side expires the minority's nodes after `N`. |
| Many voters die at once | Dead voters drop out of each survivor's live set after `N`, so the survivors can still reach quorum, down to `minQuorum`. |
| No voting node runs | Nothing is expired until one does. |

## Open questions

1. **Reference time.** What is the "precise time signal" (сигнал точного времени): NTP-synchronized host
   clocks, the time of one designated database node, or something external? This doc uses it only for
   anomaly checks, not for liveness.
2. **Should timestamp anomalies block expiry** (proposed) or only be reported?
3. **Named nodes.** Locks and leader election need unique names. A tombstone would block re-creating the same
   name until Delete runs. Should names live in a separate unique table, or should Delete for named nodes be
   immediate?
4. **References.** Answered: your tables' references to ephemeral nodes are deleted by a delete hook (see
   [Delete hooks](#delete-hooks)), or by `ON DELETE CASCADE` foreign keys.
5. **Anomaly sink.** Log and callback only, or also an `ephemeral_anomaly` table so all nodes can see them?
6. **Scale.** Every voting node reads all `ACTIVE` nodes every tick (`voters × nodes` row reads per tick). Is
   that acceptable for the expected sizes, or should voters shard the work?
