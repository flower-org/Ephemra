# Ephemra Design

Status: **implemented** (`com.flower.ephemra`; see [Code layout](#code-layout)). Based on the handwritten
notes in `Expired nodes removal protocol.pdf`; decisions not present in the notes are collected in
[Open questions](#open-questions).

Ephemra provides ZooKeeper-style **ephemeral nodes** on top of MySQL, either a single server or a Galera
cluster. An ephemeral node exists only while its owner keeps it alive with heartbeats. When the owner stops
heartbeating, the other participants agree that the node has expired, run any expiry logic, and delete it.

The point is to get session-bound liveness (membership, locks, leader election, "who is online") from the
database an application already runs, without operating ZooKeeper or etcd.

Ephemra is fully non-blocking. Each holder runs as Flows on a [Flower](https://github.com/flower-org/flower) engine, and
talks to the database through the Vert.x reactive MySQL client; see
[Implementation on Flower](#implementation-on-flower).

## Goals

- Ephemeral nodes that disappear when their owner stops heartbeating.
- No single process decides expiry: a **quorum** of participants must agree.
- Expiry is a single, race-free transition; heartbeats can't revive an expired node.
- Expiry can trigger application logic exactly once (e.g. an entity status change).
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
| **Entity** | A participant identity (`EphemeralEntity`). May be long-lived ("or not so ephemeral"); only its nodes are ephemeral. |
| **Ephemeral node** | A row owned by one entity and kept alive by that entity's heartbeats. |
| **Owner** | The entity that created and heartbeats a node. |
| **Holder** | A running Ephemra participant. Every holder is an entity with one **holder node** (an ephemeral node of kind `HOLDER`) that it heartbeats. It also heartbeats its own nodes and runs the expiry protocol for everyone else's. |
| **Live holder** | A holder that the *observing* holder has seen heartbeat its holder node within the last `N` seconds. Each holder keeps its own view; there's no shared "live" flag. |
| **Heartbeat** | An owner's update proving its node is still alive. |
| **Mark** | One holder's vote that a node has been without a heartbeat for at least `N` seconds (`EphemeralNodeMark`). |
| **Quorum** | The number of matching marks required before a node may be expired. |
| **Reference time** | The "precise time signal" (сигнал точного времени) that timestamps are checked against. |

## Data model

The notes define three tables. The columns beyond the ids are proposals needed by the protocol below.

```
EphemeralEntity 1 ──── * EphemeralNode
       1                      1
       │                      │
       * ── EphemeralNodeMark ─*
          (markerEntityId, markedNodeId)
```

```sql
CREATE TABLE ephemeral_entity (
  ephemeral_entity_id VARCHAR(64) NOT NULL PRIMARY KEY,
  status              VARCHAR(32) NULL              -- application-defined, e.g. ONLINE / OFFLINE
) ENGINE = InnoDB;

CREATE TABLE ephemeral_node (
  ephemeral_node_id  VARCHAR(64) NOT NULL PRIMARY KEY,
  owner_entity_id    VARCHAR(64) NOT NULL,
  kind               ENUM('NODE', 'HOLDER') NOT NULL, -- HOLDER: the owner's holder node
  heartbeat_version  BIGINT      NOT NULL,          -- incremented by every heartbeat
  last_heartbeat_at  DATETIME(3) NOT NULL,          -- UTC, owner's reference time; diagnostics only
  status             ENUM('ACTIVE', 'EXPIRED') NOT NULL,
  expired_at         DATETIME(3) NULL,
  expired_by         VARCHAR(64) NULL,              -- holder that performed the transition
  KEY idx_owner (owner_entity_id),
  KEY idx_status (status, expired_at)
) ENGINE = InnoDB;

CREATE TABLE ephemeral_node_mark (
  marked_node_id    VARCHAR(64) NOT NULL,
  marker_entity_id  VARCHAR(64) NOT NULL,
  observed_version  BIGINT      NOT NULL,           -- heartbeat_version the marker saw stalled
  elapsed_ms        BIGINT      NOT NULL,           -- how long the marker saw it stalled
  marked_at         DATETIME(3) NOT NULL,           -- marker's reference time
  PRIMARY KEY (marked_node_id, marker_entity_id)
) ENGINE = InnoDB;
```

Notes:

- Ids are client-generated (e.g. UUIDs), so nothing depends on `AUTO_INCREMENT` behaviour under Galera.
- All tables are InnoDB with primary keys, as Galera requires.
- `DATETIME(3)` in UTC avoids `TIMESTAMP` time-zone conversion and the 2038 limit.
- Foreign keys are optional. Deletion is done explicitly (see [Delete](#4-delete)) so it doesn't depend on
  cascade behaviour.
- Table names are configurable (`MySqlTables`), so independent groups of ephemeral nodes can share a database,
  each in its own three tables. Holders only see, vote on and expire nodes in their own tables. The names
  above are the defaults.
- SQL in this doc uses `:name` placeholders for readability. The implementation uses `?` placeholders with a
  Vert.x `Tuple`, and expands lists such as `:liveHolders` into one `?` per element.

## Protocol

### Owner: create and heartbeat

1. **Create**: insert the node with `status = ACTIVE`, `heartbeat_version = 0`.
2. **Heartbeat** every `H` seconds:

   ```sql
   UPDATE ephemeral_node
      SET heartbeat_version = heartbeat_version + 1,
          last_heartbeat_at = :now
    WHERE ephemeral_node_id = :id AND status = 'ACTIVE';
   ```

   If this updates 0 rows, the node has been expired or deleted. The owner must treat this as **session loss**:
   stop acting on anything the node represented (lock, leadership, membership), report the anomaly if it
   believed itself healthy, and create a **new** node if it wants to continue.
3. **Local loss deadline**: if the owner can't complete a heartbeat for `N - safetyMargin` seconds, measured
   on its monotonic clock from when it *sent* its last successful heartbeat, it must assume the node is lost,
   even if the database is unreachable. Other holders can't start measuring before that heartbeat committed,
   so this keeps the owner from acting on a node that others may already have expired.

Liveness is tracked by `heartbeat_version`, not by comparing wall-clock timestamps. `last_heartbeat_at` is kept
for diagnostics and anomaly detection.

### Holders

A holder's record is its **holder node**: an ordinary ephemeral node with `kind = 'HOLDER'`, owned by the
holder's entity. Everything above applies to it unchanged.

- **Register**: on start, a holder creates a new holder node and heartbeats it like any other node. The
  entity id can stay the same across restarts; the holder node id is new each time.
- **Liveness is local**: each holder decides which other holders are live by watching their holder nodes in
  its own stall map (see [Mark](#1-mark)). A holder is live in that view while its holder node is `ACTIVE`
  and its version has changed within the last `N` seconds. A holder seen for the first time counts as live
  until `N` passes without an update. A holder always counts itself as live.
- **Dead holders are voted out**: a holder that stops heartbeating gets its holder node marked, expired, and
  deleted by the live holders through the normal tick, so dead holder records don't pile up.
- **Holder session loss**: if a holder's own holder node is lost (its heartbeat updates 0 rows, or its local
  loss deadline passes), it stops marking and expiring immediately, because the others already count it as
  dead. It clears its stall map, registers a new holder node, and then resumes. Its other nodes are not
  affected; each one lives or dies by its own heartbeat.

### Holder tick

Every holder runs the following on every tick (interval `T`). This is the protocol from the notes.

#### 1. Mark

Mark ephemeral nodes that have gone `N` seconds without activity.

- Read `(ephemeral_node_id, owner_entity_id, kind, heartbeat_version)` of all `ACTIVE` nodes not owned by
  this holder, including other holders' holder nodes.
- Keep an in-memory map `node → (version, firstSeenMonotonic)`. When the version changes, reset the entry.
- If a node's version has stayed the same for `elapsed ≥ N` on the holder's **monotonic** clock, upsert a
  mark `(node, self, observed_version = version, elapsed_ms, marked_at)`.

The same stall map gives the holder its view of which holders are live (see [Holders](#holders)).

Elapsed time is measured locally, so wall-clock skew between holders and database nodes doesn't affect the
decision. A restarted holder loses its map and starts measuring again, which can only delay expiry.

#### 2. Check

A node is expired only if:

- **A quorum agrees**: at least `Q` marks exist whose `observed_version` equals the node's **current**
  `heartbeat_version`, from markers that the checking holder sees as live holders, excluding the owner. A
  heartbeat bumps the version, which invalidates all older marks automatically.
- **The timestamps are consistent with the reference time**, as seen by the checking holder's clock:
  - `last_heartbeat_at` and every counted mark's `marked_at` are not ahead of the reference time by more
    than `timestampTolerance`;
  - every counted mark's `marked_at` is no earlier than `last_heartbeat_at + elapsed_ms`, within
    `timestampTolerance`. A marker that claims a longer stall than its own timestamp allows has a broken
    clock or a bug.

  A violation is an anomaly. It is reported and blocks expiry of that node until the timestamps change.

**Quorum**: a majority of the holders the checking holder currently sees as live, itself included and the
owner excluded, but never below `minQuorum`:

```
L = |live holders in this holder's view, minus the owner|
Q = max(minQuorum, floor(L / 2) + 1)
```

If `Q > L`, the node can't be expired from this holder's view.

Because liveness is a local view, holders that die drop out of `L` once they stop updating for `N`. After a
mass failure the survivors can still reach quorum and vote the dead holders out. `minQuorum` sets how many
holders must agree no matter how small the live set gets. The default of 1 lets a lone surviving holder clean
up; raising it trades that availability for protection against a single faulty holder.

The quorum guards against a faulty holder (bug, stalled reads) expiring healthy nodes while other holders are
running.

#### 3. Mark expired

Transition the node to `EXPIRED` with a single conditional update, so it can't race with heartbeats or with
other holders (`:liveHolders` is the checking holder's view, excluding the owner):

```sql
UPDATE ephemeral_node n
   SET n.status = 'EXPIRED', n.expired_at = :now, n.expired_by = :self
 WHERE n.ephemeral_node_id = :id
   AND n.status = 'ACTIVE'
   AND n.heartbeat_version = :observedVersion
   AND (SELECT COUNT(*) FROM ephemeral_node_mark m
         WHERE m.marked_node_id = n.ephemeral_node_id
           AND m.observed_version = :observedVersion
           AND m.marker_entity_id IN (:liveHolders)) >= :quorum;
```

- Exactly one holder gets `1 row affected`. That holder runs the **expiry hooks in the same transaction**, so
  expiry logic (e.g. setting the owner entity's `status`) commits atomically with the transition and runs
  exactly once.
- Everyone else gets `0 rows` (or a Galera certification conflict, see below) and moves on.
- Once `EXPIRED`, the owner's heartbeat no longer matches (`status = 'ACTIVE'`), so a late heartbeat can't
  revive the node.

Hooks must be short. Long-running work should be queued from the hook, not executed inside the transaction.

#### 4. Delete

Delete `EXPIRED` nodes whose `expired_at` is older than `tombstoneGrace`, together with all references:

```sql
DELETE FROM ephemeral_node_mark WHERE marked_node_id = :id;
-- application references registered for this node, if any
DELETE FROM ephemeral_node WHERE ephemeral_node_id = :id AND status = 'EXPIRED';
```

Deletion is idempotent, so any holder may run it. It is batched to keep transactions small. The tombstone
period lets owners tell "I was expired" from "my node never existed", and gives operators time to inspect
recent expirations.

Marks whose `observed_version` no longer matches their node are stale. They are ignored by Check and are
garbage-collected in the same step.

## Anomaly reporting

The notes list three anomalies. Each is reported through a callback and logged; none is silently corrected.

| Anomaly | `Anomaly.Type` | Detected by | Likely cause |
|---------|----------------|-------------|--------------|
| A timestamp is in the future relative to the reference time by more than ±30 s | `FUTURE_TIMESTAMP` | Any holder reading `last_heartbeat_at` or `marked_at` | Clock skew on the owner or marker |
| A mark doesn't match the reference time signal for delete/expire | `MARK_TIME_MISMATCH` | Check step | Marker clock skew or a buggy/stalled marker |
| "Someone marked me expired, but I'm OK" | `MARKED_WHILE_HEALTHY` | Owner: marks exist at its node's current version while it heartbeats fine | A slow or faulty marker |
| ... and the node was actually expired | `EXPIRED_WHILE_HEALTHY` | Owner: heartbeat updates 0 rows before its local loss deadline | False expiry: monotonic clock drift, a holder bug, or someone else deleting rows |

Each anomaly is reported once per node, anomaly type and suspect entity, not on every tick.

## Expiry hooks

When one or more ephemeral nodes expire, Ephemra can run application logic. The typical case is an entity
status change, such as marking an entity `OFFLINE` when its last node expires. Hooks:

- run in the transaction that performs the `ACTIVE → EXPIRED` transition, on the holder that won it;
- receive the transaction's `SqlConnection` and the expired node with its owner entity;
- may read and write application tables in the same database, asynchronously, through that connection;
- return a future and must never block (see [Callbacks](#callbacks)).

```java
CompletableFuture<Void> onExpired(SqlConnection tx, ExpiredNode node);
```

Because the transition and the hook commit together, a hook never runs for a node that didn't expire, and
never runs twice. If the hook's future fails, the whole transaction rolls back: the node stays `ACTIVE` and
the next tick tries again.

## Single server vs Galera

The protocol is the same on both. What differs is how the database behaves underneath.

### Single MySQL server

- One clock and one serialization point. The conditional update is trivially race-free.
- The server is a single point of failure. While it is down, no heartbeats succeed and nothing expires.
  Owners still apply their local loss deadline.

### Galera cluster

- **Write anywhere, certify at commit.** Concurrent conflicting writes from different Galera nodes, such as
  two holders expiring the same node, are resolved at certification: one commits and the others fail with a
  deadlock error (`ER_LOCK_DEADLOCK`, 1213). Ephemra treats that as "someone else won"; the next tick
  re-reads and sees 0 matching rows.
- **Stale reads.** Galera applies replicated write-sets asynchronously, so a read on one node can briefly miss
  a heartbeat committed on another. The version-guarded update keeps this safe: the expire either sees the new
  version and matches 0 rows, or conflicts with the heartbeat write-set and is aborted. To reduce false marks,
  Check reads should use `wsrep_sync_wait` (causal reads).
- **Primary component.** Galera nodes outside the primary component reject queries. Holders connected to them
  stop marking and owners stop heartbeating. The majority side expires those owners' nodes after `N`; the
  owners have already given them up through their local loss deadline.
- **No cluster-wide row locks.** `SELECT … FOR UPDATE` locks only on the local node. Correctness therefore
  relies on conditional updates and certification, never on pessimistic locks.
- **Clocks per node.** `NOW()` is evaluated on whichever Galera node runs the statement. Ephemra doesn't use
  database time for liveness decisions; timestamps are for diagnostics and anomaly checks only.
- **Small transactions.** Galera handles large write-sets poorly, so Delete runs in batches.

The protocol's quorum and Galera's quorum are separate. Galera's quorum decides which database nodes accept
writes; Ephemra's quorum decides which holders must agree before a node expires.

## Implementation on Flower

Each holder runs as Flows on a Flower engine supplied by the application. Vert.x is used only inside
`MySqlEphemraStore`, for the reactive MySQL client, at the same version as `ViUnMySql` in
[flower-org/ViUn](https://github.com/flower-org/ViUn):

```groovy
api project(':flower')
api 'io.vertx:vertx-mysql-client:4.5.10'
api 'io.vertx:vertx-sql-client:4.5.10'
api 'io.vertx:vertx-core:4.5.10'
```

### Flows

**`ExpirySweepFlow`**, one per holder, is the expiry sweep: the holder tick, repeated every `T`; see its
diagram in
[flows/ExpirySweepFlow.md](flows/ExpirySweepFlow.md).

- `REGISTER` starts a child `HeartbeatFlow` for a new holder node (`@FlowFactory`) and waits until it's
  inserted.
- `WAIT` is `FlowEventBus.next(T)` on the Flow's `@EventBus`, with two futures registered: the end of the
  holder node's `HeartbeatFlow`, and the close signal. So the sweep pauses for `T` between ticks, but wakes
  immediately when the holder node is lost (stop voting, clear the stall map, `REGISTER` again) or on close.
- `READ`'s Transit Function runs Mark and Check on the stall map. `EXPIRE` loops over the candidates, one
  conditional `UPDATE` per iteration, and stops early if the holder node is lost meanwhile.

**`HeartbeatFlow`**, one per own node including the holder node, is the owner side; see its diagram in
[flows/HeartbeatFlow.md](flows/HeartbeatFlow.md).

- `HEARTBEAT` sends the heartbeat and waits with `next(time to deadline)` for it or the close signal. If the
  deadline passes first, the node is given up while the query is still in flight, so a hung connection can't
  delay the owner's decision. Ephemra doesn't rely on query timeouts for this.
- `PAUSE` never sleeps past the deadline, and wakes on close.
- The heartbeat Flow's end is a future: `ExpirySweepFlow` watches it for the holder node, and the session-loss
  listener is called for application nodes.

`Ephemra.registerFlows(engine)` registers both Flows before `engine.initialize()`, which validates them
along with the application's own Flows.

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

- Steps of one Flow run one at a time, so `ExpirySweepFlow`'s stall map needs no locks. The few objects shared
  between a holder's Flows (its own nodes, the close signal, the published status) are thread-safe, because
  Flower may run different Flows on different threads.
- At most one tick per holder and one heartbeat per node is in flight: the next one starts only after the
  previous one ends, so a slow database delays the cycle instead of piling up work.
- A failure in one step is logged or reported and never ends the cycle; the next tick still runs.
- `close()` completes the close signal; every Flow of the holder wakes from its wait and ends.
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

- Expiry hooks run inside the expire transaction and return a future (see [Expiry hooks](#expiry-hooks)).
  With `MySqlEphemraStore` they run on the transaction's Vert.x context. Blocking or long-running work must not
  run inside a hook; start it after the commit or queue it.
- Anomaly and session-loss listeners run on a Flower thread and must not block.

### Code layout

| Package | Contents |
|---------|----------|
| `com.flower.ephemra` | The API: `Ephemra` (facade and builder; `registerFlows` prepares an engine), `EphemraConfig`, `ExpiryHook`, `ExpiredNode`, `Anomaly`, `NodeKind`. |
| `com.flower.ephemra.store` | The storage SPI: `EphemraStore`, and the rows and requests it exchanges (`ActiveNode`, `NodeMark`, `ExpireRequest`). |
| `com.flower.ephemra.mysql` | `MySqlEphemraStore`, the SQL from this doc, `MySqlTables` (configurable, validated table names, and the schema's `CREATE TABLE` statements for them), and `ephemra-schema.sql`. The only package that uses Vert.x. Ephemra doesn't create tables itself. |
| `com.flower.ephemra.flow` | Internals: `ExpirySweepFlow` (the expiry sweep), `HeartbeatFlow` (heartbeats one own node), `Observations` (stall map, Mark/Check logic without I/O), and the state shared by one holder's Flows (`Environment`, `OwnNode`, `HolderStatus`). Some of these are public so that `Ephemra` can run them; they aren't API. |

Dependencies point from `mysql` and `flow` to `store` and the API package; `store` depends only on the API
package. `Ephemra` is the one class that reaches into `flow`.

Tests run each simulated holder on its own Flower engine, backed by a virtual-time `ScheduledExecutorService`
that can be paused to model a crashed or frozen process. This drives several holders through the failure
scenarios deterministically, against an in-memory store. `MySqlEphemraStoreIT` runs the store and the whole
protocol against a real database when `EPHEMRA_MYSQL_HOST` is set; see the README.

## Configuration

`EphemraConfig` fields; the builder starts from these defaults.

| Setting | `EphemraConfig` field | Meaning | Default |
|---------|-----------------------|---------|---------|
| `H` | `heartbeatInterval` | Pause between an owner's heartbeats of a node | 2 s |
| `N` | `expiryThreshold` | Stall time before a holder marks a node, or stops counting a holder as live | 10 s (≥ 3 × `H`) |
| `T` | `tickInterval` | Pause between a holder's Mark/Check/Expire/Delete ticks | 1 s (≤ `H`) |
| | `safetyMargin` | Owner gives up this much earlier than `N` | 2 s |
| | `minQuorum` | Lower bound on `Q` | 1 |
| | `timestampTolerance` | Allowed timestamp disagreement before an anomaly | 30 s |
| | `tombstoneGrace` | How long `EXPIRED` rows are kept before Delete | 60 s |
| | `deleteBatchSize` | Maximum expired nodes deleted per transaction | 100 |

Construction fails unless `safetyMargin < N` and `H < N - safetyMargin`; otherwise owners would give up
their nodes between heartbeats.

Worst-case detection latency is about `N + T` plus the time to collect `Q` marks.

## Failure scenarios

| Scenario | Outcome |
|----------|---------|
| Owner crashes | Version stops changing; after `N`, holders mark it; once `Q` marks match, one holder expires it and runs hooks. |
| Owner pauses (GC, VM freeze) longer than `N` | Node is expired; on resume the owner's heartbeat updates 0 rows and its local deadline has also passed, so it gives up the node and may create a new one. |
| Owner heartbeats while being expired | Either the heartbeat commits first (version changes, expire matches 0 rows) or the expire commits first (heartbeat matches 0 rows). Never both. |
| One holder has a fast clock or a bug | It marks early, but can't reach `Q` alone while other holders are live. Mark/timestamp disagreements are reported. |
| Two holders expire the same node | One commits; the other gets 0 rows or a Galera certification conflict. Hooks run once. |
| Holder restarts | Its in-memory stall measurements reset, which delays expiry and never accelerates it. |
| Galera partition | Minority side can't write; majority side expires minority owners' nodes after `N`. |
| Holder dies | Its holder node stops updating; after `N` other holders stop counting it as live, then mark, expire and delete its holder node. |
| Holder loses its own holder node | It stops marking and expiring, clears its stall map, registers a new holder node, and resumes. |
| Too many holders die at once | Dead holders drop out of each survivor's live set after `N`, so the survivors can still reach quorum, down to `minQuorum`. |

## Open questions

1. **Reference time.** What is the "precise time signal" (сигнал точного времени): NTP-synchronized host
   clocks, the time of one designated database node, or something external? This doc uses it only for
   anomaly checks, not for liveness.
2. **Non-holder owners.** Should entities that own nodes without running a holder (client-only participants)
   be allowed? The protocol works for them, since holders judge their nodes, but they don't vote.
3. **Should timestamp anomalies block expiry** (proposed) or only be reported?
4. **Named nodes.** Locks and leader election need unique names. A tombstone would block re-creating the same
   name until Delete runs. Should names live in a separate unique table, or should Delete for named nodes be
   immediate?
5. **References.** Which application tables reference ephemeral nodes, and should Ephemra delete them through
   registered hooks or through foreign keys?
6. **Anomaly sink.** Log and callback only, or also an `ephemeral_anomaly` table so all holders can see them?
7. **Scale.** Every holder reads all `ACTIVE` nodes every tick (`holders × nodes` row reads per tick). Is that
   acceptable for the expected sizes, or should holders shard the work?
