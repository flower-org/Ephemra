# Ephemra

ZooKeeper-style ephemeral nodes on MySQL, MariaDB or Galera. A node lives while it heartbeats; when the
heartbeats stop, a quorum of **voting nodes** deletes it, running your delete hook once. Fully non-blocking: each node runs as Flows on a [Flower](https://github.com/flower-org/flower) engine, and uses the
Vert.x reactive MySQL client for the database.

See [docs/design.md](docs/design.md) for the protocol, and [docs/flows](docs/flows) for diagrams of its Flows.

## Usage

Create the tables from
[`src/main/resources/com/flower/ephemra/mysql/ephemra-schema.sql`](src/main/resources/com/flower/ephemra/mysql/ephemra-schema.sql),
and register Ephemra's Flows on your Flower engine before initializing it. Every node is then created the same
way, as many times as you need:

```java
Flower flower = new Flower();
Ephemra.registerFlows(flower);
// ... register your own Flows ...
flower.initialize();

Pool pool = MySQLBuilder.pool()
    .connectingTo(new MySQLConnectOptions()
        .setHost("db").setDatabase("app").setUser("app").setPassword(password)
        .setCachePreparedStatements(true)
        // Required: closes a connection stuck without traffic, so its query fails and its transaction rolls back
        .setIdleTimeout(30).setIdleTimeoutUnit(TimeUnit.SECONDS))
    .with(new PoolOptions().setMaxSize(8)
        // Bounds how many queries wait for a connection, and how long
        .setMaxWaitQueueSize(64)
        .setConnectionTimeout(5).setConnectionTimeoutUnit(TimeUnit.SECONDS))
    .using(vertx)
    .build();

Ephemra.NodeBuilder<SqlConnection> nodes = Ephemra.node(flower, new MySqlEphemraStore(pool), "worker-1")
    .voting(true)
    // In the transaction that deletes a dead node, before the node's row is deleted:
    // your rows referencing the node, deleted together with it
    .deleteHook((tx, deleted) -> tx
        .preparedQuery("DELETE FROM job_claim WHERE node_id = ?")
        .execute(Tuple.of(deleted.nodeId()))
        .<Void>mapEmpty()
        .toCompletionStage().toCompletableFuture())
    // Optional: keep a status of the owner entity with insert and delete hooks; see "Owner entities" below
    .onAnomaly(anomaly -> alert(anomaly));

EphemeralNode leadership = nodes.listener(new EphemeralNodeListener() {
  @Override public void onEstablished(String nodeId) { campaign(nodeId); }
  @Override public CompletableFuture<Void> onLost(String nodeId, LossReason reason) { return stepDown(); }
  @Override public void onAttemptFailed(Throwable error) { log.warn("not established yet", error); }
  @Override public void onFailed(Throwable error) { log.error("node stopped", error); restartLater(); }
}).start();                       // returns right away; leadership.established() completes once it is
// ...
leadership.close();
```

- A node is **voting** or not. A voting node also runs an expiry sweep: it marks nodes that stopped
  heartbeating, and deletes them once a majority of the voting nodes *it* sees as live agrees. Each voting node
  has one vote, and an entity can run any number of them. Without any voting node, nothing gets deleted.
- **In production, set `minQuorum(2)` or more**, with voting nodes in independent processes. The default of 1
  lets a lone surviving voter clean up, but also lets a single erroneous voter delete nodes alone; see
  [the quorum](docs/design.md#2-check).
- A voting node votes only while its expiry sweep works, but counts in the others' quorum as long as it
  heartbeats. Watch `sweepHealth()` on voting nodes (time since the last completed tick, consecutive failed ticks,
  read, mark and delete outcomes), and alert when voters stop completing ticks for a sustained period; see
  [Monitoring voting capacity](docs/design.md#monitoring-voting-capacity).
- `start()` can be called again on the same builder; each call starts a new, independent node.
- The owner entity id names who owns the node, e.g. the process; it can stay the same across restarts. It's an
  opaque id of your application's: Ephemra stores it on the node, and never creates, checks or writes an
  `ephemeral_entity` row for it. See [Owner entities](#owner-entities).
- A node lives until it's closed. Whenever its current instance is lost (it couldn't heartbeat in time, or
  it was deleted), the listener's `onLost` runs, Ephemra waits for its wrap-up, and then establishes a new
  instance with a new id. A lost instance is never revived. `onEstablished` and `onLost` alternate, one pair per
  instance. By default Ephemra keeps waiting for a wrap-up, however long it takes, so instances' logic never
  overlaps; `wrapUpTimeoutPolicy(CONTINUE)` establishes the new instance after `wrapUpTimeout` anyway, and then
  the two may overlap. Either way, scope wrap-up work to the lost instance's id.
- A paused process (a long GC pause, a frozen VM) may act on an instance it has already lost before its
  listener is told. `isCurrent(nodeId)` and `remainingValidity()` check the local deadline right before acting,
  but for locks and leadership, fence the resource itself: fence acquisitions on the instance with
  `MySqlEphemraStore.fence(tx, nodeId)`, and uses on the claim; see
  [Guarantees and fencing](docs/design.md#guarantees-and-fencing).
- `close()` tells the listener the node is lost (`CLOSED`) and stops it; voting nodes then delete its row. After
  `close()`, no new instance is established, not even one whose insert has just succeeded. It
  doesn't shut down the engine or close the pool.
- On Galera, leave `wsrep_sync_wait = 0` (the default) for Ephemra's connections. Causal reads (`1`) make reads and
  transaction starts wait for the member to catch up, exactly when replication lags: the sweep's reads, and the
  insert and delete transactions. Heartbeats, standalone `UPDATE`s, don't wait themselves, but can wait for
  connections those hold in a shared pool. Ephemra doesn't need causal reads: what it reads may be stale, but its
  deletes are version-guarded and certified. Ephemra doesn't set session variables; consistency settings are
  yours. Rarely, a heartbeat reaching a member that hasn't applied its instance's insert yet makes the node give
  that instance up and start a new one (`EXPIRED_WHILE_HEALTHY`). See
  [Stale observations](docs/design.md#stale-observations).
- Ephemra doesn't create tables. `MySqlTables.DEFAULT.createStatements()` returns the `CREATE TABLE IF NOT
  EXISTS` statements, if you'd rather run them from code than from the SQL file.
- Ephemra stops waiting for a query that takes too long, but the query runs on: it keeps its connection until it
  completes. Each of a node's Flows lets at most `maxAbandonedOperations` (default 2) such queries run, then
  holds back new ones until they complete. So the connection idle timeout above is required: it ends queries stuck
  on a dead connection. Also bound the pool's wait queue, and set a server-side statement timeout. To keep
  heartbeats off connections a slow sweep or hook holds, give them their own pool:
  `new MySqlEphemraStore(heartbeatPool, sweepPool, tables)`. `abandonedHeartbeatOperations()` and
  `abandonedSweepOperations()` report the counts, for metrics. See
  [Connections and timeouts](docs/design.md#connections-and-timeouts).
- Hooks run in a transaction, on its Vert.x context, and must write through the `tx` connection they're given:
  - `insertHook`: in the transaction that inserts each new instance, e.g. to set its owner entity `ONLINE`;
  - `deleteHook`: on the voting node that deletes a dead node, in the delete transaction, before the row is
    deleted, e.g. to delete your rows referencing it, or to mark its entity offline;
  - `lossHook`: on the node that lost an instance, in a transaction of its own; best effort, since the
    database is often unreachable then.

  An insert hook taking longer than `N - safetyMargin`, a delete hook taking longer than `sweepTimeout`, or a loss
  hook taking longer than `wrapUpTimeout`, fails, and its transaction rolls back. A failed insert hook fails the
  attempt, which is retried with a new instance.

  Listeners run on Flower threads. None of them may block.

## Owner entities

`ephemeral_entity` is the base table your entities extend, and has only their id. Your application creates and
retires entities; Ephemra only reads and writes nodes and marks. Your state goes in a table of your own, keyed by
the same id:

```sql
CREATE TABLE worker (
  ephemeral_entity_id VARCHAR(64) NOT NULL PRIMARY KEY,
  status              VARCHAR(32) NULL,
  -- Written by every insert and delete of the worker's nodes, so that concurrent ones conflict
  membership_version  BIGINT      NOT NULL DEFAULT 0,
  FOREIGN KEY (ephemeral_entity_id) REFERENCES ephemeral_entity (ephemeral_entity_id)
) ENGINE = InnoDB;
```

When you can, derive whether a worker is online from its nodes, e.g. `EXISTS (SELECT 1 FROM ephemeral_node WHERE
owner_entity_id = ?)`: that can't go stale. To store a status instead, change it only in the insert and delete
hooks, which run in the transactions that change the worker's nodes, and have both write the same `worker` row:

```java
.insertHook((tx, inserted) -> tx
    .preparedQuery("UPDATE worker SET status = 'ONLINE', membership_version = membership_version + 1 "
        + "WHERE ephemeral_entity_id = ?")
    .execute(Tuple.of(inserted.ownerEntityId()))
    // A retired or unknown worker: fail, so the instance isn't established; the node retries with backoff
    .<Void>compose(rows -> rows.rowCount() == 1
        ? Future.succeededFuture()
        : Future.failedFuture(new IllegalStateException("no worker " + inserted.ownerEntityId())))
    .toCompletionStage().toCompletableFuture())
.deleteHook((tx, deleted) -> tx
    // First, the worker's row: serializes with the worker's other inserts and deletes
    .preparedQuery("UPDATE worker SET membership_version = membership_version + 1 WHERE ephemeral_entity_id = ?")
    .execute(Tuple.of(deleted.ownerEntityId()))
    // Then offline, unless the worker has another node, e.g. a new instance of the deleted one
    .compose(v -> tx
        .preparedQuery("UPDATE worker SET status = 'OFFLINE' WHERE ephemeral_entity_id = ? "
            + "AND NOT EXISTS (SELECT 1 FROM ephemeral_node "
            + "WHERE owner_entity_id = ? AND ephemeral_node_id <> ?)")
        .execute(Tuple.of(deleted.ownerEntityId(), deleted.ownerEntityId(), deleted.nodeId())))
    .<Void>mapEmpty()
    .toCompletionStage().toCompletableFuture())
```

- **Why the shared row**: checking for another node isn't enough on Galera. When A and B are a worker's last two
  nodes, deleted on different members, each delete hook can see the other's row and leave the status alone; the
  two transactions write disjoint rows, so certification commits both, and the worker stays `ONLINE` with no node:
  write skew. A replacement's insert racing the last delete is the same. With both hooks writing the worker's row,
  certification commits one and aborts the other (`ER_LOCK_DEADLOCK`): a delete is retried on a later tick, an
  insert as the node's next attempt. On a single server, the second waits for the first's row lock.
- **Write first, then check, in the `UPDATE`**: the delete transaction's snapshot is taken before its hook, when
  the node is locked. The check inside the `UPDATE` is a locking read, which sees changes committed since; a plain
  `SELECT` would not. On MariaDB with `innodb_snapshot_isolation`, the first write fails with `ER_CHECKREAD`
  instead if a concurrent change committed meanwhile, and the delete is retried the same way.
- **A missing owner is yours to handle**: above, the insert hook fails, so a retired worker's node is never
  established, and its delete hook updates nothing, so a dead node is still deleted. You could instead allow the
  node, or create the worker. Ephemra never recreates it.
- Don't change the status anywhere else, e.g. in `onEstablished`, which isn't in the insert's transaction. The
  insert hook runs when the row is inserted, not when the instance is established. Nodes of one store should use
  matching hooks. See [Entity membership](docs/design.md#entity-membership).

### Upgrading from an earlier schema

Earlier versions upserted an `ephemeral_entity` row on every insert, and kept `status` and `membership_version` on
it. This version doesn't write the table, and works with either schema, but earlier versions don't work with the
new one. So upgrade every node first, then move the columns to your table, keeping their data:

```sql
CREATE TABLE worker (...);  -- as above
INSERT INTO worker (ephemeral_entity_id, status, membership_version)
  SELECT ephemeral_entity_id, status, membership_version FROM ephemeral_entity;
ALTER TABLE ephemeral_entity DROP COLUMN status, DROP COLUMN membership_version;
```

- Switch your hooks to `worker` in the same release as the upgrade: this version no longer writes
  `membership_version` for them. Until every node runs it, hooks of old and new nodes write different tables and
  don't serialize with each other; stop the nodes for the switch if that matters, or afterwards recompute the
  status from the node rows, e.g. `UPDATE worker w SET status = IF(EXISTS (SELECT 1 FROM ephemeral_node n WHERE
  n.owner_entity_id = w.ephemeral_entity_id), 'ONLINE', 'OFFLINE')`.
- Without a status, just drop the two columns.
- Rows that earlier versions created, e.g. for owners you had retired, remain; delete them if you don't want them.

## Several groups in one database

Voting nodes only see, vote on and delete nodes in their own tables. To run independent groups of ephemeral
nodes in one database, give each group its own tables:

```java
MySqlTables workers = MySqlTables.withPrefix("workers_");   // workers_ephemeral_entity, ...
// or MySqlTables.of("worker_entity", "worker_node", "worker_node_mark"), optionally as db.table
for (String statement : workers.createStatements()) {
  pool.query(statement).execute().toCompletionStage().toCompletableFuture().join();
}
EphemeralNode node = Ephemra.node(flower, new MySqlEphemraStore(pool, workers), "worker-1").voting(true).start();
```

Table names are validated before they're put into SQL. Hooks must use the group's names, e.g. `workers.node()` in
the delete hook's check, and your entity table should extend `workers.entity()`.

## Tests

```shell
gradle :Ephemra:test
```

`MySqlEphemraStoreIT` runs against a real database only when `EPHEMRA_MYSQL_HOST` is set. It creates the
tables itself and **deletes all rows from them** before each test, so use a scratch database:

```shell
EPHEMRA_MYSQL_HOST=127.0.0.1 EPHEMRA_MYSQL_DATABASE=ephemra_test EPHEMRA_MYSQL_USER=ephemra \
EPHEMRA_MYSQL_PASSWORD=... gradle :Ephemra:test
```

`EPHEMRA_MYSQL_PORT` defaults to 3306.
