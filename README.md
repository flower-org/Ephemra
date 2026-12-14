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
    // Galera only: causal reads, so ticks see heartbeats committed on other nodes
    // .withConnectHandler(MySqlEphemraStore::enableCausalReads)
    .using(vertx)
    .build();

Ephemra.NodeBuilder<SqlConnection> nodes = Ephemra.node(flower, new MySqlEphemraStore(pool), "worker-1")
    .voting(true)
    // In the transaction that inserts each new instance, with its entity row
    .insertHook((tx, inserted) -> tx
        .preparedQuery("UPDATE ephemeral_entity SET status = 'ONLINE' WHERE ephemeral_entity_id = ?")
        .execute(Tuple.of(inserted.ownerEntityId()))
        .<Void>mapEmpty()
        .toCompletionStage().toCompletableFuture())
    // In the transaction that deletes a dead node, with its entity row, before the node's row is deleted
    .deleteHook((tx, deleted) -> tx
        // Your rows referencing the node, deleted together with it
        .preparedQuery("DELETE FROM job_claim WHERE node_id = ?")
        .execute(Tuple.of(deleted.nodeId()))
        // The entity may still have another node, e.g. a new instance of the deleted one
        .compose(v -> tx
            .preparedQuery("UPDATE ephemeral_entity SET status = 'OFFLINE' WHERE ephemeral_entity_id = ? "
                + "AND NOT EXISTS (SELECT 1 FROM ephemeral_node "
                + "WHERE owner_entity_id = ? AND ephemeral_node_id <> ?)")
            .execute(Tuple.of(deleted.ownerEntityId(), deleted.ownerEntityId(), deleted.nodeId())))
        .<Void>mapEmpty()
        .toCompletionStage().toCompletableFuture())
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
- The owner entity id names who owns the node, e.g. the process; it can stay the same across restarts.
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
- Keep an entity's status in step with its nodes only from the insert and delete hooks: every insert and delete
  of an entity's nodes also writes its `ephemeral_entity` row, so concurrent ones are serialized, also across
  Galera members, and the loser is retried. Setting the status elsewhere, e.g. in `onEstablished`, can race with
  them. Better still, derive it from the node rows. See [Entity membership](docs/design.md#entity-membership).
- Upgrading from a schema without `ephemeral_entity.membership_version`: `ALTER TABLE ephemeral_entity ADD COLUMN
  membership_version BIGINT NOT NULL DEFAULT 0`.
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
  - `insertHook`: in the transaction that inserts each new instance, e.g. to set its entity `ONLINE`;
  - `deleteHook`: on the voting node that deletes a dead node, in the delete transaction, before the row is
    deleted, e.g. to delete your rows referencing it, or to mark its entity offline;
  - `lossHook`: on the node that lost an instance, in a transaction of its own; best effort, since the
    database is often unreachable then.

  An insert hook taking longer than `N - safetyMargin`, a delete hook taking longer than `sweepTimeout`, or a loss
  hook taking longer than `wrapUpTimeout`, fails, and its transaction rolls back. A failed insert hook fails the
  attempt, which is retried with a new instance.

  Listeners run on Flower threads. None of them may block.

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

Table names are validated before they're put into SQL. Delete hooks that update the entity table must use the
group's name, e.g. `workers.entity()`.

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
