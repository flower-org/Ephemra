# Ephemra

ZooKeeper-style ephemeral nodes on MySQL, MariaDB or Galera. A node lives while it heartbeats; when the
heartbeats stop, a quorum of **voting nodes** expires it and later deletes it, running your expiry and delete
hooks once each. Fully non-blocking: each node runs as Flows on a [Flower](https://github.com/flower-org/flower) engine, and uses the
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
        .setCachePreparedStatements(true))
    // Galera only: causal reads, so ticks see heartbeats committed on other nodes
    // .withConnectHandler(MySqlEphemraStore::enableCausalReads)
    .using(vertx)
    .build();

Ephemra.NodeBuilder<SqlConnection> nodes = Ephemra.node(flower, new MySqlEphemraStore(pool), "worker-1")
    .voting(true)
    // The entity may already have another ACTIVE node, e.g. a new instance of the expired one
    .expiryHook((tx, expired) -> tx
        .preparedQuery("UPDATE ephemeral_entity SET status = 'OFFLINE' WHERE ephemeral_entity_id = ? "
            + "AND NOT EXISTS (SELECT 1 FROM ephemeral_node WHERE owner_entity_id = ? AND status = 'ACTIVE')")
        .execute(Tuple.of(expired.ownerEntityId(), expired.ownerEntityId()))
        .<Void>mapEmpty()
        .toCompletionStage().toCompletableFuture())
    // Your rows referencing the node, deleted together with it
    .deleteHook((tx, deleted) -> tx
        .preparedQuery("DELETE FROM job_claim WHERE node_id = ?")
        .execute(Tuple.of(deleted.nodeId()))
        .<Void>mapEmpty()
        .toCompletionStage().toCompletableFuture())
    .onAnomaly(anomaly -> alert(anomaly));

EphemeralNode leadership = nodes.listener(new EphemeralNodeListener() {
  @Override public void onEstablished(String nodeId) { campaign(nodeId); }
  @Override public CompletableFuture<Void> onLost(String nodeId, LossReason reason) { return stepDown(); }
  @Override public void onAttemptFailed(Throwable error) { log.warn("not established yet", error); }
}).start();                       // returns right away; leadership.established() completes once it is
// ...
leadership.close();
```

- A node is **voting** or not. A voting node also runs an expiry sweep: it marks nodes that stopped
  heartbeating, and expires them once a majority of the live voting nodes agrees. Each voting node has one
  vote, and an entity can run any number of them. Without any voting node, nothing gets expired.
- `start()` can be called again on the same builder; each call starts a new, independent node.
- The owner entity id names who owns the node, e.g. the process; it can stay the same across restarts.
- A node lives until it's closed. Whenever its current instance is lost (it couldn't heartbeat in time, or
  it was expired), the listener's `onLost` runs, Ephemra waits for its wrap-up (at most `wrapUpTimeout`), and
  then establishes a new instance with a new id. A lost instance is never revived. `onEstablished` and
  `onLost` alternate, one pair per instance.
- `close()` tells the listener the node is lost (`CLOSED`) and stops it; voting nodes then expire its row. It
  doesn't shut down the engine or close the pool.
- Ephemra doesn't create tables. `MySqlTables.DEFAULT.createStatements()` returns the `CREATE TABLE IF NOT
  EXISTS` statements, if you'd rather run them from code than from the SQL file.
- Hooks run in a transaction, on its Vert.x context, and must write through the `tx` connection they're given:
  - `expiryHook`: on the voting node that expires a node, in the expire transaction;
  - `deleteHook`: on the voting node that deletes an expired node, in the delete transaction, before the row
    is deleted, e.g. to delete your rows referencing it;
  - `lossHook`: on the node that lost an instance, in a transaction of its own; best effort, since the
    database is often unreachable then.

  Listeners run on Flower threads. None of them may block.

## Several groups in one database

Voting nodes only see, vote on and expire nodes in their own tables. To run independent groups of ephemeral
nodes in one database, give each group its own tables:

```java
MySqlTables workers = MySqlTables.withPrefix("workers_");   // workers_ephemeral_entity, ...
// or MySqlTables.of("worker_entity", "worker_node", "worker_node_mark"), optionally as db.table
for (String statement : workers.createStatements()) {
  pool.query(statement).execute().toCompletionStage().toCompletableFuture().join();
}
EphemeralNode node = Ephemra.node(flower, new MySqlEphemraStore(pool, workers), "worker-1").voting(true).start();
```

Table names are validated before they're put into SQL. Expiry hooks that update the entity table must use the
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
