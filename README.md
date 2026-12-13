# Ephemra

ZooKeeper-style ephemeral nodes on MySQL, MariaDB or Galera. A node lives while its owner heartbeats it; when
the heartbeats stop, a quorum of the other holders expires it, runs your expiry hook once, and deletes it.
Fully non-blocking: each holder runs as Flows on a [Flower](https://github.com/flower-org/flower) engine,
and uses the Vert.x reactive MySQL client for the database.

See [docs/design.md](docs/design.md) for the protocol, and [docs/flows](docs/flows) for diagrams of its Flows.

## Usage

Create the tables from
[`src/main/resources/com/flower/ephemra/mysql/ephemra-schema.sql`](src/main/resources/com/flower/ephemra/mysql/ephemra-schema.sql).
Register Ephemra's Flows on your Flower engine before initializing it, then start one `Ephemra` per process:

```java
Flower flower = new Flower(2);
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

Ephemra ephemra = Ephemra.withStore(flower, new MySqlEphemraStore(pool), "worker-1")
    .expiryHook((tx, node) -> tx
        .preparedQuery("UPDATE ephemeral_entity SET status = 'OFFLINE' WHERE ephemeral_entity_id = ?")
        .execute(Tuple.of(node.ownerEntityId()))
        .<Void>mapEmpty()
        .toCompletionStage().toCompletableFuture())
    .onSessionLoss(nodeId -> stopActingOn(nodeId))
    .onAnomaly(anomaly -> alert(anomaly))
    .start()
    .join();

String nodeId = ephemra.createNode().join();
```

- The entity id identifies the process and can stay the same across restarts.
- Ephemra doesn't create tables. `MySqlTables.DEFAULT.createStatements()` returns the `CREATE TABLE IF NOT
  EXISTS` statements, if you'd rather run them from code than from the SQL file.
- Expiry hooks run inside the expire transaction, on its Vert.x context, and must write through the `tx`
  connection they're given. Listeners run on Flower threads. None of them may block.
- `close()` stops this holder's Flows; the other holders then expire its nodes. It doesn't shut down the
  engine or close the pool.

## Several groups in one database

Holders only see, vote on and expire nodes in their own tables. To run independent groups of ephemeral nodes
in one database, give each group its own tables:

```java
MySqlTables workers = MySqlTables.withPrefix("workers_");   // workers_ephemeral_entity, ...
// or MySqlTables.of("worker_entity", "worker_node", "worker_node_mark"), optionally as db.table
for (String statement : workers.createStatements()) {
  pool.query(statement).execute().toCompletionStage().toCompletableFuture().join();
}
Ephemra ephemra = Ephemra.withStore(flower, new MySqlEphemraStore(pool, workers), "worker-1")
    .start()
    .join();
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
