# Ephemra

ZooKeeper-style ephemeral nodes on MySQL, MariaDB or Percona Server for MySQL. A node lives while it heartbeats. When the
heartbeats stop, a quorum of **voting nodes** deletes it, committing your delete hook's changes with it. Fully non-blocking: each node runs as Flows on a [Flower](https://github.com/flower-org/flower) engine, and uses the
Vert.x reactive MySQL client for the database.

See [docs/design.md](docs/design.md) for the protocol, and [docs/flows](docs/flows) for diagrams of its Flows.

## Database requirements

Use **one standalone server** (MySQL, MariaDB or Percona Server for MySQL) or **one Galera cluster**
(including MariaDB Galera Cluster and Percona XtraDB Cluster).
Route all Ephemra reads and writes to that server or to members of the cluster's primary component.

**Asynchronous replicas are unsupported for Ephemra traffic or failover.** Promoting a replica that
missed an acknowledged delete can bring back the deleted node and undo its cleanup. See
[Single server vs Galera](docs/design.md#single-server-vs-galera) for why Galera can tolerate stale reads.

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
        .setHost("db").setDatabase("app").setUser("ephemra").setPassword(password)
        // TLS, checking the server's certificate and name; see "Security" below
        .setSslMode(SslMode.VERIFY_IDENTITY)
        .setSslOptions(new ClientSSLOptions()
            .setHostnameVerificationAlgorithm("HTTPS")
            .setTrustOptions(new PemTrustOptions().addCertPath("/etc/ssl/certs/db-ca.pem")))
        // On Galera, only with the driver from Poplavok's vertx-sql-client submodule
        .setCachePreparedStatements(true))
    // Required: closes a connection stuck without traffic, so its query fails and its transaction rolls back
    .with(new NetClientOptions().setIdleTimeout(30).setIdleTimeoutUnit(TimeUnit.SECONDS))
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
    .storeDeleteHook((tx, deleted) -> tx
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
  `MySqlEphemraStore.fence(tx, nodeId)`, and uses on the claim, and act on either only once its transaction has
  committed: on Galera, a fence that succeeded can still lose at commit. See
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
- Run the database in strict SQL mode (`STRICT_TRANS_TABLES`, the default on MySQL 8 and MariaDB 10.2.4 and
  later). Ephemra checks ids' and configs' sizes before writing them, so valid input fits its columns, but without
  strict mode a value that doesn't fit is silently cut short instead of rejected.
- Ephemra doesn't create tables. `MySqlTables.DEFAULT.createStatements()` returns the `CREATE TABLE IF NOT
  EXISTS` statements, if you'd rather run them from code than from the SQL file.
- Ephemra stops waiting for a query that takes too long, but the query runs on: it keeps its connection until it
  completes. Inserts and heartbeats share a limit of `maxAbandonedOperations` (default 2) abandoned
  queries per node. Marks and deletes share a separate limit of the same size. A voter can also have one
  abandoned snapshot read. Until it settles, the voter cannot read again or plan new writes. The required connection
  idle timeout ends queries stuck on a dead connection. Also bound the pool's wait queue and set a
  server-side statement timeout. To keep
  heartbeats off connections a slow sweep or hook holds, give them their own pool:
  `new MySqlEphemraStore(heartbeatPool, sweepPool, tables)`. `abandonedHeartbeatOperations()`,
  `abandonedSweepOperations()` and `abandonedLossOperations()` report the counts, for metrics. See
  [Connections and timeouts](docs/design.md#connections-and-timeouts).
- Use the **listener** to start local work in `onEstablished` and wrap it up in `onLost`.
  Use **store hooks** to change persisted data. They run in a transaction on its Vert.x context and must
  write through the `tx` connection they're given:
  - `storeInsertHook`: in the transaction that inserts each new instance, e.g. to set its owner entity `ONLINE`;
  - `storeDeleteHook`: on the voting node that deletes a dead node, in the delete transaction, before the row is
    deleted, e.g. to delete your rows referencing it, or to mark its entity offline. It may be invoked multiple
    times for one node; its changes through `tx` commit atomically with the node's deletion, at most once per node
    instance. Send notifications through a transactional outbox, not from the hook; see
    [Delete hooks](docs/design.md#delete-hooks);
  - `storeLossHook`: on the node that lost an instance, in a transaction of its own; best effort, since the
    database is often unreachable then.

  An insert hook taking longer than `N - safetyMargin`, a delete hook taking longer than `sweepTimeout`, or a loss
  hook taking longer than `wrapUpTimeout`, fails, and its transaction rolls back: the store closes the connection
  underneath the pool, so nothing the hook writes afterwards takes effect, and the pool replaces the connection. A
  failed insert hook fails the attempt, which is retried with a new instance.

  None of the listeners may block. Anomaly listeners run on Flower threads. `EphemeralNodeListener` callbacks
  run one at a time and in order, but on whichever thread gets to them: usually a Flower thread, but also the
  thread that completes a wrap-up, which may be your own `onLost` future's, a loss hook transaction's Vert.x
  event loop, or the JDK's timer for `wrapUpTimeout`.

## Owner entities

**Ephemra doesn't create owner entities, and doesn't serialize membership changes for you.** If you store a
membership status, your hooks must handle a missing owner, and both the insert and delete hooks must write the same
owner row; see below.

`ephemeral_entity` is the base table your entities extend, and has only their id. Your application creates and
retires entities; Ephemra only reads and writes nodes and marks. Your state goes in a table of your own, keyed by
the same id.

Ids match exactly, case and accents included: Ephemra's id columns are `utf8mb4_bin`, whatever your database's
default, and your columns holding its ids need the same. An `ownerEntityId` is 1 to 64 characters and mustn't end
in a space, which `utf8mb4_bin` ignores. See [Identifiers](docs/design.md#identifiers).

```sql
CREATE TABLE worker (
  -- Ephemra's ids match exactly: use their collation (see Identifiers in docs/design.md)
  ephemeral_entity_id VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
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
.storeInsertHook((tx, inserted) -> tx
    .preparedQuery("UPDATE worker SET status = 'ONLINE', membership_version = membership_version + 1 "
        + "WHERE ephemeral_entity_id = ?")
    .execute(Tuple.of(inserted.ownerEntityId()))
    // A retired or unknown worker: fail, so the instance isn't established; the node retries with backoff
    .<Void>compose(rows -> rows.rowCount() == 1
        ? Future.succeededFuture()
        : Future.failedFuture(new IllegalStateException("no worker " + inserted.ownerEntityId())))
    .toCompletionStage().toCompletableFuture())
.storeDeleteHook((tx, deleted) -> tx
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

## Security

Ephemra has no network surface of its own: everything goes through the database, and nodes don't authenticate
each other. Whoever can write a group's node and mark tables can take part in it (EPH-29):

- insert voting rows and marks that make a quorum on a live node, which voters then delete, running its delete
  hook;
- heartbeat fake voting rows, raising the quorum so that no node expires.

So treat write access to these tables as membership of the group:

- **Give Ephemra's connections their own database user, with only what it needs.** Ephemra reads and writes the
  node and mark tables, and nothing else; it never touches the entity table. Your hooks run in Ephemra's
  transactions, as the same user, so add what they touch, and nothing more. A statement that reads a column, e.g.
  in a `WHERE`, needs `SELECT` on it too:

  ```sql
  GRANT SELECT, INSERT, UPDATE, DELETE ON app.ephemeral_node      TO 'ephemra'@'10.0.%';
  GRANT SELECT, INSERT, UPDATE, DELETE ON app.ephemeral_node_mark TO 'ephemra'@'10.0.%';
  -- What the delete hook above needs: DELETE FROM job_claim WHERE node_id = ? reads node_id
  GRANT DELETE, SELECT (node_id) ON app.job_claim TO 'ephemra'@'10.0.%';
  ```

  Create the tables as another user, e.g. at deployment.
- **Groups that don't trust each other need separate schemas and separate users.** Table prefixes
  ([below](#several-groups-in-one-database)) separate groups by name only: a user granted one group's tables by
  pattern, or on the whole schema, can write another's.
- **Use TLS** (`SslMode.VERIFY_IDENTITY`, as in the example above). Without it, anyone on the network path can
  read the group's membership, or change heartbeats and marks in flight. Without your own CA, leave out
  `setTrustOptions`, and the JVM's default trust store is used.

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
tables itself and **deletes all rows from them** before each test, so use a scratch database in strict SQL mode.

```shell
EPHEMRA_MYSQL_HOST=127.0.0.1 EPHEMRA_MYSQL_DATABASE=ephemra_test EPHEMRA_MYSQL_USER=ephemra \
EPHEMRA_MYSQL_PASSWORD=... gradle :Ephemra:test
```

With Vert.x 5.2.5, with the prepared statement cache on and off, all single-server integration tests passed on
Oracle MySQL Community Server 8.4.13 and MariaDB 11.4.5. The full suite, including both Galera race tests, passed on
a two-member Percona XtraDB Cluster 8.4.13. With Vert.x 4.5.38, the single-server tests also passed on Percona Server
for MySQL 8.4.13-13.

If `upsertMarkReportsWhetherItWrote` fails because no `ExecutionException` was thrown, check
`SELECT @@SESSION.sql_mode` on a test connection for `STRICT_TRANS_TABLES` or `STRICT_ALL_TABLES`.
The test deliberately sends a 65-character marker id to a `VARCHAR(64)` column. On MariaDB 11.4.5 with
only `NO_ENGINE_SUBSTITUTION` enabled, the server truncated the id. The shortened id matched no node,
so the store returned `false` for a missing marker and the test never saw the expected length error.

`EPHEMRA_MYSQL_PORT` defaults to 3306. The test user needs all privileges on the scratch database, and the global
`PROCESS` privilege: the single-server race tests read `information_schema.INNODB_TRX` to see which statement a
competing transaction waits at.

The tests run with the prepared statement cache on; `FLOWER_IT_CACHE_STATEMENTS=0` turns it off.

To run the two Galera race tests, point `EPHEMRA_MYSQL_HOST` and `EPHEMRA_GALERA_HOST_2` directly at
different members of the same cluster. Set `EPHEMRA_GALERA_PORT_2` if the second port differs from
`EPHEMRA_MYSQL_PORT`. Both members must serve the same scratch database. Run `gradle :Ephemra:test --rerun`
to force a fresh run. Without the second host, the membership and fenced acquisition races are skipped.
