package com.flower.ephemra.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flower.engine.Flower;
import com.flower.ephemra.Anomaly;
import com.flower.ephemra.DeletedNode;
import com.flower.ephemra.EphemeralNode;
import com.flower.ephemra.Ephemra;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.EphemraFlowerTest;
import com.flower.ephemra.InsertedNode;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.StoreDeleteHook;
import com.flower.ephemra.StoreInsertHook;
import com.flower.ephemra.StoreLossHook;
import com.flower.ephemra.WrapUpTimeoutPolicy;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.NodeMark;
import com.flower.ephemra.store.StoredPolicy;
import com.flower.mysql.transactions.FaultProxy;
import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.mysql.transactions.PhysicalConnections;
import com.flower.mysql.transactions.RecordingObserver;
import com.flower.mysql.transactions.TestDatabases;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.mysql.transactions.TransactionObserver;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Integration test against a real MySQL, MariaDB or Galera database. Applies
 * {@code ephemra-schema.sql} itself, adds application tables (one referencing ephemeral nodes, one extending
 * {@code ephemeral_entity}), and wipes the tables before each test, so point it at a scratch database.
 *
 * <p>Configure with env vars EPHEMRA_MYSQL_HOST (required, else the test is skipped), EPHEMRA_MYSQL_PORT,
 * EPHEMRA_MYSQL_DATABASE, EPHEMRA_MYSQL_USER, EPHEMRA_MYSQL_PASSWORD.
 */
public class MySqlEphemraStoreIT {
  /** The column type of Ephemra's ids, which application tables holding them must share; see Identifiers. */
  private static final String ID = "VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin";

  private static final Instant T0 = Instant.parse("2026-01-01T00:00:00.123456Z");
  /** Fast, but loose enough that a cold JVM and a real database don't miss loss deadlines. */
  private static final EphemraConfig END_TO_END =
      EphemraConfig.builder()
          .heartbeatInterval(Duration.ofMillis(100))
          .expiryThreshold(Duration.ofSeconds(2))
          .tickInterval(Duration.ofMillis(100))
          .safetyMargin(Duration.ofMillis(500))
          .build();

  private static Vertx vertx;
  @Nullable private static MySQLConnectOptions connectOptions;
  private static Pool pool;
  private static MySqlEphemraStore store;
  /** A second, independent group of ephemeral nodes in the same database. */
  private static final MySqlTables GROUP2 = MySqlTables.withPrefix("ephemra_it_g2_");
  /** A group whose entity table is dropped: see {@link #theStoreNeverUsesTheEntityTable}. */
  private static final MySqlTables NO_ENTITY = MySqlTables.withPrefix("ephemra_it_noentity_");
  private static MySqlEphemraStore store2;
  /** An application table referencing ephemeral nodes, with a foreign key that blocks deleting them. */
  private static final String REFERENCES = "ephemra_it_node_ref";
  /** An application table of claims on resources, fenced as docs/design.md#guarantees-and-fencing describes. */
  private static final String CLAIMS = "ephemra_it_claim";
  /**
   * The application's entities, extending {@code ephemeral_entity} with their state, as the README's
   * {@code worker} table: Ephemra never writes either.
   */
  private static final String WORKERS = "ephemra_it_worker";
  /** A transactional outbox, as the delete hook's documentation recommends; see the EPH-22 tests. */
  private static final String OUTBOX = "ephemra_it_outbox";
  /**
   * Whether the database's transactions take gap locks: under {@code REPEATABLE READ} and {@code SERIALIZABLE}, not
   * under {@code READ COMMITTED}. A delete hook's locking check then also locks the gaps between the entity's nodes.
   */
  private static boolean gapLocks;

  @BeforeAll
  static void setUp() throws Exception {
    String host = System.getenv("EPHEMRA_MYSQL_HOST");
    assumeTrue(host != null, "EPHEMRA_MYSQL_HOST not set");
    vertx = Vertx.vertx();
    MySQLConnectOptions options =
        new MySQLConnectOptions()
            .setHost(host)
            .setPort(Integer.parseInt(env("EPHEMRA_MYSQL_PORT", "3306")))
            .setDatabase(env("EPHEMRA_MYSQL_DATABASE", "ephemra"))
            .setUser(env("EPHEMRA_MYSQL_USER", "ephemra"))
            .setPassword(env("EPHEMRA_MYSQL_PASSWORD", "ephemra"))
            .setCachePreparedStatements(true);
    connectOptions = options;
    pool =
        MySQLBuilder.pool()
            .with(new PoolOptions().setMaxSize(8))
            .connectingTo(options)
            .using(vertx)
            .build();
    store = new MySqlEphemraStore(pool);
    store2 = new MySqlEphemraStore(pool, GROUP2);
    // From scratch, so a schema change takes effect; then twice: the schema must be re-runnable
    for (MySqlTables tables : List.of(MySqlTables.DEFAULT, GROUP2)) {
      sql("DROP TABLE IF EXISTS " + REFERENCES);
      sql("DROP TABLE IF EXISTS " + CLAIMS);
      sql("DROP TABLE IF EXISTS " + WORKERS);
      sql("DROP TABLE IF EXISTS " + OUTBOX);
      for (String table : List.of(tables.mark(), tables.node(), tables.entity())) {
        sql("DROP TABLE IF EXISTS " + table);
      }
    }
    applySchema(MySqlTables.DEFAULT);
    applySchema(MySqlTables.DEFAULT);
    applySchema(GROUP2);
    sql(
        "CREATE TABLE IF NOT EXISTS "
            + REFERENCES
            + " (ref_id VARCHAR(64) NOT NULL PRIMARY KEY, node_id " + ID + " NOT NULL, "
            + "FOREIGN KEY (node_id) REFERENCES ephemeral_node (ephemeral_node_id)) ENGINE = InnoDB");
    sql(
        "CREATE TABLE "
            + CLAIMS
            + " (resource_id VARCHAR(64) NOT NULL PRIMARY KEY, owner_node_id " + ID + " NULL, "
            + "generation BIGINT NOT NULL) ENGINE = InnoDB");
    sql(
        "CREATE TABLE "
            + WORKERS
            + " (ephemeral_entity_id " + ID + " NOT NULL PRIMARY KEY, status VARCHAR(32) NULL, "
            + "membership_version BIGINT NOT NULL DEFAULT 0, "
            + "FOREIGN KEY (ephemeral_entity_id) REFERENCES ephemeral_entity (ephemeral_entity_id)) ENGINE = InnoDB");
    sql("CREATE TABLE " + OUTBOX + " (event_id VARCHAR(64) NOT NULL PRIMARY KEY) ENGINE = InnoDB");
    // transaction_isolation on MySQL 8 and MariaDB 11.1+; tx_isolation on earlier MariaDB
    RowSet<Row> level =
        await(
            pool.query("SHOW VARIABLES WHERE Variable_name IN ('transaction_isolation', 'tx_isolation')").execute());
    String levelName = level.iterator().next().getString(1);
    gapLocks = levelName.equals("REPEATABLE-READ") || levelName.equals("SERIALIZABLE");
  }

  @AfterAll
  static void tearDown() throws Exception {
    if (vertx != null) {
      for (String table :
          List.of(
              REFERENCES,
              CLAIMS,
              WORKERS,
              OUTBOX,
              GROUP2.mark(),
              GROUP2.node(),
              GROUP2.entity(),
              NO_ENTITY.mark(),
              NO_ENTITY.node(),
              NO_ENTITY.entity())) {
        sql("DROP TABLE IF EXISTS " + table);
      }
      await(pool.close());
      await(vertx.close());
    }
  }

  @BeforeEach
  void wipe() throws Exception {
    sql("DELETE FROM " + REFERENCES);
    sql("DELETE FROM " + CLAIMS);
    sql("DELETE FROM " + WORKERS);
    sql("DELETE FROM " + OUTBOX);
    for (MySqlTables tables : List.of(MySqlTables.DEFAULT, GROUP2)) {
      for (String table : List.of(tables.mark(), tables.node(), tables.entity())) {
        sql("DELETE FROM " + table);
      }
    }
  }

  @Test
  void heartbeatsUseTheirOwnPoolWhenGiven() throws Exception {
    Pool heartbeatPool = singleConnectionPool();
    Pool sweepPool = singleConnectionPool();
    try {
      MySqlEphemraStore separate = new MySqlEphemraStore(heartbeatPool, sweepPool, MySqlTables.DEFAULT);
      // A stuck sweep holds the sweep pool's only connection
      SqlConnection stuck = await(sweepPool.getConnection());
      CompletableFuture<EphemeralNodesSnapshot> read;
      try {
        await(separate.insertNode(inserted("n1", "A", true), T0, StoreInsertHook.none()));
        assertTrue(await(separate.heartbeat("n1", T0.plusSeconds(1))), "heartbeats don't wait for the sweep");
        read = separate.readEphemeralNodesSnapshot();
        Thread.sleep(300);
        assertFalse(read.isDone(), "the sweep waits for its own pool");
      } finally {
        await(stuck.close());
      }
      assertEquals(1, await(read).records().size());
    } finally {
      await(heartbeatPool.close());
      await(sweepPool.close());
    }
  }

  /** Each of the store's transactions reported once, committed, with its label. */
  @Test
  void eachTransactionIsReportedToTheObserverWithItsLabel() throws Exception {
    RecordingObserver observer = new RecordingObserver();
    MySqlEphemraStore observed = new MySqlEphemraStore(pool, pool, MySqlTables.DEFAULT, observer);
    await(observed.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    insertVoters("B");
    await(upsertMarks(store, List.of(new NodeMark("n1", "B", 0, 5000, T0))));
    assertTrue(
        await(observed.delete(new DeleteRequest(record("n1"), List.of("B"), 1, "B"), StoreDeleteHook.none())));
    await(
        observed.runLossHook(
            new LostNode("n1", "A", false, LossReason.ABANDON), (tx, lost) -> CompletableFuture.completedFuture(null)));
    assertEquals(
        List.of(MySqlEphemraStore.OP_INSERT_NODE, MySqlEphemraStore.OP_DELETE_NODE, MySqlEphemraStore.OP_LOSS_HOOK),
        observer.operations());
    for (TransactionEvent event : observer.events()) {
      assertEquals(TransactionEvent.Outcome.COMMITTED, event.outcome(), event.toString());
      assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, event.connection(), event.toString());
    }
  }

  /**
   * A heartbeat waiting for its pool's only connection reports that wait as its checkout, apart from its query; the
   * sweep's snapshot read and mark write report their own, on the sweep pool.
   */
  @Test
  void eachStatementsCheckoutIsReportedApartFromItsQuery() throws Exception {
    List<EphemraStoreObserver.StoreStatement> statements = new CopyOnWriteArrayList<>();
    Pool heartbeatPool = singleConnectionPool();
    try {
      MySqlEphemraStore observed =
          new MySqlEphemraStore(
              heartbeatPool,
              pool,
              MySqlTables.DEFAULT,
              TransactionObserver.NONE,
              new EphemraStoreObserver() {
                @Override
                public void onStatement(StoreStatement event) {
                  statements.add(event);
                }
              });
      await(observed.insertNode(inserted("n1", "A", true), T0, StoreInsertHook.none()));
      assertEquals(List.of(), statements, "the insert is a transaction: a TransactionObserver reports it");

      SqlConnection held = await(heartbeatPool.getConnection());
      CompletableFuture<Boolean> beat;
      try {
        beat = observed.heartbeat("n1", T0.plusSeconds(1));
        Thread.sleep(300);
      } finally {
        await(held.close());
      }
      assertTrue(await(beat));
      await(observed.readEphemeralNodesSnapshot());
      insertVoters("B");
      assertTrue(await(observed.upsertMark(new NodeMark("n1", "B", 1, 5000, T0))));

      assertEquals(
          List.of(
              EphemraStoreObserver.StoreStatement.Operation.HEARTBEAT,
              EphemraStoreObserver.StoreStatement.Operation.SNAPSHOT,
              EphemraStoreObserver.StoreStatement.Operation.MARK),
          statements.stream().map(EphemraStoreObserver.StoreStatement::operation).toList());
      EphemraStoreObserver.StoreStatement heartbeat = statements.get(0);
      assertEquals(EphemraStoreObserver.StoreStatement.PoolRole.HEARTBEAT, heartbeat.pool());
      assertTrue(
          heartbeat.checkout().compareTo(Duration.ofMillis(250)) >= 0, "it waited for the connection: " + heartbeat);
      assertTrue(heartbeat.query().compareTo(heartbeat.checkout()) < 0, heartbeat.toString());
      for (EphemraStoreObserver.StoreStatement statement : statements) {
        assertTrue(statement.succeeded(), statement.toString());
        assertTrue(statement.query().compareTo(Duration.ZERO) > 0, statement.toString());
      }
      assertEquals(EphemraStoreObserver.StoreStatement.PoolRole.SWEEP, statements.get(1).pool());
      assertEquals(EphemraStoreObserver.StoreStatement.PoolRole.SWEEP, statements.get(2).pool());
      // The explicit checkout gives every connection back
      await(await(heartbeatPool.getConnection()).close());
    } finally {
      await(heartbeatPool.close());
    }
  }

  private static Pool singleConnectionPool() {
    MySQLConnectOptions options = connectOptions;
    if (options == null) {
      throw new IllegalStateException("not set up");
    }
    return MySQLBuilder.pool()
        .with(new PoolOptions().setMaxSize(1))
        .connectingTo(options)
        .using(vertx)
        .build();
  }

  @Test
  void nodeLifecycleAndHeartbeat() throws Exception {
    await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    await(store.insertNode(inserted("h1", "A", true), T0, StoreInsertHook.none()));
    assertThrows(
        ExecutionException.class,
        () -> await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none())));
    // The owner id is opaque: no entity row is needed, and none is created
    assertEquals(0L, one("SELECT COUNT(*) FROM ephemeral_entity").getLong(0));

    List<EphemeralNodeRecord> nodes = await(store.readEphemeralNodesSnapshot()).records();
    assertEquals(2, nodes.size());
    EphemeralNodeRecord n1 = nodes.stream().filter(n -> n.nodeId().equals("n1")).findFirst().orElseThrow();
    assertEquals(
        new EphemeralNodeRecord(
            "n1", "A", false, 0, Instant.parse("2026-01-01T00:00:00.123Z"), EphemraConfig.DEFAULTS),
        n1);
    assertTrue(nodes.stream().anyMatch(EphemeralNodeRecord::voting));

    assertTrue(await(store.heartbeat("n1", T0.plusSeconds(1))));
    assertTrue(await(store.heartbeat("n1", T0.plusSeconds(2))));
    n1 = record("n1");
    assertEquals(2, n1.heartbeatVersion());
    assertEquals(Instant.parse("2026-01-01T00:00:02.123Z"), n1.lastHeartbeatAt());

    assertFalse(await(store.heartbeat("missing", T0)));
    deleteWithQuorum("n1", 2, "B");
    assertFalse(await(store.heartbeat("n1", T0.plusSeconds(3))), "a deleted node can't be revived");
    assertEquals("DELETED", nodeStatus("n1"));
  }

  @Test
  void marksAreUpsertedPerMarker() throws Exception {
    insertVoters("B", "C");
    await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    await(upsertMarks(store, List.of()));
    await(
        upsertMarks(
            store,
            List.of(
                new NodeMark("n1", "B", 0, 5000, T0.plusSeconds(5)),
                new NodeMark("n1", "C", 0, 6000, T0.plusSeconds(6)))));
    await(upsertMarks(store, List.of(new NodeMark("n1", "B", 3, 7000, T0.plusSeconds(9)))));

    List<NodeMark> marks = await(store.readEphemeralNodesSnapshot()).marks();
    assertEquals(2, marks.size());
    assertTrue(marks.contains(new NodeMark("n1", "B", 3, 7000, Instant.parse("2026-01-01T00:00:09.123Z"))));
    assertTrue(marks.contains(new NodeMark("n1", "C", 0, 6000, Instant.parse("2026-01-01T00:00:06.123Z"))));
  }

  @Test
  void upsertMarkReportsWhetherItWrote() throws Exception {
    insertVoters("B");
    await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));

    assertTrue(await(store.upsertMark(new NodeMark("n1", "B", 0, 5000, T0))));
    // A mark exists only while both its nodes do
    assertFalse(await(store.upsertMark(new NodeMark("gone", "B", 0, 5000, T0))));
    assertFalse(await(store.upsertMark(new NodeMark("n1", "gone", 0, 5000, T0))));
    // Any other failure fails the future
    assertThrows(
        ExecutionException.class, () -> await(store.upsertMark(new NodeMark("n1", "x".repeat(65), 0, 5000, T0))));
    assertEquals(List.of("n1/B"), markIds());
  }

  @Test
  void deleteRequiresVersionAndQuorumAndRunsHookInTransaction() throws Exception {
    createWorker("A");
    insertVoters("B", "C");
    await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    await(upsertMarks(store, List.of(new NodeMark("n1", "B", 0, 5000, T0))));
    EphemeralNodeRecord node = record("n1");
    List<DeletedNode> hooked = new CopyOnWriteArrayList<>();
    StoreDeleteHook<SqlConnection> hook =
        (tx, deleted) -> {
          hooked.add(deleted);
          return setStatus(tx, deleted.ownerEntityId(), "OFFLINE");
        };

    // Quorum 2 of {B, C}, only B marked
    assertFalse(await(store.delete(request(node, List.of("B", "C"), 2), hook)));
    // C's mark is at an older version
    await(upsertMarks(store, List.of(new NodeMark("n1", "C", 7, 5000, T0))));
    assertFalse(await(store.delete(request(node, List.of("B", "C"), 2), hook)));
    // Marks from voters outside the live set don't count
    await(upsertMarks(store, List.of(new NodeMark("n1", "C", 0, 5000, T0))));
    assertFalse(await(store.delete(request(node, List.of("B", "D"), 2), hook)));
    // The node heartbeated since it was read
    await(store.heartbeat("n1", T0));
    assertFalse(await(store.delete(request(node, List.of("B", "C"), 2), hook)));
    assertTrue(hooked.isEmpty());
    assertEquals("ACTIVE", nodeStatus("n1"));
    assertNull(entityStatus("A"));

    node = record("n1");
    await(
        upsertMarks(
            store,
            List.of(new NodeMark("n1", "B", 1, 5000, T0), new NodeMark("n1", "C", 1, 5000, T0))));
    assertTrue(await(store.delete(request(node, List.of("B", "C"), 2), hook)));
    assertFalse(await(store.delete(request(node, List.of("B", "C"), 2), hook)), "only once");

    assertEquals(List.of(new DeletedNode("n1", "A", false, 1, "B")), hooked);
    assertEquals("DELETED", nodeStatus("n1"));
    assertEquals("OFFLINE", entityStatus("A"));
    EphemeralNodesSnapshot snapshot = await(store.readEphemeralNodesSnapshot());
    assertEquals(List.of("B", "C"), snapshot.records().stream().map(EphemeralNodeRecord::nodeId).sorted().toList());
    assertTrue(snapshot.marks().isEmpty(), "the node's marks are deleted with it");
  }

  @Test
  void failedStoreDeleteHookRollsBackTheDelete() throws Exception {
    createWorker("A");
    insertVoters("B");
    await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    await(upsertMarks(store, List.of(new NodeMark("n1", "B", 0, 5000, T0))));
    EphemeralNodeRecord node = record("n1");

    StoreDeleteHook<SqlConnection> failing =
        (tx, deleted) ->
            setStatus(tx, deleted.ownerEntityId(), "OFFLINE")
                .thenCompose(v -> CompletableFuture.failedFuture(new RuntimeException("hook failed")));
    assertThrows(ExecutionException.class, () -> await(store.delete(request(node, List.of("B"), 1), failing)));
    StoreDeleteHook<SqlConnection> throwing =
        (tx, deleted) -> {
          throw new IllegalStateException("hook threw");
        };
    assertThrows(ExecutionException.class, () -> await(store.delete(request(node, List.of("B"), 1), throwing)));

    assertEquals("ACTIVE", nodeStatus("n1"));
    assertNull(entityStatus("A"));
    assertEquals(1, await(store.readEphemeralNodesSnapshot()).marks().size());
    assertTrue(await(store.delete(request(node, List.of("B"), 1), StoreDeleteHook.none())));
  }

  @Test
  void storeDeleteHookRunsBeforeTheNodeIsDeleted() throws Exception {
    insertVoters("B");
    await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    await(upsertMarks(store, List.of(new NodeMark("n1", "B", 0, 5000, T0))));
    sql("INSERT INTO " + REFERENCES + " (ref_id, node_id) VALUES ('r1', 'n1')");
    EphemeralNodeRecord node = record("n1");

    // The foreign key keeps a node that's still referenced
    assertThrows(
        ExecutionException.class,
        () -> await(store.delete(request(node, List.of("B"), 1), StoreDeleteHook.none())));
    assertEquals("ACTIVE", nodeStatus("n1"));

    // The hook deletes the references first, in the same transaction
    assertTrue(await(store.delete(request(node, List.of("B"), 1), (tx, n) -> deleteReferences(tx, n.nodeId()))));
    assertEquals("DELETED", nodeStatus("n1"));
    assertEquals(List.of(), references());
  }

  @Test
  void aDeleteFirstFencesOutALaterAcquisition() throws Exception {
    insertVoters("B");
    await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    sql("INSERT INTO " + CLAIMS + " (resource_id, owner_node_id, generation) VALUES ('r', NULL, 0)");
    await(upsertMarks(store, List.of(new NodeMark("n1", "B", 0, 5000, T0))));
    assertTrue(await(store.delete(request(record("n1"), List.of("B"), 1), IT_RELEASE_CLAIMS)));

    // n1's owner, paused until now, tries to acquire the free resource as n1: the fence finds no row
    assertFalse(await(pool.<Boolean>withTransaction(tx -> vertxFuture(acquire(tx, "n1", "r")))));
    assertEquals(List.of("r: null, 0"), claims());
  }

  @Test
  void anAcquisitionFirstIsReleasedByTheDelete() throws Exception {
    insertVoters("B");
    await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    sql("INSERT INTO " + CLAIMS + " (resource_id, owner_node_id, generation) VALUES ('r', NULL, 0)");
    await(upsertMarks(store, List.of(new NodeMark("n1", "B", 0, 5000, T0))));
    EphemeralNodeRecord n1 = record("n1");

    // n1's owner acquires the resource, and its transaction is still open when a voter deletes n1
    SqlConnection connection = await(pool.getConnection());
    try {
      Transaction tx = await(connection.begin());
      assertTrue(await(acquire(connection, "n1", "r")));
      CompletableFuture<Boolean> deleting = store.delete(request(n1, List.of("B"), 1), IT_RELEASE_CLAIMS);
      Thread.sleep(300);
      assertFalse(deleting.isDone(), "the delete waits for the acquisition's fence on the node row");
      await(tx.commit());

      // The delete runs after the acquisition, so its hook releases what was acquired
      assertTrue(await(deleting));
    } finally {
      await(connection.close());
    }
    assertEquals("DELETED", nodeStatus("n1"));
    assertEquals(List.of("r: null, 1"), claims());
  }

  /**
   * Concurrent deletes of one node, all through one server or Galera member. Exactly one commits, and so do its hook's
   * changes. That the hook runs once holds only here, where the row lock serializes the deletes: across Galera
   * members, each can run its hook before a Galera conflict rolls all but one back, as hooks in
   * {@link #onGaleraConcurrentMembershipChangesConflictAndSettle} run in transactions that Galera aborts.
   */
  @Test
  void concurrentDeletesHaveExactlyOneWinner() throws Exception {
    insertVoters("B", "C");
    await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    sql("INSERT INTO " + CLAIMS + " (resource_id, owner_node_id, generation) VALUES ('deletes', NULL, 0)");
    await(
        upsertMarks(
            store,
            List.of(new NodeMark("n1", "B", 0, 5000, T0), new NodeMark("n1", "C", 0, 5000, T0))));
    EphemeralNodeRecord node = record("n1");
    AtomicInteger hookRuns = new AtomicInteger();
    // Holds the row lock for a while, so the other transactions have to wait for it
    StoreDeleteHook<SqlConnection> slow =
        (tx, deleted) -> {
          hookRuns.incrementAndGet();
          Promise<Void> done = Promise.promise();
          vertx.setTimer(300, id -> done.complete());
          return done.future()
              .compose(
                  v ->
                      tx.preparedQuery(
                              "UPDATE " + CLAIMS + " SET generation = generation + 1 WHERE resource_id = 'deletes'")
                          .execute())
              .<Void>mapEmpty()
              .toCompletionStage()
              .toCompletableFuture();
        };

    List<CompletableFuture<Boolean>> results = new CopyOnWriteArrayList<>();
    for (String voter : List.of("B", "C", "B", "C")) {
      results.add(store.delete(new DeleteRequest(node, List.of("B", "C"), 2, voter), slow));
    }
    int winners = 0;
    for (CompletableFuture<Boolean> result : results) {
      if (await(result)) {
        winners++;
      }
    }
    assertEquals(1, winners);
    assertEquals(List.of("deletes: null, 1"), claims(), "the hook's changes committed once");
    assertEquals(1, hookRuns.get(), "on one server, the others wait for the row lock and match no row");
    assertEquals("DELETED", nodeStatus("n1"));
  }

  @Test
  void storeLossHookRunsInATransactionOfItsOwn() throws Exception {
    createWorker("A");
    LostNode lost = new LostNode("n1", "A", false, LossReason.ABANDON);
    List<LostNode> hooked = new CopyOnWriteArrayList<>();
    StoreLossHook<SqlConnection> hook =
        (tx, node) -> {
          hooked.add(node);
          return setStatus(tx, node.ownerEntityId(), "LOST");
        };
    await(store.runLossHook(lost, hook));
    assertEquals(List.of(lost), hooked);
    assertEquals("LOST", entityStatus("A"));

    StoreLossHook<SqlConnection> failing =
        (tx, node) ->
            setStatus(tx, node.ownerEntityId(), "ROLLED BACK")
                .thenCompose(v -> CompletableFuture.failedFuture(new RuntimeException("hook failed")));
    assertThrows(ExecutionException.class, () -> await(store.runLossHook(lost, failing)));
    StoreLossHook<SqlConnection> throwing =
        (tx, node) -> {
          throw new IllegalStateException("hook threw");
        };
    assertThrows(ExecutionException.class, () -> await(store.runLossHook(lost, throwing)));
    assertEquals("LOST", entityStatus("A"));
  }

  /** The store's three hooks, each bounded by a timeout: see the EPH-22 tests. */
  private enum HookKind {
    INSERT,
    DELETE,
    LOSS
  }

  private static final Duration HOOK_TIMEOUT = Duration.ofMillis(200);

  /**
   * EPH-22: a hook that outlasts its timeout keeps running, and goes on writing through its connection: the early
   * write runs in the transaction, a slow statement outlasts the timeout, and the late write comes after it. None of
   * it may commit, and the store's own change is rolled back.
   */
  @Test
  void aTimedOutHookCommitsNothingLater() throws Exception {
    for (HookKind kind : HookKind.values()) {
      wipe();
      CompletableFuture<Void> lateWrite = new CompletableFuture<>();
      CompletableFuture<?> result =
          runTimedHook(
              store,
              kind,
              tx ->
                  outbox(tx, "early")
                      .thenCompose(v -> completable(tx.query("SELECT SLEEP(0.8)").execute()))
                      .thenCompose(
                          v -> {
                            CompletableFuture<Void> late = outbox(tx, "late");
                            return late.whenComplete((ok, err) -> lateWrite.complete(null));
                          }));
      assertTimedOut(kind, result);
      await(lateWrite);
      assertNothingCommitted(kind);
    }
  }

  /**
   * EPH-22: a hook that outlasts its timeout while waiting outside the database, and then writes through its
   * connection, also with a query it prepared before the timeout. The next borrower of the pool's only connection
   * must not see those writes, and they mustn't commit with its transaction.
   */
  @Test
  void aTimedOutHookCantWriteIntoTheNextBorrowersTransaction() throws Exception {
    for (HookKind kind : HookKind.values()) {
      wipe();
      Pool single = singleConnectionPool();
      try {
        MySqlEphemraStore singleStore = new MySqlEphemraStore(single);
        CompletableFuture<Void> gate = new CompletableFuture<>();
        CompletableFuture<Void> lateWrites = new CompletableFuture<>();
        CompletableFuture<?> result =
            runTimedHook(
                singleStore,
                kind,
                tx -> {
                  PreparedQuery<RowSet<Row>> prepared =
                      tx.preparedQuery("INSERT INTO " + OUTBOX + " (event_id) VALUES (?)");
                  return completable(prepared.execute(Tuple.of("early")))
                      .thenCompose(v -> gate)
                      .thenCompose(
                          v -> {
                            CompletableFuture<Void> late =
                                completable(prepared.execute(Tuple.of("late-prepared")))
                                    .handle((ok, err) -> null)
                                    .thenCompose(ignored -> outbox(tx, "late-direct"));
                            return late.whenComplete((ok, err) -> lateWrites.complete(null));
                          });
                });
        assertTimedOut(kind, result);

        // The next borrower, in a transaction, while the timed-out hook writes
        SqlConnection next = await(single.getConnection());
        try {
          Transaction tx = await(next.begin());
          gate.complete(null);
          await(lateWrites);
          long seen =
              await(next.query("SELECT COUNT(*) FROM " + OUTBOX).execute()).iterator().next().getLong(0);
          assertEquals(0, seen, kind + ": the next borrower sees the hook's writes");
          await(tx.commit());
        } finally {
          await(next.close());
        }
        assertNothingCommitted(kind);
      } finally {
        await(single.close());
      }
    }
  }

  /**
   * EPH-22: if a timed-out hook's connection can't be closed, e.g. after a Vert.x upgrade changed the internals
   * {@link PhysicalConnections} relies on, it must not go back to the pool, and nothing the hook writes may commit.
   * Nothing else is tried: a {@code KILL CONNECTION} on itself would commit on Galera. The operation completes only
   * once something else closes the connection, as the idle timeout would.
   */
  @Test
  void aConnectionThatCantBeClosedStaysOutOfThePool() throws Exception {
    for (HookKind kind : HookKind.values()) {
      wipe();
      Pool single = singleConnectionPool();
      try {
        MySqlEphemraStore keeping =
            new MySqlEphemraStore(
                single,
                single,
                MySqlTables.DEFAULT,
                connection -> {
                  throw new IllegalStateException("can't close the physical connection");
                });
        CompletableFuture<SqlConnection> hookConnection = new CompletableFuture<>();
        CompletableFuture<Void> gate = new CompletableFuture<>();
        CompletableFuture<Void> lateWrite = new CompletableFuture<>();
        CompletableFuture<?> result =
            runTimedHook(
                keeping,
                kind,
                tx -> {
                  hookConnection.complete(tx);
                  return outbox(tx, "early")
                      .thenCompose(v -> gate)
                      .thenCompose(
                          v -> outbox(tx, "late").whenComplete((ok, err) -> lateWrite.complete(null)));
                });
        Thread.sleep(HOOK_TIMEOUT.toMillis() * 3);
        assertFalse(result.isDone(), kind + ": the operation completed while its connection is open");
        CompletableFuture<SqlConnection> borrowed = single.getConnection().toCompletionStage().toCompletableFuture();
        Thread.sleep(300);
        assertFalse(borrowed.isDone(), kind + ": the live connection went back to the pool");

        // The hook writes on, in its transaction, which stays open and uncommitted
        gate.complete(null);
        await(lateWrite);
        assertEquals(0, one("SELECT COUNT(*) FROM " + OUTBOX).getLong(0), kind + ": a hook write committed");

        // Something else closes the connection
        await(PhysicalConnections.close(await(hookConnection)));
        assertTimedOut(kind, result);
        SqlConnection next = await(borrowed);
        try {
          long seen =
              await(next.query("SELECT COUNT(*) FROM " + OUTBOX).execute()).iterator().next().getLong(0);
          assertEquals(0, seen, kind + ": the next borrower sees the hook's writes");
        } finally {
          await(next.close());
        }
        assertNothingCommitted(kind);
      } finally {
        await(single.close());
      }
    }
  }

  /**
   * Each hook's transaction rolled back unseen right after the hook's first write, as on Galera when a conflict goes
   * to a statement's close, before it writes again: without the guard, the second write would commit on its own,
   * and the COMMIT succeed. The guard fails the transaction (the delete isn't done this tick), and nothing of it
   * commits.
   */
  @Test
  void aHookRolledBackUnseenCommitsNothing() throws Exception {
    MySQLConnectOptions direct = Objects.requireNonNull(connectOptions);
    for (HookKind kind : HookKind.values()) {
      wipe();
      try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
        CompletableFuture<Void> applied = proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, "INSERT INTO " + OUTBOX);
        Pool proxied =
            MySQLBuilder.pool()
                .with(new PoolOptions().setMaxSize(2))
                .connectingTo(TestDatabases.proxied(direct, proxy))
                .using(vertx)
                .build();
        try {
          MySqlEphemraStore through = new MySqlEphemraStore(proxied);
          Function<SqlConnection, CompletableFuture<Void>> body =
              tx -> outbox(tx, "first").thenCompose(v -> outbox(tx, "second"));
          switch (kind) {
            case INSERT:
              assertHiddenRollback(
                  kind, through.insertNode(inserted("n1", "A", false), T0, (tx, node) -> body.apply(tx)));
              break;
            case DELETE:
              insertVoters("B");
              await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
              await(upsertMarks(store, List.of(new NodeMark("n1", "B", 0, 5000, T0))));
              assertFalse(
                  await(through.delete(request(record("n1"), List.of("B"), 1), (tx, node) -> body.apply(tx))),
                  "not deleted this tick");
              break;
            case LOSS:
              assertHiddenRollback(
                  kind,
                  through.runLossHook(
                      new LostNode("n1", "A", false, LossReason.ABANDON), (tx, node) -> body.apply(tx)));
              break;
          }
          applied.get(30, TimeUnit.SECONDS);
        } finally {
          await(proxied.close());
        }
      }
      assertNothingCommitted(kind);
    }
  }

  private static void assertHiddenRollback(HookKind kind, CompletableFuture<?> result) {
    ExecutionException error = assertThrows(ExecutionException.class, () -> await(result), kind + " hook");
    assertTrue(error.getCause() instanceof HiddenRollbackException, kind + ": " + error.getCause());
  }

  /** Sets up what {@code kind}'s hook needs, and runs {@code body} as that hook through {@code on}. */
  private static CompletableFuture<?> runTimedHook(
      MySqlEphemraStore on, HookKind kind, Function<SqlConnection, CompletableFuture<Void>> body) throws Exception {
    switch (kind) {
      case INSERT:
        return on.insertNode(inserted("n1", "A", false), T0, (tx, node) -> body.apply(tx), HOOK_TIMEOUT);
      case DELETE:
        insertVoters("B");
        await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
        await(upsertMarks(store, List.of(new NodeMark("n1", "B", 0, 5000, T0))));
        return on.delete(request(record("n1"), List.of("B"), 1), (tx, node) -> body.apply(tx), HOOK_TIMEOUT);
      case LOSS:
        return on.runLossHook(
            new LostNode("n1", "A", false, LossReason.ABANDON), (tx, node) -> body.apply(tx), HOOK_TIMEOUT);
    }
    throw new AssertionError(kind);
  }

  private static void assertTimedOut(HookKind kind, CompletableFuture<?> result) {
    ExecutionException error = assertThrows(ExecutionException.class, () -> await(result), kind + " hook");
    assertTrue(error.getCause() instanceof TimeoutException, kind + ": " + error.getCause());
  }

  /** Read through the shared pool, so from an independent connection. */
  private static void assertNothingCommitted(HookKind kind) throws Exception {
    assertEquals(0, one("SELECT COUNT(*) FROM " + OUTBOX).getLong(0), kind + ": a hook write committed");
    List<String> nodes =
        await(store.readEphemeralNodesSnapshot()).records().stream()
            .map(EphemeralNodeRecord::nodeId)
            .filter(id -> id.equals("n1"))
            .toList();
    // Only the delete's node existed before: the insert and the delete are rolled back
    assertEquals(kind == HookKind.DELETE ? List.of("n1") : List.of(), nodes, kind + ": the node");
  }

  private static CompletableFuture<Void> outbox(SqlConnection tx, String eventId) {
    return completable(
        tx.preparedQuery("INSERT INTO " + OUTBOX + " (event_id) VALUES (?)").execute(Tuple.of(eventId)));
  }

  private static CompletableFuture<Void> completable(Future<?> future) {
    return future.toCompletionStage().toCompletableFuture().thenApply(ignored -> null);
  }

  @Test
  void snapshotHasEachRecordOnceAndAllMarks() throws Exception {
    insertVoters("B", "C");
    await(store.insertNode(inserted("n1", "A", true), T0, StoreInsertHook.none()));
    await(store.insertNode(inserted("n2", "A", false), T0, StoreInsertHook.none()));
    await(
        upsertMarks(
            store,
            List.of(new NodeMark("n1", "B", 0, 5000, T0), new NodeMark("n1", "C", 0, 6000, T0))));

    EphemeralNodesSnapshot snapshot = await(store.readEphemeralNodesSnapshot());

    assertEquals(
        List.of("B", "C", "n1", "n2"),
        snapshot.records().stream().map(EphemeralNodeRecord::nodeId).sorted().toList());
    assertEquals(
        new EphemeralNodeRecord("n1", "A", true, 0, T0.truncatedTo(ChronoUnit.MILLIS), EphemraConfig.DEFAULTS),
        record("n1"));
    assertEquals(
        List.of("n1/B", "n1/C"),
        snapshot.marks().stream().map(m -> m.markedNodeId() + "/" + m.markerNodeId()).sorted().toList());
  }

  @Test
  void aMarkExistsOnlyWhileBothItsNodesDo() throws Exception {
    insertVoters("B", "C");
    await(store.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    // Marks on a node, or by a voter, that no longer exist are skipped, without failing the others
    await(
        upsertMarks(
            store,
            List.of(
                new NodeMark("gone", "B", 0, 5000, T0),
                new NodeMark("n1", "gone", 0, 5000, T0),
                new NodeMark("n1", "B", 0, 5000, T0),
                new NodeMark("n1", "C", 0, 5000, T0),
                new NodeMark("B", "C", 0, 5000, T0))));
    assertEquals(List.of("B/C", "n1/B", "n1/C"), markIds());

    // Deleting a voter deletes the marks on it and the marks by it, in the same transaction
    assertTrue(await(store.delete(new DeleteRequest(record("B"), List.of("C"), 1, "C"), StoreDeleteHook.none())));
    assertEquals(List.of("n1/C"), markIds());
  }

  @Test
  void votersDeleteClosedNodesEndToEnd() throws Exception {
    List<DeletedNode> deleted = new CopyOnWriteArrayList<>();
    List<Anomaly> anomalies = new CopyOnWriteArrayList<>();
    List<EphemeralNode> nodes = new CopyOnWriteArrayList<>();
    Flower flower = new Flower(2);
    Ephemra.registerFlows(flower);
    flower.initialize();
    try {
      runEndToEnd(flower, nodes, deleted, anomalies);
    } finally {
      // Leftover nodes would keep running and interfere with other tests
      for (EphemeralNode node : nodes) {
        node.close().get(10, TimeUnit.SECONDS);
      }
      flower.shutdownScheduler();
    }
  }

  private void runEndToEnd(
      Flower flower, List<EphemeralNode> nodes, List<DeletedNode> deleted, List<Anomaly> anomalies)
      throws Exception {
    for (String entityId : List.of("A", "B", "C")) {
      createWorker(entityId);
    }
    for (String entityId : List.of("A", "B", "C")) {
      nodes.add(
          Ephemra.node(flower, store, entityId)
              .voting(true)
              .config(END_TO_END)
              .storeDeleteHook(
                  (tx, node) -> {
                    deleted.add(node);
                    return deleteReferences(tx, node.nodeId()).thenCompose(v -> OFFLINE_IF_LAST.onDelete(tx, node));
                  })
              .onAnomaly(anomalies::add)
              .start());
    }
    nodes.add(Ephemra.node(flower, store, "C").config(END_TO_END).start());
    for (EphemeralNode node : nodes) {
      node.established().get(10, TimeUnit.SECONDS);
    }
    String cVoter = nodes.get(2).currentNodeId();
    String cNode = nodes.get(3).currentNodeId();
    // Referenced nodes can be deleted only because the voters' delete hook deletes the references first
    sql("INSERT INTO " + REFERENCES + " (ref_id, node_id) VALUES ('c-voter', '" + cVoter + "'), "
        + "('c-node', '" + cNode + "')");

    Thread.sleep(3000);
    assertEquals("ACTIVE", nodeStatus(cNode));
    assertEquals(3L, one("SELECT COUNT(*) FROM ephemeral_node WHERE voting").getLong(0));
    assertTrue(deleted.isEmpty());

    // Closing one of C's nodes doesn't make C offline: it still has another node
    nodes.get(3).close().get(10, TimeUnit.SECONDS);
    waitForStatus(MySqlTables.DEFAULT, cNode, "DELETED");
    assertNull(entityStatus("C"));

    nodes.get(2).close().get(10, TimeUnit.SECONDS);
    waitForStatus(MySqlTables.DEFAULT, cVoter, "DELETED");

    assertEquals(2, deleted.size(), deleted.toString());
    assertTrue(deleted.stream().allMatch(n -> n.ownerEntityId().equals("C")));
    assertEquals("OFFLINE", entityStatus("C"));
    assertNull(entityStatus("A"));
    assertEquals(2L, one("SELECT COUNT(*) FROM ephemeral_node").getLong(0));
    assertEquals(0L, one("SELECT COUNT(*) FROM " + REFERENCES).getLong(0));
    assertTrue(anomalies.isEmpty(), anomalies.toString());
  }

  @Test
  void groupsInOneDatabaseAreIsolated() throws Exception {
    assertEquals(GROUP2, store2.tables());
    // The same ids in both groups don't collide
    for (MySqlEphemraStore s : List.of(store, store2)) {
      await(s.insertNode(inserted("n1", "A", false), T0, StoreInsertHook.none()));
    }
    await(store2.insertNode(inserted("B", "V", true), T0, StoreInsertHook.none()));
    await(store2.heartbeat("n1", T0));
    await(upsertMarks(store2, List.of(new NodeMark("n1", "B", 1, 5000, T0))));
    EphemeralNodeRecord n1InGroup2 =
        await(store2.readEphemeralNodesSnapshot()).records().stream()
            .filter(n -> n.nodeId().equals("n1"))
            .findFirst()
            .orElseThrow();

    assertEquals(0, record("n1").heartbeatVersion());
    assertEquals(1, n1InGroup2.heartbeatVersion());
    assertTrue(await(store.readEphemeralNodesSnapshot()).marks().isEmpty());
    assertEquals(1, await(store2.readEphemeralNodesSnapshot()).marks().size());

    assertTrue(await(store2.delete(new DeleteRequest(n1InGroup2, List.of("B"), 1, "B"), StoreDeleteHook.none())));
    assertEquals("DELETED", nodeStatus(GROUP2, "n1"));
    assertEquals("ACTIVE", nodeStatus(MySqlTables.DEFAULT, "n1"));
  }

  @Test
  void votersOfDifferentGroupsDontInteract() throws Exception {
    List<DeletedNode> deleted1 = new CopyOnWriteArrayList<>();
    List<DeletedNode> deleted2 = new CopyOnWriteArrayList<>();
    List<EphemeralNode> nodes = new CopyOnWriteArrayList<>();
    Flower flower = new Flower(2);
    Ephemra.registerFlows(flower);
    flower.initialize();
    try {
      // Same entity ids in both groups
      for (String entityId : List.of("A", "B")) {
        nodes.add(startVoter(flower, store, entityId, deleted1));
        nodes.add(startVoter(flower, store2, entityId, deleted2));
      }
      EphemeralNode bInGroup2 = nodes.get(3);
      String bVoter = bInGroup2.currentNodeId();
      Thread.sleep(3000);
      assertTrue(deleted1.isEmpty() && deleted2.isEmpty());

      bInGroup2.close().get(10, TimeUnit.SECONDS);
      waitForStatus(GROUP2, bVoter, "DELETED");

      assertEquals(1, deleted2.size(), deleted2.toString());
      assertEquals(bVoter, deleted2.get(0).nodeId());
      assertTrue(deleted1.isEmpty(), deleted1.toString());
      assertEquals(2L, one("SELECT COUNT(*) FROM ephemeral_node WHERE voting").getLong(0));
    } finally {
      for (EphemeralNode node : nodes) {
        node.close().get(10, TimeUnit.SECONDS);
      }
      flower.shutdownScheduler();
    }
  }

  private static EphemeralNode startVoter(
      Flower flower, MySqlEphemraStore groupStore, String entityId, List<DeletedNode> deleted)
      throws Exception {
    EphemeralNode voter =
        Ephemra.node(flower, groupStore, entityId)
            .voting(true)
            .config(END_TO_END)
            .storeDeleteHook(
                (tx, node) -> {
                  deleted.add(node);
                  return CompletableFuture.completedFuture(null);
                })
            .start();
    voter.established().get(10, TimeUnit.SECONDS);
    return voter;
  }

  private static void waitForStatus(MySqlTables tables, String nodeId, String status) throws Exception {
    EphemraFlowerTest.waitFor(
        () -> {
          try {
            return nodeStatus(tables, nodeId).equals(status);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        },
        Duration.ofSeconds(15));
  }

  // ---------------------------------------------------------------- owner entities

  @Test
  void theEntityBaseTableIsOnlyAnId() throws Exception {
    List<String> columns = new ArrayList<>();
    for (Row row :
        await(
            pool.preparedQuery(
                    "SELECT column_name FROM information_schema.columns "
                        + "WHERE table_schema = DATABASE() AND table_name = ? ORDER BY ordinal_position")
                .execute(Tuple.of(MySqlTables.DEFAULT.entity())))) {
      columns.add(row.getString(0));
    }
    assertEquals(List.of("ephemeral_entity_id"), columns);
  }

  /**
   * EPH-21: without hooks, establishing, heartbeating, expiring and re-establishing nodes neither recreates a retired
   * owner nor changes an existing one.
   */
  @Test
  void nodesWithoutHooksLeaveOwnerEntitiesAlone() throws Exception {
    createWorker("kept");
    sql("UPDATE " + WORKERS + " SET status = 'ONLINE', membership_version = 7 WHERE ephemeral_entity_id = 'kept'");
    createWorker("retired");
    retireWorker("retired");
    insertVoters("B");

    for (String owner : List.of("kept", "retired", "never")) {
      String first = owner + "-1";
      await(store.insertNode(inserted(first, owner, false), T0, StoreInsertHook.none()));
      assertTrue(await(store.heartbeat(first, T0.plusSeconds(1))));
      assertTrue(await(store.heartbeat(first, T0.plusSeconds(2))));
      // Expired: the owner stopped heartbeating at version 2, and a voter deletes it
      assertTrue(await(upsertMarks(store, List.of(new NodeMark(first, "B", 2, 5000, T0)))).get(0));
      assertTrue(await(store.delete(request(record(first), List.of("B"), 1), StoreDeleteHook.none())));
      // Re-established as a new instance
      String second = owner + "-2";
      await(store.insertNode(inserted(second, owner, false), T0, StoreInsertHook.none()));
      assertTrue(await(store.heartbeat(second, T0.plusSeconds(3))));
      assertEquals(List.of(second), nodesOf(owner));
    }

    assertEquals(List.of("kept"), entityIds());
    assertEquals(List.of("kept: ONLINE, 7"), workers());
  }

  /** The same, end to end: a closed node expires, voters delete it, and its owner starts a new one. */
  @Test
  void nodesWithoutHooksLeaveOwnerEntitiesAloneEndToEnd() throws Exception {
    createWorker("kept");
    sql("UPDATE " + WORKERS + " SET status = 'ONLINE', membership_version = 7 WHERE ephemeral_entity_id = 'kept'");
    createWorker("retired");
    retireWorker("retired");
    List<EphemeralNode> nodes = new CopyOnWriteArrayList<>();
    Flower flower = new Flower(2);
    Ephemra.registerFlows(flower);
    flower.initialize();
    try {
      nodes.add(Ephemra.node(flower, store, "kept").voting(true).config(END_TO_END).start());
      Ephemra.NodeBuilder<SqlConnection> retired = Ephemra.node(flower, store, "retired").config(END_TO_END);
      nodes.add(retired.start());
      for (EphemeralNode node : nodes) {
        node.established().get(10, TimeUnit.SECONDS);
      }
      String first = nodes.get(1).currentNodeId();
      waitForHeartbeat(first);

      nodes.get(1).close().get(10, TimeUnit.SECONDS);
      waitForStatus(MySqlTables.DEFAULT, first, "DELETED");
      nodes.add(retired.start());
      nodes.get(2).established().get(10, TimeUnit.SECONDS);
      String second = nodes.get(2).currentNodeId();
      waitForHeartbeat(second);

      assertEquals(List.of(second), nodesOf("retired"));
      assertEquals(List.of("kept"), entityIds());
      assertEquals(List.of("kept: ONLINE, 7"), workers());
    } finally {
      for (EphemeralNode node : nodes) {
        node.close().get(10, TimeUnit.SECONDS);
      }
      flower.shutdownScheduler();
    }
  }

  @Test
  void aStoreInsertHookCanRejectAMissingOwner() throws Exception {
    createWorker("retired");
    retireWorker("retired");

    assertThrows(
        ExecutionException.class,
        () -> await(store.insertNode(inserted("n1", "retired", false), T0, ONLINE_IF_OWNED)));
    assertEquals(List.of(), nodesOf("retired"), "the insert rolled back");
    assertEquals(List.of(), entityIds());
  }

  /**
   * EPH-21: the store neither reads nor writes the entity table. With it dropped, every store operation works:
   * establishing, heartbeating, reading snapshots, marking, fencing, the loss hook's transaction, deleting, and
   * re-establishing.
   */
  @Test
  void theStoreNeverUsesTheEntityTable() throws Exception {
    for (String table : List.of(NO_ENTITY.mark(), NO_ENTITY.node(), NO_ENTITY.entity())) {
      sql("DROP TABLE IF EXISTS " + table);
    }
    applySchema(NO_ENTITY);
    sql("DROP TABLE " + NO_ENTITY.entity());
    try {
      MySqlEphemraStore noEntity = new MySqlEphemraStore(pool, NO_ENTITY);
      await(noEntity.insertNode(inserted("B", "V", true), T0, StoreInsertHook.none()));
      await(noEntity.insertNode(inserted("a1", "A", false), T0, StoreInsertHook.none()));
      assertTrue(await(noEntity.heartbeat("a1", T0.plusSeconds(1))));
      assertTrue(await(pool.<Boolean>withTransaction(tx -> vertxFuture(noEntity.fence(tx, "a1")))));
      StoreLossHook<SqlConnection> noLossHook = (tx, node) -> CompletableFuture.completedFuture(null);
      await(noEntity.runLossHook(new LostNode("a1", "A", false, LossReason.ABANDON), noLossHook));

      assertTrue(await(upsertMarks(noEntity, List.of(new NodeMark("a1", "B", 1, 5000, T0)))).get(0));
      EphemeralNodeRecord a1 =
          await(noEntity.readEphemeralNodesSnapshot()).records().stream()
              .filter(n -> n.nodeId().equals("a1"))
              .findFirst()
              .orElseThrow();
      assertTrue(await(noEntity.delete(request(a1, List.of("B"), 1), StoreDeleteHook.none())));

      await(noEntity.insertNode(inserted("a2", "A", false), T0, StoreInsertHook.none()));
      assertEquals(
          List.of("B", "a2"),
          await(noEntity.readEphemeralNodesSnapshot()).records().stream()
              .map(EphemeralNodeRecord::nodeId)
              .sorted()
              .toList());
    } finally {
      for (String table : List.of(NO_ENTITY.mark(), NO_ENTITY.node())) {
        sql("DROP TABLE IF EXISTS " + table);
      }
    }
  }

  private static void waitForHeartbeat(String nodeId) throws Exception {
    EphemraFlowerTest.waitFor(
        () -> {
          try {
            return record(nodeId).heartbeatVersion() > 0;
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        },
        Duration.ofSeconds(15));
  }

  // ---------------------------------------------------------------- entity membership

  /**
   * The README's insert hook: the entity is online. It writes the entity's row, bumping its version, so it conflicts
   * with every other membership change of the entity; an owner without a row fails the insert.
   */
  private static final StoreInsertHook<SqlConnection> ONLINE_IF_OWNED =
      (tx, node) ->
          tx.preparedQuery(
                  "UPDATE " + WORKERS + " SET status = 'ONLINE', membership_version = membership_version + 1 "
                      + "WHERE ephemeral_entity_id = ?")
              .execute(Tuple.of(node.ownerEntityId()))
              .<Void>compose(
                  rows ->
                      rows.rowCount() == 1
                          ? Future.succeededFuture()
                          : Future.failedFuture(new IllegalStateException("no worker " + node.ownerEntityId())))
              .toCompletionStage()
              .toCompletableFuture();

  /**
   * The README's delete hook: writes the entity's row first, then the entity is offline if it has no other node,
   * checked in the {@code UPDATE}, a locking read.
   */
  private static final StoreDeleteHook<SqlConnection> OFFLINE_IF_LAST =
      (tx, node) ->
          bumpMembership(tx, node.ownerEntityId())
              .thenCompose(v -> setStatusIfNoOtherNode(tx, node.ownerEntityId(), node.nodeId(), "OFFLINE"));

  @Test
  void theLastTwoDeletesOfAnEntitySerializeOnItsRow() throws Exception {
    createWorker("E");
    await(store.insertNode(inserted("a1", "E", false), T0, ONLINE_IF_OWNED));
    await(store.insertNode(inserted("a2", "E", false), T0, ONLINE_IF_OWNED));
    insertVoters("B");
    await(upsertMarks(store, List.of(new NodeMark("a1", "B", 0, 5000, T0), new NodeMark("a2", "B", 0, 5000, T0))));
    EphemeralNodeRecord a1 = record("a1");
    EphemeralNodeRecord a2 = record("a2");
    CompletableFuture<Void> gate = new CompletableFuture<>();
    CompletableFuture<Void> checked = new CompletableFuture<>();
    CompletableFuture<Long> bumping = new CompletableFuture<>();
    CompletableFuture<Void> bumped = new CompletableFuture<>();

    RecordingStore firstStore = new RecordingStore(pool);
    RecordingStore secondStore = new RecordingStore(pool);

    // The first delete's hook has checked for a sibling (a2 is there), and holds its transaction open
    CompletableFuture<Boolean> first =
        firstStore.store.delete(
            request(a1, List.of("B"), 1),
            (tx, node) ->
                OFFLINE_IF_LAST.onDelete(tx, node).thenRun(() -> checked.complete(null)).thenCompose(v -> gate));
    await(checked);
    CompletableFuture<Boolean> second =
        secondStore.store.delete(request(a2, List.of("B"), 1), signalingBump(bumping, bumped));
    try {
      assertWaitsAt(
          await(bumping),
          "UPDATE " + WORKERS + " SET membership_version",
          "the second delete waits for the entity row");
      assertFalse(bumped.isDone(), "before it checks");
    } finally {
      gate.complete(null);
    }
    // Each commits, or loses to a conflict, depending on the isolation level and innodb_snapshot_isolation; one that
    // lost was rolled back whole, and is retried, as on a voter's next tick
    boolean firstCommitted = committed(first, firstStore, MySqlEphemraStoreIT::assertRetryableConflict);
    boolean secondCommitted = committed(second, secondStore, MySqlEphemraStoreIT::assertRetryableConflict);
    assertTrue(firstCommitted || secondCommitted, "at least one racing transaction commits");
    if (!firstCommitted) {
      assertTrue(await(store.delete(request(a1, List.of("B"), 1), OFFLINE_IF_LAST)));
    }
    if (!secondCommitted) {
      assertTrue(await(store.delete(request(a2, List.of("B"), 1), OFFLINE_IF_LAST)));
    }
    assertEquals("OFFLINE", entityStatus("E"));
    assertEquals(List.of(), nodesOf("E"));
    assertEquals(4L, membershipVersion("E"));
  }

  @Test
  void aReplacementRacingTheLastDeleteWaitsForIt() throws Exception {
    createWorker("E");
    await(store.insertNode(inserted("a1", "E", false), T0, ONLINE_IF_OWNED));
    insertVoters("B");
    await(upsertMarks(store, List.of(new NodeMark("a1", "B", 0, 5000, T0))));
    EphemeralNodeRecord a1 = record("a1");
    CompletableFuture<Void> gate = new CompletableFuture<>();
    CompletableFuture<Void> checked = new CompletableFuture<>();
    CompletableFuture<Void> written = new CompletableFuture<>();

    RecordingStore deleter = new RecordingStore(pool);
    RecordingStore inserter = new RecordingStore(pool);

    // The last node's delete has found no sibling, set OFFLINE, and holds its transaction open
    CompletableFuture<Boolean> delete =
        deleter.store.delete(
            request(a1, List.of("B"), 1),
            (tx, node) ->
                OFFLINE_IF_LAST.onDelete(tx, node).thenRun(() -> checked.complete(null)).thenCompose(v -> gate));
    await(checked);
    CompletableFuture<Void> replacement =
        inserter.store.insertNode(
            inserted("a2", "E", false),
            T0,
            (tx, node) -> ONLINE_IF_OWNED.onInsert(tx, node).thenRun(() -> written.complete(null)));
    try {
      // With gap locks, the delete's check also locked the gaps between the entity's nodes: the insert waits at its
      // node row, before it reaches the entity row. Without them, and on Galera, which doesn't replicate them, the
      // entity row serializes the two; see onGaleraConcurrentMembershipChangesConflictAndSettle
      assertWaitsAt(
          null,
          gapLocks ? "INSERT INTO `ephemeral_node`" : "UPDATE " + WORKERS + " SET status = 'ONLINE'",
          "the insert waits for the delete");
      assertFalse(written.isDone(), "before its hook");
    } finally {
      gate.complete(null);
    }
    // Each commits, or loses to a conflict, and is retried: the delete on a voter's next tick, the insert as the
    // node's next attempt
    boolean deleted = committed(delete, deleter, MySqlEphemraStoreIT::assertRetryableConflict);
    boolean replaced = committed(replacement, inserter, MySqlEphemraStoreIT::assertRetryableConflict);
    assertTrue(deleted || replaced, "at least one racing transaction commits");
    if (!deleted) {
      assertTrue(await(store.delete(request(a1, List.of("B"), 1), OFFLINE_IF_LAST)));
    }
    if (!replaced) {
      await(store.insertNode(inserted("a2", "E", false), T0, ONLINE_IF_OWNED));
    }
    assertEquals("ONLINE", entityStatus("E"));
    assertEquals(List.of("a2"), nodesOf("E"));
  }

  @Test
  void theLastDeleteRacingAReplacementWaitsForIt() throws Exception {
    createWorker("E");
    await(store.insertNode(inserted("a1", "E", false), T0, ONLINE_IF_OWNED));
    insertVoters("B");
    await(upsertMarks(store, List.of(new NodeMark("a1", "B", 0, 5000, T0))));
    EphemeralNodeRecord a1 = record("a1");
    CompletableFuture<Void> gate = new CompletableFuture<>();
    CompletableFuture<Void> inserted = new CompletableFuture<>();
    CompletableFuture<Long> bumping = new CompletableFuture<>();
    CompletableFuture<Void> bumped = new CompletableFuture<>();

    RecordingStore inserter = new RecordingStore(pool);
    RecordingStore deleter = new RecordingStore(pool);

    // The replacement is inserted, ONLINE, and holds its transaction open
    CompletableFuture<Void> replacement =
        inserter.store.insertNode(
            inserted("a2", "E", false),
            T0,
            (tx, node) ->
                ONLINE_IF_OWNED.onInsert(tx, node).thenRun(() -> inserted.complete(null)).thenCompose(v -> gate));
    await(inserted);
    CompletableFuture<Boolean> delete =
        deleter.store.delete(request(a1, List.of("B"), 1), signalingBump(bumping, bumped));
    try {
      assertWaitsAt(
          await(bumping), "UPDATE " + WORKERS + " SET membership_version", "the delete waits for the entity row");
      assertFalse(bumped.isDone(), "before it checks");
    } finally {
      gate.complete(null);
    }
    // Each commits, or loses to a conflict, and is retried
    boolean replaced = committed(replacement, inserter, MySqlEphemraStoreIT::assertRetryableConflict);
    boolean deleted = committed(delete, deleter, MySqlEphemraStoreIT::assertRetryableConflict);
    assertTrue(deleted || replaced, "at least one racing transaction commits");
    if (!replaced) {
      await(store.insertNode(inserted("a2", "E", false), T0, ONLINE_IF_OWNED));
    }
    if (!deleted) {
      assertTrue(await(store.delete(request(a1, List.of("B"), 1), OFFLINE_IF_LAST)));
    }
    assertEquals("ONLINE", entityStatus("E"), "the delete saw the replacement");
    assertEquals(List.of("a2"), nodesOf("E"));
  }

  /**
   * {@link #OFFLINE_IF_LAST}, completing {@code bumping} with its connection's id right before its write of the
   * entity row, and {@code bumped} once that's done.
   */
  private static StoreDeleteHook<SqlConnection> signalingBump(
      CompletableFuture<Long> bumping, CompletableFuture<Void> bumped) {
    return (tx, node) ->
        tx.query("SELECT CONNECTION_ID()")
            .execute()
            .toCompletionStage()
            .toCompletableFuture()
            .thenAccept(rows -> bumping.complete(rows.iterator().next().getLong(0)))
            .thenCompose(v -> bumpMembership(tx, node.ownerEntityId()))
            .thenRun(() -> bumped.complete(null))
            .thenCompose(v -> setStatusIfNoOtherNode(tx, node.ownerEntityId(), node.nodeId(), "OFFLINE"));
  }

  /**
   * Waits until a transaction of the test database waits for a row lock, and asserts the statement it waits at
   * starts with {@code statement}: proof that a competing transaction reached a conflicting statement, rather than
   * not having run yet, and of which lock it waits for. {@code threadId}: the waiting connection's, if known.
   *
   * <p>Reads {@code information_schema.INNODB_TRX}, as on MySQL and MariaDB, which needs the PROCESS privilege.
   * MariaDB refreshes it only after 100 ms without a read, so it's read every 200 ms: polled faster, it can stay
   * stale.
   */
  private static void assertWaitsAt(@Nullable Long threadId, String statement, String message) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (true) {
      Thread.sleep(200);
      List<String> waiting = new ArrayList<>();
      for (Row row :
          await(
              pool.preparedQuery(
                      "SELECT t.trx_query FROM information_schema.INNODB_TRX t "
                          + "JOIN information_schema.PROCESSLIST p ON p.ID = t.trx_mysql_thread_id "
                          + "WHERE t.trx_state = 'LOCK WAIT' AND p.DB = DATABASE() "
                          + "AND (? IS NULL OR t.trx_mysql_thread_id = ?)")
                  .execute(Tuple.of(threadId, threadId)))) {
        waiting.add(row.getString(0));
      }
      if (!waiting.isEmpty()) {
        assertEquals(1, waiting.size(), () -> "one transaction waits: " + waiting);
        String query = String.valueOf(waiting.get(0));
        assertTrue(query.startsWith(statement), () -> message + ", at " + statement + "..., not at: " + query);
        return;
      }
      if (System.nanoTime() - deadline > 0) {
        fail(message + ": no transaction waits for a lock");
      }
    }
  }

  /**
   * Both acquisition statements succeed on member 1 while member 2 sees the resource as free. Only the node
   * row, written by fence and deleted by the sweep, forces a conflict. Exercise both commit orders.
   */
  @Test
  void onGaleraFencedAcquisitionAndDeleteConflictAndSettle() throws Exception {
    String host2 = System.getenv("EPHEMRA_GALERA_HOST_2");
    assumeTrue(host2 != null, "EPHEMRA_GALERA_HOST_2 not set");
    causalReadFailures.clear();
    Pool member1 = causalPool(System.getenv("EPHEMRA_MYSQL_HOST"), env("EPHEMRA_MYSQL_PORT", "3306"));
    Pool member2 = causalPool(host2, env("EPHEMRA_GALERA_PORT_2", env("EPHEMRA_MYSQL_PORT", "3306")));
    try {
      insertVoters("B");
      sql("INSERT INTO " + CLAIMS + " (resource_id, owner_node_id, generation) VALUES ('r', NULL, 0)");
      RecordingStore deleter = new RecordingStore(member2);

      // Delete commits while the fenced acquisition is still open. The first failure must be at COMMIT.
      DeleteRequest first = markedClaimOwner("n1");
      long before = galeraConflicts(member1);
      SqlConnection owner = await(member1.getConnection());
      try {
        Transaction tx = await(owner.begin());
        assertTrue(await(acquire(owner, "n1", "r")));
        assertTrue(await(deleter.store.delete(first, IT_RELEASE_CLAIMS)));
        ExecutionException rejected = assertThrows(ExecutionException.class, () -> await(tx.commit()));
        assertGaleraConflict(rejected.getCause());
      } finally {
        await(owner.close());
      }
      assertGaleraConflictCounted(member1, before);
      assertClaimOnBoth(member1, member2, List.of(), "r: null, 0");

      // Now hold the delete after the hook saw no claim. Committing the acquisition must invalidate that
      // delete, or it could remove the node and leave a dangling claim.
      DeleteRequest second = markedClaimOwner("n2");
      long beforeDelete = galeraConflicts(member2);
      CompletableFuture<Void> checked = new CompletableFuture<>();
      CompletableFuture<Void> proceed = new CompletableFuture<>();
      CompletableFuture<Boolean> deletion;
      SqlConnection nextOwner = await(member1.getConnection());
      try {
        Transaction tx = await(nextOwner.begin());
        assertTrue(await(acquire(nextOwner, "n2", "r")));
        deletion =
            deleter.store.delete(
                second,
                (connection, node) ->
                    IT_RELEASE_CLAIMS.onDelete(connection, node)
                        .thenRun(() -> checked.complete(null))
                        .thenCompose(v -> proceed.orTimeout(10, TimeUnit.SECONDS)));
        await(CompletableFuture.anyOf(checked, deletion));
        assertTrue(checked.isDone(), "delete reached the hook before acquisition committed");
        await(tx.commit());
      } finally {
        proceed.complete(null);
        await(nextOwner.close());
      }
      assertFalse(committed(deletion, deleter, MySqlEphemraStoreIT::assertGaleraConflict));
      assertGaleraConflictCounted(member2, beforeDelete);
      assertClaimOnBoth(member1, member2, List.of("n2"), "r: n2, 1");

      // A fresh delete sees the committed claim and releases it without rolling back the generation.
      assertTrue(await(deleter.store.delete(second, IT_RELEASE_CLAIMS)));
      assertClaimOnBoth(member1, member2, List.of(), "r: null, 1");
    } finally {
      await(member1.close());
      await(member2.close());
    }
  }

  private static DeleteRequest markedClaimOwner(String id) throws Exception {
    await(store.insertNode(inserted(id, "A", false), T0, StoreInsertHook.none()));
    assertTrue(await(store.upsertMark(new NodeMark(id, "B", 0, 5000, T0))));
    return request(record(id), List.of("B"), 1);
  }

  private static void assertClaimOnBoth(Pool member1, Pool member2, List<String> nodes, String claim)
      throws Exception {
    for (Pool member : List.of(member1, member2)) {
      assertEquals(nodes, nodesOf(member, "A"));
      assertEquals(List.of(claim), claims(member));
    }
    assertCausalReads();
  }

  /**
   * On Galera, with connections pinned to two members (EPHEMRA_MYSQL_HOST, and EPHEMRA_GALERA_HOST_2 /
   * EPHEMRA_GALERA_PORT_2; skipped without them): the README's hooks run in both transactions before either commits,
   * {@link #OFFLINE_IF_LAST} in each delete and {@link #ONLINE_IF_OWNED} in the insert. Each writes the entity's row,
   * and each delete checks for a sibling in its status {@code UPDATE}. The first to proceed commits; the second
   * proceeds only after it, so Galera must roll it back, and the test requires exactly that: a timeout or any other
   * error fails it. Which mechanism does is timing: the winner's applier usually brute-force aborts the loser before
   * it reaches certification; otherwise certification fails it at commit. Either counts, and the test checks that
   * one of the two counters rose on the losing member. Then the loser is retried, as a voter retries a delete on its
   * next tick and a node retries a failed insert, and the status settles to match the rows on both members.
   *
   * <p>Assumes the test cluster runs no other conflicting workload: one would also raise those counters.
   */
  @Test
  void onGaleraConcurrentMembershipChangesConflictAndSettle() throws Exception {
    String host2 = System.getenv("EPHEMRA_GALERA_HOST_2");
    assumeTrue(host2 != null, "EPHEMRA_GALERA_HOST_2 not set");
    causalReadFailures.clear();
    Pool member1 = causalPool(System.getenv("EPHEMRA_MYSQL_HOST"), env("EPHEMRA_MYSQL_PORT", "3306"));
    Pool member2 = causalPool(host2, env("EPHEMRA_GALERA_PORT_2", env("EPHEMRA_MYSQL_PORT", "3306")));
    try {
      MySqlEphemraStore on1 = new MySqlEphemraStore(member1, MySqlTables.DEFAULT);
      createWorker("E");
      await(on1.insertNode(inserted("B", "V", true), T0, StoreInsertHook.none()));
      assertCausalReads();

      // The last two nodes, deleted on different members: a1's delete commits first, a2's after it
      await(on1.insertNode(inserted("a1", "E", false), T0, ONLINE_IF_OWNED));
      await(on1.insertNode(inserted("a2", "E", false), T0, ONLINE_IF_OWNED));
      await(upsertMarks(on1, List.of(new NodeMark("a1", "B", 0, 5000, T0), new NodeMark("a2", "B", 0, 5000, T0))));
      RecordingStore first = new RecordingStore(member1);
      RecordingStore second = new RecordingStore(member2);
      CompletableFuture<Void> checked1 = new CompletableFuture<>();
      CompletableFuture<Void> checked2 = new CompletableFuture<>();
      CompletableFuture<Void> bothChecked = CompletableFuture.allOf(checked1, checked2);
      long conflictsBefore = galeraConflicts(member2);
      CompletableFuture<Boolean> delete1 =
          first.store.delete(
              request(record("a1"), List.of("B"), 1), offlineIfLastThenAwait(checked1, bothChecked));
      // Proceeds once the first committed; if it failed, so does this one's hook, and the test
      CompletableFuture<Boolean> delete2 =
          second.store.delete(
              request(record("a2"), List.of("B"), 1),
              offlineIfLastThenAwait(checked2, CompletableFuture.allOf(bothChecked, delete1)));
      boolean committed1 = committed(delete1, first, MySqlEphemraStoreIT::assertGaleraConflict);
      boolean committed2 = committed(delete2, second, MySqlEphemraStoreIT::assertGaleraConflict);
      assertCausalReads();
      assertTrue(bothChecked.isDone(), "both hooks saw the sibling before either committed");
      assertTrue(committed1, "the first delete commits");
      assertFalse(committed2, "Galera rolls back the second");
      assertGaleraConflictCounted(member2, conflictsBefore);
      assertEquals(List.of("a2"), nodesOf(member1, "E"));
      assertEquals(List.of("a2"), nodesOf(member2, "E"));
      assertTrue(await(on1.delete(request(record("a2"), List.of("B"), 1), OFFLINE_IF_LAST)));
      assertSettled(member1, "E", "OFFLINE", List.of());
      assertSettled(member2, "E", "OFFLINE", List.of());

      // A replacement inserted on one member, racing the last node's delete on the other: the replacement commits
      // first, the delete after it
      await(on1.insertNode(inserted("a3", "E", false), T0, ONLINE_IF_OWNED));
      await(upsertMarks(on1, List.of(new NodeMark("a3", "B", 0, 5000, T0))));
      RecordingStore inserter = new RecordingStore(member2);
      RecordingStore deleter = new RecordingStore(member1);
      CompletableFuture<Void> deleteChecked = new CompletableFuture<>();
      CompletableFuture<Void> insertDone = new CompletableFuture<>();
      CompletableFuture<Void> both = CompletableFuture.allOf(deleteChecked, insertDone);
      long deleterConflictsBefore = galeraConflicts(member1);
      CompletableFuture<Void> replacement =
          inserter.store.insertNode(
              inserted("a4", "E", false),
              T0,
              (tx, node) ->
                  ONLINE_IF_OWNED.onInsert(tx, node)
                      .thenRun(() -> insertDone.complete(null))
                      .thenCompose(v -> both.orTimeout(10, TimeUnit.SECONDS)));
      CompletableFuture<Boolean> lastDelete =
          deleter.store.delete(
              request(record("a3"), List.of("B"), 1),
              offlineIfLastThenAwait(deleteChecked, CompletableFuture.allOf(both, replacement)));
      boolean replaced = committed(replacement, inserter, MySqlEphemraStoreIT::assertGaleraConflict);
      boolean deleted = committed(lastDelete, deleter, MySqlEphemraStoreIT::assertGaleraConflict);
      assertCausalReads();
      assertTrue(both.isDone(), "the delete's hook found no sibling before the replacement committed");
      assertTrue(replaced, "the replacement commits");
      assertFalse(deleted, "Galera rolls back the delete");
      assertGaleraConflictCounted(member1, deleterConflictsBefore);
      assertEquals(List.of("a3", "a4"), nodesOf(member1, "E"));
      assertEquals(List.of("a3", "a4"), nodesOf(member2, "E"));
      assertTrue(await(on1.delete(request(record("a3"), List.of("B"), 1), OFFLINE_IF_LAST)));
      assertSettled(member1, "E", "ONLINE", List.of("a4"));
      assertSettled(member2, "E", "ONLINE", List.of("a4"));
    } finally {
      await(member1.close());
      await(member2.close());
    }
  }

  /**
   * A store on one member that records why its deletes' transactions failed, for {@link #committed}: {@code
   * delete()} reports a conflict and a node that doesn't qualify alike, as {@code false}.
   */
  private static final class RecordingStore {
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final MySqlEphemraStore store;

    RecordingStore(Pool member) {
      store = new MySqlEphemraStore(member, member, MySqlTables.DEFAULT, PhysicalConnections::close, failures::add);
    }
  }

  /**
   * Whether a racing attempt committed. One that didn't must have lost to a conflict that {@code assertConflict}
   * accepts; a timeout, another error, or a delete that didn't qualify fails the test.
   */
  private static boolean committed(
      CompletableFuture<?> attempt, RecordingStore on, Consumer<Throwable> assertConflict) throws Exception {
    Object result;
    try {
      result = await(attempt);
    } catch (ExecutionException e) {
      assertConflict.accept(e.getCause());
      return false;
    }
    if (Boolean.FALSE.equals(result)) {
      assertEquals(1, on.failures.size(), () -> "the transaction failed once: " + on.failures);
      assertConflict.accept(on.failures.get(0));
      return false;
    }
    assertEquals(List.of(), on.failures, "the transaction committed");
    return true;
  }

  /**
   * A conflict the store retries ({@link MySqlEphemraStore#isConflict}): a deadlock or lock conflict
   * ({@code ER_LOCK_DEADLOCK}), or a snapshot-isolation conflict ({@code ER_CHECKREAD}).
   */
  private static void assertRetryableConflict(Throwable error) {
    assertTrue(MySqlEphemraStore.isConflict(error), () -> "not a retryable conflict: " + error);
  }

  /** Error 1213: how Galera reports both a certification failure and a brute-force abort. */
  private static void assertGaleraConflict(Throwable error) {
    Throwable cause = error;
    while (cause instanceof CompletionException && cause.getCause() != null) {
      cause = cause.getCause();
    }
    // Reported, or rolled back without the database reporting it, which the transaction's guard found
    assertTrue(
        cause instanceof HiddenRollbackException
            || (cause instanceof MySQLException
                && ((MySQLException) cause).getErrorCode() == MySqlEphemraStore.ER_LOCK_DEADLOCK),
        () -> "not a Galera conflict: " + error);
  }

  /** Conflicts that rolled back local transactions on {@code member}: certification failures and brute-force aborts. */
  private static long galeraConflicts(Pool member) throws Exception {
    long conflicts = 0;
    for (Row row :
        await(
            member
                .query(
                    "SHOW GLOBAL STATUS WHERE Variable_name IN ('wsrep_local_cert_failures', 'wsrep_local_bf_aborts')")
                .execute())) {
      conflicts += Long.parseLong(row.getString(1));
    }
    return conflicts;
  }

  /** The race's loser lost to Galera on {@code member}: one of its conflict counters rose. */
  private static void assertGaleraConflictCounted(Pool member, long conflictsBefore) throws Exception {
    long conflicts = galeraConflicts(member);
    assertTrue(
        conflicts > conflictsBefore,
        () -> "no certification failure or brute-force abort counted on the losing member: " + conflicts);
  }

  /**
   * The README's delete hook, {@link #OFFLINE_IF_LAST}, then a rendezvous before commit: it signals {@code checked}
   * once it has written the entity's row and checked for a sibling in its status {@code UPDATE}, and waits for
   * {@code proceed}.
   */
  private static StoreDeleteHook<SqlConnection> offlineIfLastThenAwait(
      CompletableFuture<Void> checked, CompletableFuture<Void> proceed) {
    return (tx, node) ->
        OFFLINE_IF_LAST.onDelete(tx, node)
            .thenRun(() -> checked.complete(null))
            .thenCompose(v -> proceed.orTimeout(10, TimeUnit.SECONDS));
  }

  /** The entity's status matches its rows, read with causal reads on one member (see {@link #causalPool}). */
  private static void assertSettled(Pool member, String entityId, String status, List<String> nodeIds)
      throws Exception {
    assertCausalReads();
    assertEquals(nodeIds, nodesOf(member, entityId));
    assertEquals(
        status,
        await(
                member
                    .preparedQuery("SELECT status FROM " + WORKERS + " WHERE ephemeral_entity_id = ?")
                    .execute(Tuple.of(entityId)))
            .iterator()
            .next()
            .getString(0));
  }

  /**
   * Failures to enable causal reads on a {@link #causalPool} connection. A connect handler can't keep a connection
   * out of the pool, so they're recorded here, and fail the test at {@link #assertCausalReads()}.
   */
  private static final List<Throwable> causalReadFailures = new CopyOnWriteArrayList<>();

  /** Fails the test if any pooled connection runs without causal reads: its assertions depend on them. */
  private static void assertCausalReads() {
    if (!causalReadFailures.isEmpty()) {
      fail(
          "enabling causal reads failed on " + causalReadFailures.size() + " connection(s)",
          causalReadFailures.get(0));
    }
  }

  /**
   * A pool on one Galera member whose reads wait for the writes committed on the others: the test's choice, so its
   * setup and assertions are deterministic. Ephemra itself needs no causal reads. A connection on which they can't
   * be enabled fails the test (see {@link #assertCausalReads()}).
   */
  private static Pool causalPool(String host, String port) {
    MySQLConnectOptions options = connectOptions;
    if (options == null) {
      throw new IllegalStateException("not set up");
    }
    return MySQLBuilder.pool()
        .with(new PoolOptions().setMaxSize(4))
        .withConnectHandler(
            connection ->
                connection
                    .query("SET SESSION wsrep_sync_wait = 1")
                    .execute()
                    .onComplete(
                        ar -> {
                          if (ar.failed()) {
                            causalReadFailures.add(ar.cause());
                          }
                          // Hands the connection to the pool
                          connection.close();
                        }))
        .connectingTo(new MySQLConnectOptions(options).setHost(host).setPort(Integer.parseInt(port)))
        .using(vertx)
        .build();
  }

  private static List<String> nodesOf(String entityId) throws Exception {
    return nodesOf(pool, entityId);
  }

  private static List<String> nodesOf(Pool on, String entityId) throws Exception {
    List<String> nodeIds = new ArrayList<>();
    for (Row row :
        await(
            on.preparedQuery(
                    "SELECT ephemeral_node_id FROM ephemeral_node WHERE owner_entity_id = ? ORDER BY ephemeral_node_id")
                .execute(Tuple.of(entityId)))) {
      nodeIds.add(row.getString(0));
    }
    return nodeIds;
  }

  private static long membershipVersion(String entityId) throws Exception {
    return await(
            pool.preparedQuery("SELECT membership_version FROM " + WORKERS + " WHERE ephemeral_entity_id = ?")
                .execute(Tuple.of(entityId)))
        .iterator()
        .next()
        .getLong(0);
  }

  /** What the application does to create an entity: the base row, and its extension. */
  private static void createWorker(String entityId) throws Exception {
    await(pool.preparedQuery("INSERT INTO ephemeral_entity (ephemeral_entity_id) VALUES (?)").execute(Tuple.of(entityId)));
    await(
        pool.preparedQuery("INSERT INTO " + WORKERS + " (ephemeral_entity_id) VALUES (?)").execute(Tuple.of(entityId)));
  }

  /** What the application does to retire an entity. */
  private static void retireWorker(String entityId) throws Exception {
    await(pool.preparedQuery("DELETE FROM " + WORKERS + " WHERE ephemeral_entity_id = ?").execute(Tuple.of(entityId)));
    await(pool.preparedQuery("DELETE FROM ephemeral_entity WHERE ephemeral_entity_id = ?").execute(Tuple.of(entityId)));
  }

  private static List<String> entityIds() throws Exception {
    List<String> ids = new ArrayList<>();
    for (Row row : await(pool.query("SELECT ephemeral_entity_id FROM ephemeral_entity ORDER BY 1").execute())) {
      ids.add(row.getString(0));
    }
    return ids;
  }

  /** The workers, as {@code id: status, membership_version}. */
  private static List<String> workers() throws Exception {
    List<String> workers = new ArrayList<>();
    for (Row row :
        await(
            pool.query("SELECT ephemeral_entity_id, status, membership_version FROM " + WORKERS + " ORDER BY 1")
                .execute())) {
      workers.add(row.getString(0) + ": " + row.getString(1) + ", " + row.getLong(2));
    }
    return workers;
  }

  /** Writes the entity's row, so the transaction conflicts with every other membership change of the entity. */
  private static CompletableFuture<Void> bumpMembership(SqlConnection tx, String entityId) {
    return tx.preparedQuery(
            "UPDATE " + WORKERS + " SET membership_version = membership_version + 1 WHERE ephemeral_entity_id = ?")
        .execute(Tuple.of(entityId))
        .<Void>mapEmpty()
        .toCompletionStage()
        .toCompletableFuture();
  }

  // ---------------------------------------------------------------- helpers

  private static DeleteRequest request(EphemeralNodeRecord node, List<String> liveVoters, int quorum) {
    return new DeleteRequest(node, liveVoters, quorum, "B");
  }

  private static void deleteWithQuorum(String nodeId, long version, String marker) throws Exception {
    insertVoters(marker);
    await(upsertMarks(store, List.of(new NodeMark(nodeId, marker, version, 5000, T0))));
    EphemeralNodeRecord node = record(nodeId);
    assertTrue(await(store.delete(new DeleteRequest(node, List.of(marker), 1, marker), StoreDeleteHook.none())));
  }

  /** Upserts the marks one by one, as the sweep does; completes with whether each was written. */
  private static CompletableFuture<List<Boolean>> upsertMarks(MySqlEphemraStore groupStore, List<NodeMark> marks) {
    CompletableFuture<List<Boolean>> written = CompletableFuture.completedFuture(new ArrayList<>());
    for (NodeMark mark : marks) {
      written =
          written.thenCompose(
              results ->
                  groupStore
                      .upsertMark(mark)
                      .thenApply(
                          result -> {
                            results.add(result);
                            return results;
                          }));
    }
    return written;
  }

  /** The documented delete hook for claims: releases the deleted instance's claims. */
  private static final StoreDeleteHook<SqlConnection> IT_RELEASE_CLAIMS =
      (tx, node) ->
          tx.preparedQuery("UPDATE " + CLAIMS + " SET owner_node_id = NULL WHERE owner_node_id = ?")
              .execute(Tuple.of(node.nodeId()))
              .<Void>mapEmpty()
              .toCompletionStage()
              .toCompletableFuture();

  /** The documented acquisition: fence the instance, then claim the resource if it's free. */
  private static CompletableFuture<Boolean> acquire(SqlConnection tx, String nodeId, String resourceId) {
    return store
        .fence(tx, nodeId)
        .thenCompose(
            fenced -> {
              if (fenced) {
                return tx.preparedQuery(
                        "UPDATE " + CLAIMS + " SET owner_node_id = ?, generation = generation + 1 "
                            + "WHERE resource_id = ? AND owner_node_id IS NULL")
                    .execute(Tuple.of(nodeId, resourceId))
                    .map(rows -> rows.rowCount() == 1)
                    .toCompletionStage()
                    .toCompletableFuture();
              } else {
                return CompletableFuture.completedFuture(false);
              }
            });
  }

  private static <T> Future<T> vertxFuture(CompletableFuture<T> future) {
    return Future.fromCompletionStage(future, Vertx.currentContext());
  }

  /** The claims, as {@code resource: owner, generation}. */
  private static List<String> claims() throws Exception {
    return claims(pool);
  }

  private static List<String> claims(Pool member) throws Exception {
    List<String> claims = new ArrayList<>();
    for (Row row :
        await(member.query("SELECT resource_id, owner_node_id, generation FROM " + CLAIMS + " ORDER BY 1").execute())) {
      claims.add(row.getString(0) + ": " + row.getString(1) + ", " + row.getLong(2));
    }
    return claims;
  }

  /** Voting nodes, to be markers: a mark exists only while both its nodes do. */
  private static void insertVoters(String... nodeIds) throws Exception {
    for (String nodeId : nodeIds) {
      await(store.insertNode(inserted(nodeId, "V", true), T0, StoreInsertHook.none()));
    }
  }

  /** The marks, as {@code marked/marker}, sorted. */
  private static List<String> markIds() throws Exception {
    return await(store.readEphemeralNodesSnapshot()).marks().stream()
        .map(m -> m.markedNodeId() + "/" + m.markerNodeId())
        .sorted()
        .toList();
  }

  /** EPH-12: each instance is stored with its owner's config, and read back with its group policy. */
  @Test
  void aNodesConfigIsStoredAndReadBack() throws Exception {
    EphemraConfig custom =
        EphemraConfig.builder()
            .heartbeatInterval(Duration.ofMillis(1500))
            .expiryThreshold(Duration.ofSeconds(20))
            .minQuorum(3)
            .wrapUpTimeoutPolicy(WrapUpTimeoutPolicy.CONTINUE)
            .deleteHookVersion("claims-v2")
            .build();
    await(store.insertNode(new InsertedNode("n1", "A", false, custom), T0, StoreInsertHook.none()));
    assertEquals(custom, record("n1").config());
    // EPH-30: voters judge it by the group policy in it
    assertEquals(StoredPolicy.known(custom.policy()), record("n1").policy());

    // One the store can't read, e.g. written by an incompatible version, is null; it doesn't fail the read
    sql("UPDATE ephemeral_node SET config = 'not json' WHERE ephemeral_node_id = 'n1'");
    assertNull(record("n1").config());
    assertEquals(StoredPolicy.Status.MALFORMED, record("n1").policy().status());
    // A NULL config reports a missing policy, distinct from malformed JSON.
    sql("UPDATE ephemeral_node SET config = NULL WHERE ephemeral_node_id = 'n1'");
    assertNull(record("n1").config());
    assertEquals(StoredPolicy.missing(), record("n1").policy());
  }

  /**
   * Ids match exactly, as in Java, whatever the database's default collation: case, accents, Unicode normalization
   * and characters outside the BMP all tell ids apart. The test database's default is typically accent- and
   * case-insensitive, so this fails without the schema's per-column utf8mb4_bin.
   */
  @Test
  void idsMatchExactlyAsInJava() throws Exception {
    // Every pair differs only in a way an _ai_ci collation ignores, or that normalization would merge
    List<String> owners =
        List.of("E", "e", "\u00e9", "e\u0301", "\u00df", "ss", "a\uD83D\uDE00", "a\uD83D\uDE01", "\u00c5", "\u212b");
    for (String owner : owners) {
      await(
          pool.preparedQuery("INSERT INTO ephemeral_entity (ephemeral_entity_id) VALUES (?)")
              .execute(Tuple.of(owner)));
      await(store.insertNode(inserted("node-" + owner, owner, false), T0, StoreInsertHook.none()));
    }
    for (String owner : owners) {
      assertEquals(List.of("node-" + owner), nodesOf(owner), owner);
      // Read back exactly as written
      assertEquals(owner, record("node-" + owner).ownerEntityId());
    }
    assertEquals(owners.size(), one("SELECT COUNT(*) FROM ephemeral_entity").getLong(0));

    // Node ids differing in case are two instances: a heartbeat, a fence and a delete touch only their own
    await(store.insertNode(inserted("n", "E", false), T0, StoreInsertHook.none()));
    await(store.insertNode(inserted("N", "E", false), T0, StoreInsertHook.none()));
    assertTrue(await(store.heartbeat("N", T0)));
    assertEquals(0, record("n").heartbeatVersion());
    assertEquals(1, record("N").heartbeatVersion());
    deleteWithQuorum("n", 0, "B");
    assertTrue(await(pool.<Boolean>withTransaction(tx -> vertxFuture(store.fence(tx, "N")))));
    assertFalse(await(pool.<Boolean>withTransaction(tx -> vertxFuture(store.fence(tx, "n")))));
    assertEquals(1, record("N").heartbeatVersion());

    // utf8mb4_bin still pads: a trailing space matches, which is why Ephemra rejects ids ending in one
    assertEquals(List.of("N", "node-E"), nodesOf("E "));
  }

  /**
   * EPH-36: on a database whose default character set isn't Unicode, the tables Ephemra creates still store ids and
   * configs exactly: Unicode owner ids in their utf8mb4 columns, and the config, with its ASCII delete hook versions,
   * in a utf8mb4 one. Creates a table group with the database's default set to latin1, then restores it.
   */
  @Test
  void aNonUnicodeDatabaseDefaultStillStoresVersionsExactly() throws Exception {
    MySqlTables latin1 = MySqlTables.withPrefix("l1_");
    Row schema =
        one(
            "SELECT SCHEMA_NAME, DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA "
                + "WHERE SCHEMA_NAME = DATABASE()");
    String database = "`" + schema.getString(0).replace("`", "``") + "`";
    for (String table : List.of(latin1.mark(), latin1.node(), latin1.entity())) {
      sql("DROP TABLE IF EXISTS " + table);
    }
    sql("ALTER DATABASE " + database + " CHARACTER SET latin1 COLLATE latin1_swedish_ci");
    try {
      applySchema(latin1);
    } finally {
      sql(
          "ALTER DATABASE " + database + " CHARACTER SET " + schema.getString(1) + " COLLATE "
              + schema.getString(2));
    }
    try {
      MySqlEphemraStore latin1Store = new MySqlEphemraStore(pool, latin1);
      List<String> versions = List.of("claims-v2", "A.b_c-9", "");
      for (String version : versions) {
        EphemraConfig config =
            EphemraConfig.builder()
                .deleteHookVersion(version)
                .acceptsDeleteHookVersions(Set.of("claims-v1", "x".repeat(64)))
                .build();
        String nodeId = "node-" + versions.indexOf(version);
        await(
            latin1Store.insertNode(
                new InsertedNode(nodeId, "owner-\u0416", false, config), T0, StoreInsertHook.none()));
        EphemeralNodeRecord stored =
            await(latin1Store.readEphemeralNodesSnapshot()).records().stream()
                .filter(n -> n.nodeId().equals(nodeId))
                .findFirst()
                .orElseThrow();
        assertEquals("owner-\u0416", stored.ownerEntityId());
        assertEquals(config, stored.config(), version);
        // The policy voters judge it by requires exactly this version
        assertEquals(StoredPolicy.known(config.policy()), stored.policy(), version);
      }
      List<String> columns = new ArrayList<>();
      for (Row row :
          await(
              pool.query(
                      "SELECT TABLE_NAME, COLUMN_NAME, CHARACTER_SET_NAME FROM information_schema.COLUMNS "
                          + "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME LIKE 'l1\\_%' "
                          + "AND CHARACTER_SET_NAME IS NOT NULL ORDER BY TABLE_NAME, COLUMN_NAME")
                  .execute())) {
        columns.add(row.getString(0) + "." + row.getString(1) + " " + row.getString(2));
      }
      assertEquals(
          List.of(
              "l1_ephemeral_entity.ephemeral_entity_id utf8mb4",
              "l1_ephemeral_node.config utf8mb4",
              "l1_ephemeral_node.ephemeral_node_id utf8mb4",
              "l1_ephemeral_node.owner_entity_id utf8mb4",
              "l1_ephemeral_node_mark.marked_node_id utf8mb4",
              "l1_ephemeral_node_mark.marker_node_id utf8mb4"),
          columns);
    } finally {
      for (String table : List.of(latin1.mark(), latin1.node(), latin1.entity())) {
        sql("DROP TABLE IF EXISTS " + table);
      }
    }
  }

  /** Every id column, in Ephemra's tables, is utf8mb4_bin: a readiness check an operator can run too. */
  @Test
  void everyIdColumnIsBinaryCollated() throws Exception {
    List<String> columns = new ArrayList<>();
    for (Row row :
        await(
            pool.query(
                    "SELECT TABLE_NAME, COLUMN_NAME, CHARACTER_SET_NAME, COLLATION_NAME "
                        + "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN "
                        + "('ephemeral_entity', 'ephemeral_node', 'ephemeral_node_mark') "
                        + "AND COLUMN_NAME LIKE '%_id' ORDER BY TABLE_NAME, COLUMN_NAME")
                .execute())) {
      columns.add(row.getString(0) + "." + row.getString(1) + " " + row.getString(2) + " " + row.getString(3));
    }
    assertEquals(
        List.of(
            "ephemeral_entity.ephemeral_entity_id utf8mb4 utf8mb4_bin",
            "ephemeral_node.ephemeral_node_id utf8mb4 utf8mb4_bin",
            "ephemeral_node.owner_entity_id utf8mb4 utf8mb4_bin",
            "ephemeral_node_mark.marked_node_id utf8mb4 utf8mb4_bin",
            "ephemeral_node_mark.marker_node_id utf8mb4 utf8mb4_bin"),
        columns);
  }

  /** A new instance, with the default config. */
  private static InsertedNode inserted(String nodeId, String ownerEntityId, boolean voting) {
    return new InsertedNode(nodeId, ownerEntityId, voting, EphemraConfig.DEFAULTS);
  }

  private static EphemeralNodeRecord record(String nodeId) throws Exception {
    return await(store.readEphemeralNodesSnapshot()).records().stream()
        .filter(n -> n.nodeId().equals(nodeId))
        .findFirst()
        .orElseThrow();
  }

  /**
   * The documented delete hook pattern: the entity may still have another node. Checked in the {@code UPDATE}, a
   * locking read, so after {@link #bumpMembership} it sees every membership change committed before.
   */
  private static CompletableFuture<Void> setStatusIfNoOtherNode(
      SqlConnection tx, String entityId, String deletedNodeId, String status) {
    return tx.preparedQuery(
            "UPDATE " + WORKERS + " SET status = ? WHERE ephemeral_entity_id = ? AND NOT EXISTS "
                + "(SELECT 1 FROM ephemeral_node WHERE owner_entity_id = ? AND ephemeral_node_id <> ?)")
        .execute(Tuple.of(status, entityId, entityId, deletedNodeId))
        .<Void>mapEmpty()
        .toCompletionStage()
        .toCompletableFuture();
  }

  /** The node ids referenced from the references table, sorted. */
  private static List<String> references() throws Exception {
    List<String> nodeIds = new ArrayList<>();
    for (Row row : await(pool.query("SELECT node_id FROM " + REFERENCES + " ORDER BY node_id").execute())) {
      nodeIds.add(row.getString(0));
    }
    return nodeIds;
  }

  private static CompletableFuture<Void> deleteReferences(SqlConnection tx, String nodeId) {
    return tx.preparedQuery("DELETE FROM " + REFERENCES + " WHERE node_id = ?")
        .execute(Tuple.of(nodeId))
        .<Void>mapEmpty()
        .toCompletionStage()
        .toCompletableFuture();
  }

  private static CompletableFuture<Void> setStatus(SqlConnection tx, String entityId, String status) {
    return tx.preparedQuery("UPDATE " + WORKERS + " SET status = ? WHERE ephemeral_entity_id = ?")
        .execute(Tuple.of(status, entityId))
        .<Void>mapEmpty()
        .toCompletionStage()
        .toCompletableFuture();
  }

  private static String nodeStatus(String nodeId) throws Exception {
    return nodeStatus(MySqlTables.DEFAULT, nodeId);
  }

  private static String nodeStatus(MySqlTables tables, String nodeId) throws Exception {
    RowSet<Row> rows =
        await(
            pool.preparedQuery(
                    tables.render("SELECT 1 FROM {node} WHERE ephemeral_node_id = ?"))
                .execute(Tuple.of(nodeId)));
    return rows.size() == 0 ? "DELETED" : "ACTIVE";
  }

  @Nullable
  private static String entityStatus(String entityId) throws Exception {
    return await(
            pool.preparedQuery("SELECT status FROM " + WORKERS + " WHERE ephemeral_entity_id = ?")
                .execute(Tuple.of(entityId)))
        .iterator()
        .next()
        .getString(0);
  }

  private static Row one(String query) throws Exception {
    return await(pool.query(query).execute()).iterator().next();
  }

  private static void sql(String query) throws Exception {
    await(pool.query(query).execute());
  }

  private static void applySchema(MySqlTables tables) throws Exception {
    for (String statement : tables.createStatements()) {
      sql(statement);
    }
  }

  private static <T> T await(Future<T> future) throws Exception {
    return await(future.toCompletionStage().toCompletableFuture());
  }

  private static <T> T await(CompletableFuture<T> future) throws Exception {
    return future.get(30, TimeUnit.SECONDS);
  }

  private static String env(String name, String defaultValue) {
    String value = System.getenv(name);
    return value != null ? value : defaultValue;
  }
}
