package com.flower.ephemra.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flower.engine.Flower;
import com.flower.ephemra.Anomaly;
import com.flower.ephemra.DeleteHook;
import com.flower.ephemra.EphemeralNode;
import com.flower.ephemra.Ephemra;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.EphemraFlowerTest;
import com.flower.ephemra.ExpiredNode;
import com.flower.ephemra.ExpiryHook;
import com.flower.ephemra.LossHook;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.ExpireRequest;
import com.flower.ephemra.store.NodeMark;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Integration test against a real MySQL, MariaDB or Galera database. Applies
 * {@code ephemra-schema.sql} itself, adds a table referencing ephemeral nodes, and wipes the tables before each
 * test, so point it at a scratch database.
 *
 * <p>Configure with env vars EPHEMRA_MYSQL_HOST (required, else the test is skipped), EPHEMRA_MYSQL_PORT,
 * EPHEMRA_MYSQL_DATABASE, EPHEMRA_MYSQL_USER, EPHEMRA_MYSQL_PASSWORD.
 */
public class MySqlEphemraStoreIT {
  private static final Instant T0 = Instant.parse("2026-01-01T00:00:00.123456Z");
  /** Fast, but loose enough that a cold JVM and a real database don't miss loss deadlines. */
  private static final EphemraConfig END_TO_END =
      EphemraConfig.builder()
          .heartbeatInterval(Duration.ofMillis(100))
          .expiryThreshold(Duration.ofSeconds(2))
          .tickInterval(Duration.ofMillis(100))
          .safetyMargin(Duration.ofMillis(500))
          .tombstoneGrace(Duration.ofMillis(500))
          .build();

  private static Vertx vertx;
  private static Pool pool;
  private static MySqlEphemraStore store;
  /** A second, independent group of ephemeral nodes in the same database. */
  private static final MySqlTables GROUP2 = MySqlTables.withPrefix("ephemra_it_g2_");
  private static MySqlEphemraStore store2;
  /** An application table referencing ephemeral nodes, with a foreign key that blocks deleting them. */
  private static final String REFERENCES = "ephemra_it_node_ref";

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
    pool =
        MySQLBuilder.pool()
            .with(new PoolOptions().setMaxSize(8))
            .connectingTo(options)
            .using(vertx)
            .build();
    store = new MySqlEphemraStore(pool);
    store2 = new MySqlEphemraStore(pool, GROUP2);
    // Twice: the schema must be re-runnable
    applySchema(MySqlTables.DEFAULT);
    applySchema(MySqlTables.DEFAULT);
    applySchema(GROUP2);
    sql(
        "CREATE TABLE IF NOT EXISTS "
            + REFERENCES
            + " (ref_id VARCHAR(64) NOT NULL PRIMARY KEY, node_id VARCHAR(64) NOT NULL, "
            + "FOREIGN KEY (node_id) REFERENCES ephemeral_node (ephemeral_node_id)) ENGINE = InnoDB");
  }

  @AfterAll
  static void tearDown() throws Exception {
    if (vertx != null) {
      for (String table : List.of(REFERENCES, GROUP2.mark(), GROUP2.node(), GROUP2.entity())) {
        sql("DROP TABLE IF EXISTS " + table);
      }
      await(pool.close());
      await(vertx.close());
    }
  }

  @BeforeEach
  void wipe() throws Exception {
    sql("DELETE FROM " + REFERENCES);
    for (MySqlTables tables : List.of(MySqlTables.DEFAULT, GROUP2)) {
      for (String table : List.of(tables.mark(), tables.node(), tables.entity())) {
        sql("DELETE FROM " + table);
      }
    }
  }

  @Test
  void nodeLifecycleAndHeartbeat() throws Exception {
    await(store.ensureEntity("A"));
    await(store.ensureEntity("A"));
    assertEquals(1L, one("SELECT COUNT(*) FROM ephemeral_entity").getLong(0));

    await(store.insertNode("n1", "A", false, T0));
    await(store.insertNode("h1", "A", true, T0));
    assertThrows(ExecutionException.class, () -> await(store.insertNode("n1", "A", false, T0)));

    List<EphemeralNodeRecord> nodes = await(store.readEphemeralNodeRecords());
    assertEquals(2, nodes.size());
    EphemeralNodeRecord n1 = nodes.stream().filter(n -> n.nodeId().equals("n1")).findFirst().orElseThrow();
    assertEquals(new EphemeralNodeRecord("n1", "A", false, 0, Instant.parse("2026-01-01T00:00:00.123Z")), n1);
    assertTrue(nodes.stream().anyMatch(EphemeralNodeRecord::voting));

    assertTrue(await(store.heartbeat("n1", T0.plusSeconds(1))));
    assertTrue(await(store.heartbeat("n1", T0.plusSeconds(2))));
    n1 = active("n1");
    assertEquals(2, n1.heartbeatVersion());
    assertEquals(Instant.parse("2026-01-01T00:00:02.123Z"), n1.lastHeartbeatAt());

    assertFalse(await(store.heartbeat("missing", T0)));
    expireWithQuorum("n1", 2, "B");
    assertFalse(await(store.heartbeat("n1", T0.plusSeconds(3))), "an EXPIRED node can't be revived");
    assertEquals(2L, one("SELECT heartbeat_version FROM ephemeral_node WHERE ephemeral_node_id = 'n1'").getLong(0));
  }

  @Test
  void marksAreUpsertedPerMarker() throws Exception {
    await(store.insertNode("n1", "A", false, T0));
    await(store.upsertMarks(List.of()));
    await(
        store.upsertMarks(
            List.of(
                new NodeMark("n1", "B", 0, 5000, T0.plusSeconds(5)),
                new NodeMark("n1", "C", 0, 6000, T0.plusSeconds(6)))));
    await(store.upsertMarks(List.of(new NodeMark("n1", "B", 3, 7000, T0.plusSeconds(9)))));

    List<NodeMark> marks = await(store.readMarks());
    assertEquals(2, marks.size());
    assertTrue(marks.contains(new NodeMark("n1", "B", 3, 7000, Instant.parse("2026-01-01T00:00:09.123Z"))));
    assertTrue(marks.contains(new NodeMark("n1", "C", 0, 6000, Instant.parse("2026-01-01T00:00:06.123Z"))));
  }

  @Test
  void expireRequiresActiveVersionAndQuorumAndRunsHookInTransaction() throws Exception {
    await(store.ensureEntity("A"));
    await(store.insertNode("n1", "A", false, T0));
    await(store.upsertMarks(List.of(new NodeMark("n1", "B", 0, 5000, T0))));
    EphemeralNodeRecord node = active("n1");
    List<ExpiredNode> hooked = new CopyOnWriteArrayList<>();
    ExpiryHook<SqlConnection> hook =
        (tx, expired) -> {
          hooked.add(expired);
          return setStatus(tx, expired.ownerEntityId(), "OFFLINE");
        };

    // Quorum 2 of {B, C}, only B marked
    assertFalse(await(store.expire(request(node, List.of("B", "C"), 2), hook)));
    // C's mark is at an older version
    await(store.upsertMarks(List.of(new NodeMark("n1", "C", 7, 5000, T0))));
    assertFalse(await(store.expire(request(node, List.of("B", "C"), 2), hook)));
    // Marks from voters outside the live set don't count
    await(store.upsertMarks(List.of(new NodeMark("n1", "C", 0, 5000, T0))));
    assertFalse(await(store.expire(request(node, List.of("B", "D"), 2), hook)));
    // The node heartbeated since it was read
    await(store.heartbeat("n1", T0));
    assertFalse(await(store.expire(request(node, List.of("B", "C"), 2), hook)));
    assertTrue(hooked.isEmpty());
    assertEquals("ACTIVE", nodeStatus("n1"));

    node = active("n1");
    await(
        store.upsertMarks(
            List.of(new NodeMark("n1", "B", 1, 5000, T0), new NodeMark("n1", "C", 1, 5000, T0))));
    assertTrue(await(store.expire(request(node, List.of("B", "C"), 2), hook)));
    assertFalse(await(store.expire(request(node, List.of("B", "C"), 2), hook)), "only once");

    assertEquals(1, hooked.size());
    assertEquals(new ExpiredNode("n1", "A", false, 1, T0, "B"), hooked.get(0));
    Row row = one("SELECT status, expired_at, expired_by FROM ephemeral_node WHERE ephemeral_node_id = 'n1'");
    assertEquals("EXPIRED", row.getString("status"));
    assertEquals(MySqlEphemraStore.toDb(T0), row.getLocalDateTime("expired_at"));
    assertEquals("B", row.getString("expired_by"));
    assertEquals("OFFLINE", entityStatus("A"));
    assertTrue(await(store.readEphemeralNodeRecords()).isEmpty());
  }

  @Test
  void failedHookRollsBackTheTransition() throws Exception {
    await(store.ensureEntity("A"));
    await(store.insertNode("n1", "A", false, T0));
    await(store.upsertMarks(List.of(new NodeMark("n1", "B", 0, 5000, T0))));
    EphemeralNodeRecord node = active("n1");

    ExpiryHook<SqlConnection> failing =
        (tx, expired) ->
            setStatus(tx, expired.ownerEntityId(), "OFFLINE")
                .thenCompose(v -> CompletableFuture.failedFuture(new RuntimeException("hook failed")));
    assertThrows(ExecutionException.class, () -> await(store.expire(request(node, List.of("B"), 1), failing)));
    ExpiryHook<SqlConnection> throwing =
        (tx, expired) -> {
          throw new IllegalStateException("hook threw");
        };
    assertThrows(ExecutionException.class, () -> await(store.expire(request(node, List.of("B"), 1), throwing)));

    assertEquals("ACTIVE", nodeStatus("n1"));
    assertNull(entityStatus("A"));
    assertTrue(await(store.expire(request(node, List.of("B"), 1), ExpiryHook.none())));
  }

  @Test
  void concurrentExpiresHaveExactlyOneWinner() throws Exception {
    await(store.insertNode("n1", "A", false, T0));
    await(
        store.upsertMarks(
            List.of(new NodeMark("n1", "B", 0, 5000, T0), new NodeMark("n1", "C", 0, 5000, T0))));
    EphemeralNodeRecord node = active("n1");
    AtomicInteger hookRuns = new AtomicInteger();
    // Holds the row lock for a while, so the other transaction has to wait for it
    ExpiryHook<SqlConnection> slow =
        (tx, expired) -> {
          hookRuns.incrementAndGet();
          Promise<Void> done = Promise.promise();
          vertx.setTimer(300, id -> done.complete());
          return done.future().toCompletionStage().toCompletableFuture();
        };

    List<CompletableFuture<Boolean>> results = new CopyOnWriteArrayList<>();
    for (String voter : List.of("B", "C", "B", "C")) {
      results.add(store.expire(new ExpireRequest(node, List.of("B", "C"), 2, voter, T0), slow));
    }
    int winners = 0;
    for (CompletableFuture<Boolean> result : results) {
      if (await(result)) {
        winners++;
      }
    }
    assertEquals(1, winners);
    assertEquals(1, hookRuns.get());
    assertEquals("EXPIRED", nodeStatus("n1"));
  }

  @Test
  void deleteExpiredRespectsGraceAndLimitAndRemovesMarks() throws Exception {
    for (String id : List.of("e1", "e2", "e3", "a1")) {
      await(store.insertNode(id, "A", false, T0));
      await(store.upsertMarks(List.of(new NodeMark(id, "B", 0, 5000, T0))));
    }
    expireWithQuorum("e1", 0, "B", T0);
    expireWithQuorum("e2", 0, "B", T0.plusSeconds(1));
    expireWithQuorum("e3", 0, "B", T0.plusSeconds(60));

    assertEquals(1, await(store.deleteExpired(T0.plusSeconds(30), 1, DeleteHook.none())));
    assertEquals("DELETED", nodeStatus("e1"));
    assertEquals(1, await(store.deleteExpired(T0.plusSeconds(30), 10, DeleteHook.none())));
    assertEquals("DELETED", nodeStatus("e2"));
    assertEquals(0, await(store.deleteExpired(T0.plusSeconds(30), 10, DeleteHook.none())));
    assertEquals("EXPIRED", nodeStatus("e3"));
    assertEquals("ACTIVE", nodeStatus("a1"));
    assertEquals(
        List.of("a1", "e3"),
        await(store.readMarks()).stream().map(NodeMark::markedNodeId).sorted().toList());
  }

  @Test
  void deleteHookRunsInTheDeleteTransactionBeforeTheNodeIsDeleted() throws Exception {
    await(store.insertNode("e1", "A", true, T0));
    await(store.insertNode("e2", "A", false, T0));
    expireWithQuorum("e1", 0, "B", T0);
    expireWithQuorum("e2", 0, "B", T0.plusSeconds(1));
    sql("INSERT INTO " + REFERENCES + " (ref_id, node_id) VALUES ('r1', 'e1'), ('r2', 'e2')");

    // The foreign key keeps nodes that are still referenced
    assertThrows(
        ExecutionException.class, () -> await(store.deleteExpired(T0.plusSeconds(30), 10, DeleteHook.none())));
    // A failed hook rolls back the whole batch, the hook's own writes included
    DeleteHook<SqlConnection> failing =
        (tx, node) ->
            deleteReferences(tx, node.nodeId())
                .thenCompose(v -> CompletableFuture.failedFuture(new RuntimeException("hook failed")));
    assertThrows(ExecutionException.class, () -> await(store.deleteExpired(T0.plusSeconds(30), 10, failing)));
    assertEquals(2L, one("SELECT COUNT(*) FROM " + REFERENCES).getLong(0));
    assertEquals("EXPIRED", nodeStatus("e1"));
    assertEquals("EXPIRED", nodeStatus("e2"));

    List<ExpiredNode> hooked = new CopyOnWriteArrayList<>();
    DeleteHook<SqlConnection> hook =
        (tx, node) -> {
          hooked.add(node);
          return deleteReferences(tx, node.nodeId());
        };
    assertEquals(2, await(store.deleteExpired(T0.plusSeconds(30), 10, hook)));
    Instant expiredAt = T0.truncatedTo(ChronoUnit.MILLIS);
    assertEquals(
        List.of(
            new ExpiredNode("e1", "A", true, 0, expiredAt, "B"),
            new ExpiredNode("e2", "A", false, 0, expiredAt.plusSeconds(1), "B")),
        hooked);
    assertEquals("DELETED", nodeStatus("e1"));
    assertEquals("DELETED", nodeStatus("e2"));
    assertEquals(0L, one("SELECT COUNT(*) FROM " + REFERENCES).getLong(0));
  }

  @Test
  void concurrentDeletesRunEachDeleteHookOnce() throws Exception {
    List<String> ids = List.of("e1", "e2", "e3");
    for (String id : ids) {
      await(store.insertNode(id, "A", false, T0));
      expireWithQuorum(id, 0, "B", T0);
    }
    List<String> hooked = new CopyOnWriteArrayList<>();
    // Holds the row locks for a while, so the other transactions have to wait for them
    DeleteHook<SqlConnection> slow =
        (tx, node) -> {
          hooked.add(node.nodeId());
          Promise<Void> done = Promise.promise();
          vertx.setTimer(100, id -> done.complete());
          return done.future().toCompletionStage().toCompletableFuture();
        };

    List<CompletableFuture<Integer>> results = new CopyOnWriteArrayList<>();
    for (int i = 0; i < 4; i++) {
      results.add(store.deleteExpired(T0.plusSeconds(30), 10, slow));
    }
    int deleted = 0;
    for (CompletableFuture<Integer> result : results) {
      deleted += await(result);
    }
    assertEquals(3, deleted);
    assertEquals(ids, hooked.stream().sorted().toList());
  }

  @Test
  void lossHookRunsInATransactionOfItsOwn() throws Exception {
    await(store.ensureEntity("A"));
    LostNode lost = new LostNode("n1", "A", false, LossReason.ABANDON);
    List<LostNode> hooked = new CopyOnWriteArrayList<>();
    LossHook<SqlConnection> hook =
        (tx, node) -> {
          hooked.add(node);
          return setStatus(tx, node.ownerEntityId(), "LOST");
        };
    await(store.runLossHook(lost, hook));
    assertEquals(List.of(lost), hooked);
    assertEquals("LOST", entityStatus("A"));

    LossHook<SqlConnection> failing =
        (tx, node) ->
            setStatus(tx, node.ownerEntityId(), "ROLLED BACK")
                .thenCompose(v -> CompletableFuture.failedFuture(new RuntimeException("hook failed")));
    assertThrows(ExecutionException.class, () -> await(store.runLossHook(lost, failing)));
    LossHook<SqlConnection> throwing =
        (tx, node) -> {
          throw new IllegalStateException("hook threw");
        };
    assertThrows(ExecutionException.class, () -> await(store.runLossHook(lost, throwing)));
    assertEquals("LOST", entityStatus("A"));
  }

  @Test
  void deleteStaleMarksKeepsOnlyMarksAtTheCurrentVersion() throws Exception {
    await(store.insertNode("n1", "A", false, T0));
    await(store.insertNode("n2", "A", false, T0));
    await(
        store.upsertMarks(
            List.of(
                new NodeMark("n1", "B", 0, 5000, T0),
                new NodeMark("n2", "B", 0, 5000, T0),
                new NodeMark("gone", "B", 0, 5000, T0))));
    await(store.heartbeat("n2", T0));

    assertEquals(2, await(store.deleteStaleMarks()));
    assertEquals(List.of(new NodeMark("n1", "B", 0, 5000, Instant.parse("2026-01-01T00:00:00.123Z"))),
        await(store.readMarks()));
  }

  @Test
  void causalReadsConnectHandlerWorks() throws Exception {
    MySQLConnectOptions options =
        new MySQLConnectOptions()
            .setHost(System.getenv("EPHEMRA_MYSQL_HOST"))
            .setPort(Integer.parseInt(env("EPHEMRA_MYSQL_PORT", "3306")))
            .setDatabase(env("EPHEMRA_MYSQL_DATABASE", "ephemra"))
            .setUser(env("EPHEMRA_MYSQL_USER", "ephemra"))
            .setPassword(env("EPHEMRA_MYSQL_PASSWORD", "ephemra"));
    Pool galeraPool =
        MySQLBuilder.pool()
            .with(new PoolOptions().setMaxSize(1))
            .withConnectHandler(MySqlEphemraStore::enableCausalReads)
            .connectingTo(options)
            .using(vertx)
            .build();
    try {
      RowSet<Row> rows = await(galeraPool.query("SELECT @@SESSION.wsrep_sync_wait").execute());
      assertEquals(1L, rows.iterator().next().getLong(0));
    } finally {
      await(galeraPool.close());
    }
  }

  @Test
  void votersExpireClosedNodesEndToEnd() throws Exception {
    List<ExpiredNode> expired = new CopyOnWriteArrayList<>();
    List<Anomaly> anomalies = new CopyOnWriteArrayList<>();
    List<EphemeralNode> nodes = new CopyOnWriteArrayList<>();
    Flower flower = new Flower(2);
    Ephemra.registerFlows(flower);
    flower.initialize();
    try {
      runEndToEnd(flower, nodes, expired, anomalies);
    } finally {
      // Leftover nodes would keep running and interfere with other tests
      for (EphemeralNode node : nodes) {
        node.close().get(10, TimeUnit.SECONDS);
      }
      flower.shutdownScheduler();
    }
  }

  private void runEndToEnd(
      Flower flower, List<EphemeralNode> nodes, List<ExpiredNode> expired, List<Anomaly> anomalies)
      throws Exception {
    for (String entityId : List.of("A", "B", "C")) {
      nodes.add(
          Ephemra.node(flower, store, entityId)
              .voting(true)
              .config(END_TO_END)
              .expiryHook(
                  (tx, node) -> {
                    expired.add(node);
                    return setStatusIfNoActiveNode(tx, node.ownerEntityId(), "OFFLINE");
                  })
              .deleteHook((tx, node) -> deleteReferences(tx, node.nodeId()))
              .onAnomaly(anomalies::add)
              .start());
    }
    nodes.add(Ephemra.node(flower, store, "C").config(END_TO_END).start());
    for (EphemeralNode node : nodes) {
      node.established().get(10, TimeUnit.SECONDS);
    }
    String cVoter = nodes.get(2).currentNodeId();
    String cNode = nodes.get(3).currentNodeId();
    // Referenced rows are deleted only once their references are, by the voters' delete hook
    sql("INSERT INTO " + REFERENCES + " (ref_id, node_id) VALUES ('c-voter', '" + cVoter + "'), "
        + "('c-node', '" + cNode + "')");

    Thread.sleep(3000);
    assertEquals("ACTIVE", nodeStatus(cNode));
    assertEquals(3L, one("SELECT COUNT(*) FROM ephemeral_node WHERE voting AND status = 'ACTIVE'").getLong(0));
    assertTrue(expired.isEmpty());

    // Closing one of C's nodes doesn't make C offline: it still has another ACTIVE node
    nodes.get(3).close().get(10, TimeUnit.SECONDS);
    waitForStatus(MySqlTables.DEFAULT, cNode, "DELETED");
    assertNull(entityStatus("C"));

    nodes.get(2).close().get(10, TimeUnit.SECONDS);
    waitForStatus(MySqlTables.DEFAULT, cVoter, "DELETED");

    assertEquals(2, expired.size(), expired.toString());
    assertTrue(expired.stream().allMatch(n -> n.ownerEntityId().equals("C")));
    assertEquals("OFFLINE", entityStatus("C"));
    assertNull(entityStatus("A"));
    assertEquals(2L, one("SELECT COUNT(*) FROM ephemeral_node WHERE status = 'ACTIVE'").getLong(0));
    assertEquals(0L, one("SELECT COUNT(*) FROM " + REFERENCES).getLong(0));
    assertTrue(anomalies.isEmpty(), anomalies.toString());
  }

  @Test
  void groupsInOneDatabaseAreIsolated() throws Exception {
    assertEquals(GROUP2, store2.tables());
    // The same ids in both groups don't collide
    for (MySqlEphemraStore s : List.of(store, store2)) {
      await(s.ensureEntity("A"));
      await(s.insertNode("n1", "A", false, T0));
    }
    await(store2.heartbeat("n1", T0));
    await(store2.upsertMarks(List.of(new NodeMark("n1", "B", 1, 5000, T0))));

    assertEquals(0, active("n1").heartbeatVersion());
    assertEquals(1, await(store2.readEphemeralNodeRecords()).get(0).heartbeatVersion());
    assertTrue(await(store.readMarks()).isEmpty());
    // Group 1's housekeeping leaves group 2's marks alone
    assertEquals(0, await(store.deleteStaleMarks()));
    assertEquals(1, await(store2.readMarks()).size());

    EphemeralNodeRecord n1InGroup2 = await(store2.readEphemeralNodeRecords()).get(0);
    assertTrue(
        await(store2.expire(new ExpireRequest(n1InGroup2, List.of("B"), 1, "B", T0), ExpiryHook.none())));
    assertEquals("EXPIRED", nodeStatus(GROUP2, "n1"));
    assertEquals("ACTIVE", nodeStatus(MySqlTables.DEFAULT, "n1"));
    assertEquals(1, await(store2.deleteExpired(T0.plusSeconds(1), 10, DeleteHook.none())));
    assertEquals("DELETED", nodeStatus(GROUP2, "n1"));
    assertEquals(0, await(store.deleteExpired(T0.plusSeconds(1), 10, DeleteHook.none())));
  }

  @Test
  void votersOfDifferentGroupsDontInteract() throws Exception {
    List<ExpiredNode> expired1 = new CopyOnWriteArrayList<>();
    List<ExpiredNode> expired2 = new CopyOnWriteArrayList<>();
    List<EphemeralNode> nodes = new CopyOnWriteArrayList<>();
    Flower flower = new Flower(2);
    Ephemra.registerFlows(flower);
    flower.initialize();
    try {
      // Same entity ids in both groups
      for (String entityId : List.of("A", "B")) {
        nodes.add(startVoter(flower, store, entityId, expired1));
        nodes.add(startVoter(flower, store2, entityId, expired2));
      }
      EphemeralNode bInGroup2 = nodes.get(3);
      String bVoter = bInGroup2.currentNodeId();
      Thread.sleep(3000);
      assertTrue(expired1.isEmpty() && expired2.isEmpty());

      bInGroup2.close().get(10, TimeUnit.SECONDS);
      waitForStatus(GROUP2, bVoter, "DELETED");

      assertEquals(1, expired2.size(), expired2.toString());
      assertEquals(bVoter, expired2.get(0).nodeId());
      assertTrue(expired1.isEmpty(), expired1.toString());
      assertEquals(
          2L, one("SELECT COUNT(*) FROM ephemeral_node WHERE voting AND status = 'ACTIVE'").getLong(0));
    } finally {
      for (EphemeralNode node : nodes) {
        node.close().get(10, TimeUnit.SECONDS);
      }
      flower.shutdownScheduler();
    }
  }

  private static EphemeralNode startVoter(
      Flower flower, MySqlEphemraStore groupStore, String entityId, List<ExpiredNode> expired)
      throws Exception {
    EphemeralNode voter =
        Ephemra.node(flower, groupStore, entityId)
            .voting(true)
            .config(END_TO_END)
            .expiryHook(
                (tx, node) -> {
                  expired.add(node);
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

  // ---------------------------------------------------------------- helpers

  private static ExpireRequest request(EphemeralNodeRecord node, List<String> liveVoters, int quorum) {
    return new ExpireRequest(node, liveVoters, quorum, "B", T0);
  }

  private static void expireWithQuorum(String nodeId, long version, String marker) throws Exception {
    expireWithQuorum(nodeId, version, marker, T0);
  }

  private static void expireWithQuorum(String nodeId, long version, String marker, Instant now)
      throws Exception {
    await(store.upsertMarks(List.of(new NodeMark(nodeId, marker, version, 5000, now))));
    EphemeralNodeRecord node = active(nodeId);
    assertTrue(
        await(store.expire(new ExpireRequest(node, List.of(marker), 1, marker, now), ExpiryHook.none())));
  }

  private static EphemeralNodeRecord active(String nodeId) throws Exception {
    return await(store.readEphemeralNodeRecords()).stream()
        .filter(n -> n.nodeId().equals(nodeId))
        .findFirst()
        .orElseThrow();
  }

  /** The documented expiry hook pattern: the entity may still have another ACTIVE node. */
  private static CompletableFuture<Void> setStatusIfNoActiveNode(
      SqlConnection tx, String entityId, String status) {
    return tx.preparedQuery(
            "UPDATE ephemeral_entity SET status = ? WHERE ephemeral_entity_id = ? AND NOT EXISTS "
                + "(SELECT 1 FROM ephemeral_node WHERE owner_entity_id = ? AND status = 'ACTIVE')")
        .execute(Tuple.of(status, entityId, entityId))
        .<Void>mapEmpty()
        .toCompletionStage()
        .toCompletableFuture();
  }

  private static CompletableFuture<Void> deleteReferences(SqlConnection tx, String nodeId) {
    return tx.preparedQuery("DELETE FROM " + REFERENCES + " WHERE node_id = ?")
        .execute(Tuple.of(nodeId))
        .<Void>mapEmpty()
        .toCompletionStage()
        .toCompletableFuture();
  }

  private static CompletableFuture<Void> setStatus(SqlConnection tx, String entityId, String status) {
    return tx.preparedQuery("UPDATE ephemeral_entity SET status = ? WHERE ephemeral_entity_id = ?")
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
                    tables.render("SELECT status FROM {node} WHERE ephemeral_node_id = ?"))
                .execute(Tuple.of(nodeId)));
    return rows.size() == 0 ? "DELETED" : rows.iterator().next().getString(0);
  }

  @Nullable
  private static String entityStatus(String entityId) throws Exception {
    return await(
            pool.preparedQuery("SELECT status FROM ephemeral_entity WHERE ephemeral_entity_id = ?")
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
