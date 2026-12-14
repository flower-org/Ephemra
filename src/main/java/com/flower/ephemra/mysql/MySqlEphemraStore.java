package com.flower.ephemra.mysql;

import com.flower.ephemra.DeleteHook;
import com.flower.ephemra.ExpiredNode;
import com.flower.ephemra.ExpiryHook;
import com.flower.ephemra.LossHook;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.ExpireRequest;
import com.flower.ephemra.store.NodeMark;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * {@link EphemraStore} on MySQL, MariaDB or Galera through the Vert.x reactive MySQL client. Tables are
 * defined in {@code com/flower/ephemra/mysql/ephemra-schema.sql}; their names are configurable with
 * {@link MySqlTables}, e.g. to keep independent groups of ephemeral nodes in one database.
 *
 * <p>This is Ephemra's only use of Vert.x: Vert.x futures are converted to {@link CompletableFuture}s at this
 * class's boundary. Hooks run on the Vert.x context of their transaction.
 *
 * <p>On Galera, enable causal reads on every pooled connection so ticks see heartbeats committed on other
 * nodes, e.g. {@code MySQLBuilder.pool().withConnectHandler(MySqlEphemraStore::enableCausalReads)}.
 */
public final class MySqlEphemraStore implements EphemraStore<SqlConnection> {
  private static final Logger LOGGER = Logger.getLogger("com.flower.ephemra");

  /** {@code ER_LOCK_DEADLOCK}; also how Galera reports a certification conflict. */
  static final int ER_LOCK_DEADLOCK = 1213;

  private static final String ENSURE_ENTITY_SQL =
      "INSERT INTO {entity} (ephemeral_entity_id) VALUES (?) "
          + "ON DUPLICATE KEY UPDATE ephemeral_entity_id = ephemeral_entity_id";
  private static final String INSERT_NODE_SQL =
      "INSERT INTO {node} "
          + "(ephemeral_node_id, owner_entity_id, voting, heartbeat_version, last_heartbeat_at, status) "
          + "VALUES (?, ?, ?, 0, ?, 'ACTIVE')";
  private static final String HEARTBEAT_SQL =
      "UPDATE {node} SET heartbeat_version = heartbeat_version + 1, last_heartbeat_at = ? "
          + "WHERE ephemeral_node_id = ? AND status = 'ACTIVE'";
  private static final String READ_EPHEMERAL_NODE_RECORDS_SQL =
      "SELECT ephemeral_node_id, owner_entity_id, voting, heartbeat_version, last_heartbeat_at "
          + "FROM {node} WHERE status = 'ACTIVE'";
  private static final String READ_MARKS_SQL =
      "SELECT marked_node_id, marker_node_id, observed_version, elapsed_ms, marked_at "
          + "FROM {mark}";
  // VALUES() rather than a row alias: MariaDB, the usual Galera, doesn't support the alias syntax
  private static final String UPSERT_MARK_SQL =
      "INSERT INTO {mark} "
          + "(marked_node_id, marker_node_id, observed_version, elapsed_ms, marked_at) "
          + "VALUES (?, ?, ?, ?, ?) "
          + "ON DUPLICATE KEY UPDATE observed_version = VALUES(observed_version), "
          + "elapsed_ms = VALUES(elapsed_ms), marked_at = VALUES(marked_at)";
  private static final String EXPIRE_PREFIX_SQL =
      "UPDATE {node} n SET n.status = 'EXPIRED', n.expired_at = ?, n.expired_by = ? "
          + "WHERE n.ephemeral_node_id = ? AND n.status = 'ACTIVE' AND n.heartbeat_version = ? "
          + "AND (SELECT COUNT(*) FROM {mark} m "
          + "WHERE m.marked_node_id = n.ephemeral_node_id AND m.observed_version = ? "
          + "AND m.marker_node_id IN (";
  private static final String EXPIRE_SUFFIX = ")) >= ?";
  private static final String SELECT_EXPIRED_SQL =
      "SELECT ephemeral_node_id, owner_entity_id, voting, heartbeat_version, expired_at, expired_by "
          + "FROM {node} WHERE status = 'EXPIRED' AND expired_at < ? ORDER BY expired_at LIMIT ? FOR UPDATE";
  private static final String DELETE_STALE_MARKS_SQL =
      "DELETE m FROM {mark} m "
          + "LEFT JOIN {node} n ON n.ephemeral_node_id = m.marked_node_id "
          + "WHERE n.ephemeral_node_id IS NULL "
          + "OR (n.status = 'ACTIVE' AND n.heartbeat_version <> m.observed_version)";

  private final Pool pool;
  private final MySqlTables tables;
  private final String ensureEntitySql;
  private final String insertNodeSql;
  private final String heartbeatSql;
  private final String readEphemeralNodeRecordsSql;
  private final String readMarksSql;
  private final String upsertMarkSql;
  private final String expirePrefixSql;
  private final String selectExpiredSql;
  private final String deleteStaleMarksSql;

  /** A store on the {@linkplain MySqlTables#DEFAULT default} tables. */
  public MySqlEphemraStore(Pool pool) {
    this(pool, MySqlTables.DEFAULT);
  }

  public MySqlEphemraStore(Pool pool, MySqlTables tables) {
    this.pool = pool;
    this.tables = tables;
    this.ensureEntitySql = tables.render(ENSURE_ENTITY_SQL);
    this.insertNodeSql = tables.render(INSERT_NODE_SQL);
    this.heartbeatSql = tables.render(HEARTBEAT_SQL);
    this.readEphemeralNodeRecordsSql = tables.render(READ_EPHEMERAL_NODE_RECORDS_SQL);
    this.readMarksSql = tables.render(READ_MARKS_SQL);
    this.upsertMarkSql = tables.render(UPSERT_MARK_SQL);
    this.expirePrefixSql = tables.render(EXPIRE_PREFIX_SQL);
    this.selectExpiredSql = tables.render(SELECT_EXPIRED_SQL);
    this.deleteStaleMarksSql = tables.render(DELETE_STALE_MARKS_SQL);
  }

  public MySqlTables tables() {
    return tables;
  }

  /**
   * Galera connect handler enabling {@code wsrep_sync_wait = 1} (causal reads) on a new pooled connection.
   */
  public static void enableCausalReads(SqlConnection connection) {
    // Closing a connection in a connect handler hands it to the pool rather than closing it
    connection
        .query("SET SESSION wsrep_sync_wait = 1")
        .execute()
        .onComplete(
            ar -> {
              if (ar.failed()) {
                LOGGER.log(Level.WARNING, "Ephemra: enabling wsrep_sync_wait failed", ar.cause());
              }
              connection.close();
            });
  }

  @Override
  public CompletableFuture<Void> ensureEntity(String entityId) {
    return toCompletable(ensureEntityVertx(entityId));
  }

  private Future<Void> ensureEntityVertx(String entityId) {
    return pool.preparedQuery(ensureEntitySql).execute(Tuple.of(entityId)).mapEmpty();
  }

  @Override
  public CompletableFuture<Void> insertNode(String nodeId, String ownerEntityId, boolean voting, Instant now) {
    return toCompletable(insertNodeVertx(nodeId, ownerEntityId, voting, now));
  }

  private Future<Void> insertNodeVertx(String nodeId, String ownerEntityId, boolean voting, Instant now) {
    return pool.preparedQuery(insertNodeSql)
        .execute(Tuple.of(nodeId, ownerEntityId, voting, toDb(now)))
        .mapEmpty();
  }

  @Override
  public CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
    return toCompletable(heartbeatVertx(nodeId, now));
  }

  private Future<Boolean> heartbeatVertx(String nodeId, Instant now) {
    return pool.preparedQuery(heartbeatSql)
        .execute(Tuple.of(toDb(now), nodeId))
        .map(rows -> rows.rowCount() == 1);
  }

  @Override
  public CompletableFuture<List<EphemeralNodeRecord>> readEphemeralNodeRecords() {
    return toCompletable(readEphemeralNodeRecordsVertx());
  }

  private Future<List<EphemeralNodeRecord>> readEphemeralNodeRecordsVertx() {
    return pool.query(readEphemeralNodeRecordsSql)
        .execute()
        .map(
            rows -> {
              List<EphemeralNodeRecord> nodes = new ArrayList<>(rows.size());
              for (Row row : rows) {
                nodes.add(
                    new EphemeralNodeRecord(
                        row.getString("ephemeral_node_id"),
                        row.getString("owner_entity_id"),
                        row.getInteger("voting") != 0,
                        row.getLong("heartbeat_version"),
                        fromDb(row.getLocalDateTime("last_heartbeat_at"))));
              }
              return nodes;
            });
  }

  @Override
  public CompletableFuture<List<NodeMark>> readMarks() {
    return toCompletable(readMarksVertx());
  }

  private Future<List<NodeMark>> readMarksVertx() {
    return pool.query(readMarksSql)
        .execute()
        .map(
            rows -> {
              List<NodeMark> marks = new ArrayList<>(rows.size());
              for (Row row : rows) {
                marks.add(
                    new NodeMark(
                        row.getString("marked_node_id"),
                        row.getString("marker_node_id"),
                        row.getLong("observed_version"),
                        row.getLong("elapsed_ms"),
                        fromDb(row.getLocalDateTime("marked_at"))));
              }
              return marks;
            });
  }

  @Override
  public CompletableFuture<Void> upsertMarks(List<NodeMark> marks) {
    return toCompletable(upsertMarksVertx(marks));
  }

  private Future<Void> upsertMarksVertx(List<NodeMark> marks) {
    if (marks.isEmpty()) {
      return Future.succeededFuture();
    }
    List<Tuple> batch = new ArrayList<>(marks.size());
    for (NodeMark mark : marks) {
      batch.add(
          Tuple.of(
              mark.markedNodeId(),
              mark.markerNodeId(),
              mark.observedVersion(),
              mark.elapsedMs(),
              toDb(mark.markedAt())));
    }
    return pool.preparedQuery(upsertMarkSql)
        .executeBatch(batch)
        .<Void>mapEmpty()
        .recover(err -> isConflict(err) ? Future.succeededFuture() : Future.failedFuture(err));
  }

  @Override
  public CompletableFuture<Boolean> expire(ExpireRequest request, ExpiryHook<SqlConnection> hook) {
    return toCompletable(expireVertx(request, hook));
  }

  private Future<Boolean> expireVertx(ExpireRequest request, ExpiryHook<SqlConnection> hook) {
    List<String> liveVoters = request.liveVoters();
    if (liveVoters.isEmpty()) {
      return Future.succeededFuture(false);
    }
    String sql =
        expirePrefixSql + String.join(", ", Collections.nCopies(liveVoters.size(), "?")) + EXPIRE_SUFFIX;
    EphemeralNodeRecord node = request.node();
    Tuple params =
        Tuple.of(
            toDb(request.now()),
            request.expiredBy(),
            node.nodeId(),
            node.heartbeatVersion(),
            node.heartbeatVersion());
    for (String voter : liveVoters) {
      params.addString(voter);
    }
    params.addInteger(request.quorum());

    return pool.<Boolean>withTransaction(
            connection ->
                connection
                    .preparedQuery(sql)
                    .execute(params)
                    .compose(
                        rows ->
                            rows.rowCount() == 1
                                ? runHook(() -> hook.onExpired(connection, request.expiredNode())).map(true)
                                : Future.succeededFuture(false)))
        .recover(err -> isConflict(err) ? Future.succeededFuture(false) : Future.failedFuture(err));
  }

  @Override
  public CompletableFuture<Integer> deleteExpired(Instant expiredBefore, int limit, DeleteHook<SqlConnection> hook) {
    return toCompletable(deleteExpiredVertx(expiredBefore, limit, hook));
  }

  private Future<Integer> deleteExpiredVertx(Instant expiredBefore, int limit, DeleteHook<SqlConnection> hook) {
    // The nodes are locked in the transaction that deletes them, so each one's hook commits exactly once
    return pool.<Integer>withTransaction(
            connection ->
                connection
                    .preparedQuery(selectExpiredSql)
                    .execute(Tuple.of(toDb(expiredBefore), limit))
                    .compose(
                        rows -> {
                          List<ExpiredNode> expired = new ArrayList<>(rows.size());
                          for (Row row : rows) {
                            expired.add(
                                new ExpiredNode(
                                    row.getString("ephemeral_node_id"),
                                    row.getString("owner_entity_id"),
                                    row.getInteger("voting") != 0,
                                    row.getLong("heartbeat_version"),
                                    fromDb(row.getLocalDateTime("expired_at")),
                                    row.getString("expired_by")));
                          }
                          if (!expired.isEmpty()) {
                            return deleteNodes(connection, expired, hook);
                          } else {
                            return Future.succeededFuture(0);
                          }
                        }))
        .recover(err -> isConflict(err) ? Future.succeededFuture(0) : Future.failedFuture(err));
  }

  /** Runs the delete hook for each node, then deletes the nodes' marks and the nodes. */
  private Future<Integer> deleteNodes(
      SqlConnection connection, List<ExpiredNode> expired, DeleteHook<SqlConnection> hook) {
    Future<Void> hooks = Future.succeededFuture();
    List<Object> ids = new ArrayList<>(expired.size());
    for (ExpiredNode node : expired) {
      hooks = hooks.compose(v -> runHook(() -> hook.onDelete(connection, node)));
      ids.add(node.nodeId());
    }
    String in = String.join(", ", Collections.nCopies(ids.size(), "?"));
    Tuple idParams = Tuple.tuple(ids);
    return hooks
        .compose(
            v ->
                connection
                    .preparedQuery(
                        "DELETE FROM " + tables.render("{mark}") + " WHERE marked_node_id IN (" + in + ")")
                    .execute(idParams))
        .compose(
            v ->
                connection
                    .preparedQuery(
                        "DELETE FROM "
                            + tables.render("{node}")
                            + " WHERE status = 'EXPIRED' AND ephemeral_node_id IN ("
                            + in
                            + ")")
                    .execute(idParams))
        .map(deleted -> deleted.rowCount());
  }

  @Override
  public CompletableFuture<Integer> deleteStaleMarks() {
    return toCompletable(deleteStaleMarksVertx());
  }

  private Future<Integer> deleteStaleMarksVertx() {
    return pool.query(deleteStaleMarksSql)
        .execute()
        .map(rows -> rows.rowCount())
        .recover(err -> isConflict(err) ? Future.succeededFuture(0) : Future.failedFuture(err));
  }

  @Override
  public CompletableFuture<Void> runLossHook(LostNode node, LossHook<SqlConnection> hook) {
    return toCompletable(pool.<Void>withTransaction(connection -> runHook(() -> hook.onLost(connection, node))));
  }

  private static <T> CompletableFuture<T> toCompletable(Future<T> future) {
    return future.toCompletionStage().toCompletableFuture();
  }

  /** Runs a hook, on the transaction's Vert.x context; a hook that throws fails the transaction. */
  private static Future<Void> runHook(Supplier<CompletableFuture<Void>> hook) {
    CompletableFuture<Void> result;
    try {
      result = hook.get();
    } catch (RuntimeException e) {
      return Future.failedFuture(e);
    }
    Context context = Vertx.currentContext();
    return context != null
        ? Future.fromCompletionStage(result, context)
        : Future.fromCompletionStage(result);
  }

  static boolean isConflict(Throwable err) {
    return err instanceof MySQLException && ((MySQLException) err).getErrorCode() == ER_LOCK_DEADLOCK;
  }

  static LocalDateTime toDb(Instant instant) {
    return LocalDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MILLIS), ZoneOffset.UTC);
  }

  static Instant fromDb(LocalDateTime value) {
    return value.toInstant(ZoneOffset.UTC);
  }
}
