package com.flower.ephemra.mysql;

import com.flower.ephemra.DeleteHook;
import com.flower.ephemra.LossHook;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.EphemraStore;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
      "INSERT INTO {node} (ephemeral_node_id, owner_entity_id, voting, heartbeat_version, last_heartbeat_at) "
          + "VALUES (?, ?, ?, 0, ?)";
  private static final String HEARTBEAT_SQL =
      "UPDATE {node} SET heartbeat_version = heartbeat_version + 1, last_heartbeat_at = ? "
          + "WHERE ephemeral_node_id = ?";
  // One statement, so one snapshot: the records with their marks, then the marks on records that no longer exist
  private static final String READ_EPHEMERAL_NODES_SNAPSHOT_SQL =
      "SELECT n.ephemeral_node_id, n.owner_entity_id, n.voting, n.heartbeat_version, n.last_heartbeat_at, "
          + "m.marked_node_id, m.marker_node_id, m.observed_version, m.elapsed_ms, m.marked_at "
          + "FROM {node} n LEFT JOIN {mark} m ON m.marked_node_id = n.ephemeral_node_id "
          + "UNION ALL "
          + "SELECT NULL, NULL, NULL, NULL, NULL, "
          + "m.marked_node_id, m.marker_node_id, m.observed_version, m.elapsed_ms, m.marked_at "
          + "FROM {mark} m LEFT JOIN {node} n ON n.ephemeral_node_id = m.marked_node_id "
          + "WHERE n.ephemeral_node_id IS NULL";
  // VALUES() rather than a row alias: MariaDB, the usual Galera, doesn't support the alias syntax
  private static final String UPSERT_MARK_SQL =
      "INSERT INTO {mark} "
          + "(marked_node_id, marker_node_id, observed_version, elapsed_ms, marked_at) "
          + "VALUES (?, ?, ?, ?, ?) "
          + "ON DUPLICATE KEY UPDATE observed_version = VALUES(observed_version), "
          + "elapsed_ms = VALUES(elapsed_ms), marked_at = VALUES(marked_at)";
  // Locks the node if it's still at the version and has a quorum of marks at it from the live voters
  private static final String LOCK_FOR_DELETE_PREFIX_SQL =
      "SELECT n.ephemeral_node_id FROM {node} n "
          + "WHERE n.ephemeral_node_id = ? AND n.heartbeat_version = ? "
          + "AND (SELECT COUNT(*) FROM {mark} m "
          + "WHERE m.marked_node_id = n.ephemeral_node_id AND m.observed_version = ? "
          + "AND m.marker_node_id IN (";
  private static final String LOCK_FOR_DELETE_SUFFIX = ")) >= ? FOR UPDATE";
  private static final String DELETE_NODE_MARKS_SQL = "DELETE FROM {mark} WHERE marked_node_id = ?";
  private static final String DELETE_NODE_SQL = "DELETE FROM {node} WHERE ephemeral_node_id = ?";
  private static final String DELETE_STALE_MARKS_SQL =
      "DELETE m FROM {mark} m "
          + "LEFT JOIN {node} n ON n.ephemeral_node_id = m.marked_node_id "
          + "WHERE n.ephemeral_node_id IS NULL OR n.heartbeat_version <> m.observed_version";

  private final Pool pool;
  private final MySqlTables tables;
  private final String ensureEntitySql;
  private final String insertNodeSql;
  private final String heartbeatSql;
  private final String readEphemeralNodesSnapshotSql;
  private final String upsertMarkSql;
  private final String lockForDeletePrefixSql;
  private final String deleteNodeMarksSql;
  private final String deleteNodeSql;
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
    this.readEphemeralNodesSnapshotSql = tables.render(READ_EPHEMERAL_NODES_SNAPSHOT_SQL);
    this.upsertMarkSql = tables.render(UPSERT_MARK_SQL);
    this.lockForDeletePrefixSql = tables.render(LOCK_FOR_DELETE_PREFIX_SQL);
    this.deleteNodeMarksSql = tables.render(DELETE_NODE_MARKS_SQL);
    this.deleteNodeSql = tables.render(DELETE_NODE_SQL);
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
  public CompletableFuture<EphemeralNodesSnapshot> readEphemeralNodesSnapshot() {
    return toCompletable(readEphemeralNodesSnapshotVertx());
  }

  private Future<EphemeralNodesSnapshot> readEphemeralNodesSnapshotVertx() {
    return pool.query(readEphemeralNodesSnapshotSql)
        .execute()
        .map(
            rows -> {
              // A record comes once per mark on it, or once with no mark
              Map<String, EphemeralNodeRecord> records = new LinkedHashMap<>();
              List<NodeMark> marks = new ArrayList<>();
              for (Row row : rows) {
                String nodeId = row.getString("ephemeral_node_id");
                if (nodeId != null && !records.containsKey(nodeId)) {
                  records.put(
                      nodeId,
                      new EphemeralNodeRecord(
                          nodeId,
                          row.getString("owner_entity_id"),
                          row.getInteger("voting") != 0,
                          row.getLong("heartbeat_version"),
                          fromDb(row.getLocalDateTime("last_heartbeat_at"))));
                }
                String markedNodeId = row.getString("marked_node_id");
                if (markedNodeId != null) {
                  marks.add(
                      new NodeMark(
                          markedNodeId,
                          row.getString("marker_node_id"),
                          row.getLong("observed_version"),
                          row.getLong("elapsed_ms"),
                          fromDb(row.getLocalDateTime("marked_at"))));
                }
              }
              return new EphemeralNodesSnapshot(new ArrayList<>(records.values()), marks);
            });
  }

  @Override
  public CompletableFuture<Void> upsertMarks(List<NodeMark> marks) {
    return toCompletable(upsertMarksVertx(marks));
  }

  /** One statement per mark, one after another; a mark that fails doesn't stop the others. */
  private Future<Void> upsertMarksVertx(List<NodeMark> marks) {
    List<Throwable> errors = new ArrayList<>();
    Future<Void> upserts = Future.succeededFuture();
    for (NodeMark mark : marks) {
      upserts =
          upserts.compose(
              v ->
                  upsertMarkVertx(mark)
                      .otherwise(
                          err -> {
                            // A conflict is left for the next tick, which marks the node again
                            if (!isConflict(err)) {
                              errors.add(err);
                            }
                            return null;
                          }));
    }
    return upserts.compose(
        v -> {
          if (errors.isEmpty()) {
            return Future.succeededFuture();
          } else {
            Exception failed =
                new IllegalStateException(
                    errors.size() + " of " + marks.size() + " marks weren't written", errors.get(0));
            errors.subList(1, errors.size()).forEach(failed::addSuppressed);
            return Future.failedFuture(failed);
          }
        });
  }

  private Future<Void> upsertMarkVertx(NodeMark mark) {
    return pool.preparedQuery(upsertMarkSql)
        .execute(
            Tuple.of(
                mark.markedNodeId(),
                mark.markerNodeId(),
                mark.observedVersion(),
                mark.elapsedMs(),
                toDb(mark.markedAt())))
        .mapEmpty();
  }

  @Override
  public CompletableFuture<Boolean> delete(DeleteRequest request, DeleteHook<SqlConnection> hook) {
    return toCompletable(deleteVertx(request, hook));
  }

  private Future<Boolean> deleteVertx(DeleteRequest request, DeleteHook<SqlConnection> hook) {
    List<String> liveVoters = request.liveVoters();
    if (liveVoters.isEmpty()) {
      return Future.succeededFuture(false);
    }
    String lockSql =
        lockForDeletePrefixSql
            + String.join(", ", Collections.nCopies(liveVoters.size(), "?"))
            + LOCK_FOR_DELETE_SUFFIX;
    EphemeralNodeRecord node = request.node();
    Tuple params = Tuple.of(node.nodeId(), node.heartbeatVersion(), node.heartbeatVersion());
    for (String voter : liveVoters) {
      params.addString(voter);
    }
    params.addInteger(request.quorum());
    Tuple id = Tuple.of(node.nodeId());

    return pool.<Boolean>withTransaction(
            connection ->
                connection
                    .preparedQuery(lockSql)
                    .execute(params)
                    .compose(
                        rows -> {
                          if (rows.size() == 1) {
                            return runHook(() -> hook.onDelete(connection, request.deletedNode()))
                                .compose(v -> connection.preparedQuery(deleteNodeMarksSql).execute(id))
                                .compose(v -> connection.preparedQuery(deleteNodeSql).execute(id))
                                .map(true);
                          } else {
                            return Future.succeededFuture(false);
                          }
                        }))
        .recover(err -> isConflict(err) ? Future.succeededFuture(false) : Future.failedFuture(err));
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
