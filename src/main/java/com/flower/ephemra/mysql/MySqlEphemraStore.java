package com.flower.ephemra.mysql;

import com.flower.ephemra.DeleteHook;
import com.flower.ephemra.InsertHook;
import com.flower.ephemra.InsertedNode;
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
 *
 * <p>Ephemra abandons a wait that times out, not its query: the query keeps its connection, or its place in the
 * pool's wait queue, until it completes. Configure the pool so every operation does complete, and the queue stays
 * bounded; see "Connections and timeouts" in docs/design.md:
 *
 * <ul>
 *   <li>{@code MySQLConnectOptions.setIdleTimeout}: closes a connection stuck without traffic, failing its query.
 *     Required: an operation stuck on a dead connection is outstanding until then, and counts against
 *     {@code maxAbandonedOperations};
 *   <li>{@code PoolOptions.setMaxWaitQueueSize} and {@code setConnectionTimeout}: bound how many operations wait
 *     for a connection, and how long;
 *   <li>a server-side statement timeout (MariaDB {@code max_statement_time}, MySQL {@code max_execution_time} for
 *     reads) and {@code innodb_lock_wait_timeout}, e.g. set in the pool's connect handler.
 * </ul>
 *
 * <p>Heartbeats can have a pool of their own, so that a slow sweep or hook can't take the connections they need:
 * {@link #MySqlEphemraStore(Pool, Pool, MySqlTables)}.
 */
public final class MySqlEphemraStore implements EphemraStore<SqlConnection> {
  private static final Logger LOGGER = Logger.getLogger("com.flower.ephemra");

  /** {@code ER_LOCK_DEADLOCK}; also how Galera reports a certification conflict. */
  static final int ER_LOCK_DEADLOCK = 1213;
  /**
   * {@code ER_CHECKREAD}: with MariaDB's {@code innodb_snapshot_isolation}, a row changed since the transaction's
   * snapshot was written or locked.
   */
  static final int ER_CHECKREAD = 1020;
  /** {@code ER_NO_REFERENCED_ROW_2}: a foreign key's target doesn't exist. */
  static final int ER_NO_REFERENCED_ROW = 1452;

  // Every membership change writes the entity row, in its transaction: see InsertHook
  private static final String UPSERT_ENTITY_SQL =
      "INSERT INTO {entity} (ephemeral_entity_id, membership_version) VALUES (?, 1) "
          + "ON DUPLICATE KEY UPDATE membership_version = membership_version + 1";
  private static final String BUMP_ENTITY_SQL =
      "UPDATE {entity} SET membership_version = membership_version + 1 WHERE ephemeral_entity_id = ?";
  private static final String INSERT_NODE_SQL =
      "INSERT INTO {node} (ephemeral_node_id, owner_entity_id, voting, heartbeat_version, last_heartbeat_at) "
          + "VALUES (?, ?, ?, 0, ?)";
  private static final String HEARTBEAT_SQL =
      "UPDATE {node} SET heartbeat_version = heartbeat_version + 1, last_heartbeat_at = ? "
          + "WHERE ephemeral_node_id = ?";
  // One statement, so one snapshot; a mark always has its node (foreign keys)
  private static final String READ_EPHEMERAL_NODES_SNAPSHOT_SQL =
      "SELECT n.ephemeral_node_id, n.owner_entity_id, n.voting, n.heartbeat_version, n.last_heartbeat_at, "
          + "m.marked_node_id, m.marker_node_id, m.observed_version, m.elapsed_ms, m.marked_at "
          + "FROM {node} n LEFT JOIN {mark} m ON m.marked_node_id = n.ephemeral_node_id";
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
  // Marks on the node, and marks by it as a voter: a mark can't outlive either of its nodes
  private static final String DELETE_NODE_MARKS_SQL =
      "DELETE FROM {mark} WHERE marked_node_id = ? OR marker_node_id = ?";
  private static final String DELETE_NODE_SQL = "DELETE FROM {node} WHERE ephemeral_node_id = ?";
  private static final String FENCE_SQL =
      "UPDATE {node} SET fence_count = fence_count + 1 WHERE ephemeral_node_id = ?";

  /** Establishment and heartbeats. */
  private final Pool heartbeatPool;
  /** The expiry sweep, with delete hooks, and loss hooks. */
  private final Pool sweepPool;
  private final MySqlTables tables;
  private final String upsertEntitySql;
  private final String bumpEntitySql;
  private final String insertNodeSql;
  private final String heartbeatSql;
  private final String readEphemeralNodesSnapshotSql;
  private final String upsertMarkSql;
  private final String lockForDeletePrefixSql;
  private final String deleteNodeMarksSql;
  private final String deleteNodeSql;
  private final String fenceSql;

  /** A store on the {@linkplain MySqlTables#DEFAULT default} tables. */
  public MySqlEphemraStore(Pool pool) {
    this(pool, MySqlTables.DEFAULT);
  }

  /** A store using one pool for everything. */
  public MySqlEphemraStore(Pool pool, MySqlTables tables) {
    this(pool, pool, tables);
  }

  /**
   * A store with separate connection capacity: {@code heartbeatPool} for establishing instances and heartbeats, and
   * {@code sweepPool} for the expiry sweep with its delete hooks, and for loss hooks. Stuck or slow sweeps and
   * hooks then can't starve heartbeats of connections.
   */
  public MySqlEphemraStore(Pool heartbeatPool, Pool sweepPool, MySqlTables tables) {
    this.heartbeatPool = heartbeatPool;
    this.sweepPool = sweepPool;
    this.tables = tables;
    this.upsertEntitySql = tables.render(UPSERT_ENTITY_SQL);
    this.bumpEntitySql = tables.render(BUMP_ENTITY_SQL);
    this.insertNodeSql = tables.render(INSERT_NODE_SQL);
    this.heartbeatSql = tables.render(HEARTBEAT_SQL);
    this.readEphemeralNodesSnapshotSql = tables.render(READ_EPHEMERAL_NODES_SNAPSHOT_SQL);
    this.upsertMarkSql = tables.render(UPSERT_MARK_SQL);
    this.lockForDeletePrefixSql = tables.render(LOCK_FOR_DELETE_PREFIX_SQL);
    this.deleteNodeMarksSql = tables.render(DELETE_NODE_MARKS_SQL);
    this.deleteNodeSql = tables.render(DELETE_NODE_SQL);
    this.fenceSql = tables.render(FENCE_SQL);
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
  public CompletableFuture<Void> insertNode(InsertedNode node, Instant now, InsertHook<SqlConnection> hook) {
    return toCompletable(insertNodeVertx(node, now, hook));
  }

  private Future<Void> insertNodeVertx(InsertedNode node, Instant now, InsertHook<SqlConnection> hook) {
    return heartbeatPool.withTransaction(
        connection ->
            connection
                .preparedQuery(upsertEntitySql)
                .execute(Tuple.of(node.ownerEntityId()))
                .compose(
                    v ->
                        connection
                            .preparedQuery(insertNodeSql)
                            .execute(Tuple.of(node.nodeId(), node.ownerEntityId(), node.voting(), toDb(now))))
                .compose(v -> runHook(() -> hook.onInsert(connection, node))));
  }

  @Override
  public CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
    return toCompletable(heartbeatVertx(nodeId, now));
  }

  private Future<Boolean> heartbeatVertx(String nodeId, Instant now) {
    return heartbeatPool.preparedQuery(heartbeatSql)
        .execute(Tuple.of(toDb(now), nodeId))
        .map(rows -> rows.rowCount() == 1);
  }

  @Override
  public CompletableFuture<EphemeralNodesSnapshot> readEphemeralNodesSnapshot() {
    return toCompletable(readEphemeralNodesSnapshotVertx());
  }

  private Future<EphemeralNodesSnapshot> readEphemeralNodesSnapshotVertx() {
    return sweepPool.query(readEphemeralNodesSnapshotSql)
        .execute()
        .map(
            rows -> {
              // A record comes once per mark on it, or once with no mark
              Map<String, EphemeralNodeRecord> records = new LinkedHashMap<>();
              List<NodeMark> marks = new ArrayList<>();
              for (Row row : rows) {
                String nodeId = row.getString("ephemeral_node_id");
                if (!records.containsKey(nodeId)) {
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
  public CompletableFuture<Boolean> upsertMark(NodeMark mark) {
    return toCompletable(upsertMarkVertx(mark));
  }

  private Future<Boolean> upsertMarkVertx(NodeMark mark) {
    return sweepPool.preparedQuery(upsertMarkSql)
        .execute(
            Tuple.of(
                mark.markedNodeId(),
                mark.markerNodeId(),
                mark.observedVersion(),
                mark.elapsedMs(),
                toDb(mark.markedAt())))
        .map(true)
        // A node deleted meanwhile, marked or marker, fails the foreign key: its marks are gone with it
        .recover(err -> isConflict(err) || isNodeGone(err) ? Future.succeededFuture(false) : Future.failedFuture(err));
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

    // The entity row first: serializes with the entity's other membership changes, and the transaction's snapshot,
    // taken by its first plain read, then starts after the change it waited for committed. Rolled back with the
    // rest if the node doesn't qualify
    return sweepPool.<Boolean>withTransaction(
            connection ->
                connection
                    .preparedQuery(bumpEntitySql)
                    .execute(Tuple.of(node.ownerEntityId()))
                    .compose(v -> connection.preparedQuery(lockSql).execute(params))
                    .compose(
                        rows -> {
                          if (rows.size() == 1) {
                            return runHook(() -> hook.onDelete(connection, request.deletedNode()))
                                .compose(
                                    v ->
                                        connection
                                            .preparedQuery(deleteNodeMarksSql)
                                            .execute(Tuple.of(node.nodeId(), node.nodeId())))
                                .compose(v -> connection.preparedQuery(deleteNodeSql).execute(id))
                                .map(true);
                          } else {
                            return Future.<Boolean>failedFuture(NotDeleted.INSTANCE);
                          }
                        }))
        .recover(
            err ->
                err == NotDeleted.INSTANCE || isConflict(err)
                    ? Future.succeededFuture(false)
                    : Future.failedFuture(err));
  }

  /** The node doesn't qualify for the delete: rolls the transaction back, entity row included. */
  private static final class NotDeleted extends RuntimeException {
    static final NotDeleted INSTANCE = new NotDeleted();

    private NotDeleted() {
      super("node doesn't qualify for the delete", null, false, false);
    }
  }

  /**
   * Fences an acquisition on an instance, in the caller's transaction {@code tx}: completes with true if the
   * instance {@code nodeId} still exists, and from then on it can't be deleted until {@code tx} ends.
   *
   * <p>Use it in every transaction that acquires something the delete hook releases, e.g. a claim on a resource,
   * before acquiring it, and roll back on false. It serializes the acquisition with the instance's delete: on a
   * single server through the node row's lock, on Galera through a certification conflict on that row. So either
   * the delete comes first and the acquisition fails, or the acquisition comes first and the delete hook, which
   * runs after it, releases what it acquired. Checking validity locally can't do that: the process may pause
   * between the check and the acquisition.
   *
   * <p>It writes the node row: on Galera, it can fail with a certification conflict against a concurrent
   * heartbeat, like any write; retry the transaction then.
   */
  public CompletableFuture<Boolean> fence(SqlConnection tx, String nodeId) {
    return toCompletable(tx.preparedQuery(fenceSql).execute(Tuple.of(nodeId)).map(rows -> rows.rowCount() == 1));
  }

  @Override
  public CompletableFuture<Void> runLossHook(LostNode node, LossHook<SqlConnection> hook) {
    return toCompletable(sweepPool.<Void>withTransaction(connection -> runHook(() -> hook.onLost(connection, node))));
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

  /** A concurrent transaction won: retry the whole transaction. */
  static boolean isConflict(Throwable err) {
    if (err instanceof MySQLException) {
      int code = ((MySQLException) err).getErrorCode();
      return code == ER_LOCK_DEADLOCK || code == ER_CHECKREAD;
    }
    return false;
  }

  /** A mark's node, marked or marker, no longer exists. */
  static boolean isNodeGone(Throwable err) {
    return err instanceof MySQLException && ((MySQLException) err).getErrorCode() == ER_NO_REFERENCED_ROW;
  }

  static LocalDateTime toDb(Instant instant) {
    return LocalDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MILLIS), ZoneOffset.UTC);
  }

  static Instant fromDb(LocalDateTime value) {
    return value.toInstant(ZoneOffset.UTC);
  }
}
