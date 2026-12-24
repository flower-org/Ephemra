package com.flower.ephemra.mysql;

import com.flower.ephemra.InsertedNode;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.StoreDeleteHook;
import com.flower.ephemra.StoreInsertHook;
import com.flower.ephemra.StoreLossHook;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.mysql.EphemraStoreObserver.StoreStatement;
import com.flower.ephemra.store.NodeMark;
import com.flower.mysql.transactions.GuardedTransactions;
import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.mysql.transactions.PhysicalConnections;
import com.flower.mysql.transactions.TransactionObserver;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.annotation.Nullable;

/**
 * {@link EphemraStore} on MySQL, MariaDB or Galera through the Vert.x reactive MySQL client. Tables are
 * defined in {@code com/flower/ephemra/mysql/ephemra-schema.sql}; their names are configurable with
 * {@link MySqlTables}, e.g. to keep independent groups of ephemeral nodes in one database.
 *
 * <p>This is Ephemra's only use of Vert.x: Vert.x futures are converted to {@link CompletableFuture}s at this
 * class's boundary. Hooks run on the Vert.x context of their transaction.
 *
 * <p>On Galera, leave {@code wsrep_sync_wait = 0} for Ephemra's connections. Causal reads ({@code 1}) make reads and
 * transaction starts wait for the member to catch up, exactly when replication lags: the sweep's snapshot reads, and
 * the insert and delete transactions. Standalone heartbeat {@code UPDATE}s don't wait, though they can be delayed
 * indirectly, waiting for connections those hold in a shared pool. Ephemra doesn't need causal reads: what it
 * observes may be stale, while what it writes is version-guarded and certified; see "Stale observations" in
 * docs/design.md. Ephemra doesn't set session variables; consistency settings are the application's.
 *
 * <p>Ephemra abandons a wait that times out, not its query: the query keeps its connection, or its place in the
 * pool's wait queue, until it completes. Configure the pool so every operation does complete, and the queue stays
 * bounded; see "Connections and timeouts" in docs/design.md:
 *
 * <ul>
 *   <li>{@code MySQLConnectOptions.setIdleTimeout}: closes a connection stuck without traffic, failing its query.
 *     Required: an operation stuck on a dead connection is outstanding until then, and occupies
 *     its slot for snapshot reads, sweep writes or heartbeat work;
 *   <li>{@code PoolOptions.setMaxWaitQueueSize} and {@code setConnectionTimeout}: bound how many operations wait
 *     for a connection, and how long;
 *   <li>a server-side statement timeout (MariaDB {@code max_statement_time}, MySQL {@code max_execution_time} for
 *     reads) and {@code innodb_lock_wait_timeout}, e.g. set in the pool's connect handler.
 * </ul>
 *
 * <p>A hook that outlasts its timeout has its connection closed: the physical connection underneath the pool, which
 * rejects every later statement, so nothing the hook sends afterwards reaches the server, and quits; the server rolls
 * the transaction back, and the pool replaces the connection. The hook may still be running and hold the connection,
 * so rolling back and reusing the connection would let its later statements commit on their own, or run in the next
 * borrower's transaction (EPH-22). The session isn't ended with {@code KILL CONNECTION}: on Galera, a session that
 * kills itself commits its transaction. The transaction fails only once the connection is closed, which is the proof
 * the session is gone: until then it stays open, never commits, and keeps the connection out of the pool. If the
 * connection can't be closed, e.g. after a Vert.x upgrade changed the internals this relies on, a warning is logged,
 * and the operation stays outstanding until the connection closes otherwise, e.g. by {@code setIdleTimeout}. A
 * statement the hook is running when it times out is waited for first, as a rollback would be: bound those with the
 * server-side timeouts below. A hook given a timeout must not set the connection's {@code closeHandler}: the store
 * uses it.
 *
 * <p>Heartbeats can have a pool of their own, so that a slow sweep or hook can't take the connections they need:
 * {@link #MySqlEphemraStore(Pool, Pool, MySqlTables)}.
 */
public final class MySqlEphemraStore implements EphemraStore<SqlConnection> {
  /** {@code ER_LOCK_DEADLOCK}; also how Galera reports a certification conflict. */
  static final int ER_LOCK_DEADLOCK = 1213;
  /**
   * {@code ER_CHECKREAD}: with MariaDB's {@code innodb_snapshot_isolation}, a row changed since the transaction's
   * snapshot was written or locked.
   */
  static final int ER_CHECKREAD = 1020;
  /** {@code ER_NO_REFERENCED_ROW_2}: a foreign key's target doesn't exist. */
  static final int ER_NO_REFERENCED_ROW = 1452;

  private static final String INSERT_NODE_SQL =
      "INSERT INTO {node} "
          + "(ephemeral_node_id, owner_entity_id, voting, config, heartbeat_version, last_heartbeat_at) "
          + "VALUES (?, ?, ?, ?, 0, ?)";
  private static final String HEARTBEAT_SQL =
      "UPDATE {node} SET heartbeat_version = heartbeat_version + 1, last_heartbeat_at = ? "
          + "WHERE ephemeral_node_id = ?";
  // One statement, so one snapshot; a mark always has its node (foreign keys)
  private static final String READ_EPHEMERAL_NODES_SNAPSHOT_SQL =
      "SELECT n.ephemeral_node_id, n.owner_entity_id, n.voting, n.config, n.heartbeat_version, "
          + "n.last_heartbeat_at, "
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
  /**
   * The operation labels of the store's transactions, as reported to a {@link TransactionObserver}: inserting a node,
   * with its insert hook; deleting an expired one, with its delete hook; and a loss hook's. Heartbeats, snapshots and
   * marks are single statements, not transactions, and aren't reported.
   */
  public static final String OP_INSERT_NODE = "ephemra.insertNode";

  public static final String OP_DELETE_NODE = "ephemra.deleteNode";
  public static final String OP_LOSS_HOOK = "ephemra.lossHook";

  private final TransactionObserver observer;
  private final EphemraStoreObserver storeObserver;
  private static final long OBSERVER_LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);
  /** When a store observer's failure was last logged. */
  private final AtomicLong observerFailureLogged =
      new AtomicLong(System.nanoTime() - OBSERVER_LOG_INTERVAL_NANOS);
  private final Pool heartbeatPool;
  /** The expiry sweep, with delete hooks, and loss hooks. */
  private final Pool sweepPool;
  private final MySqlTables tables;
  private final String insertNodeSql;
  private final String heartbeatSql;
  private final String readEphemeralNodesSnapshotSql;
  private final String upsertMarkSql;
  private final String lockForDeletePrefixSql;
  private final String deleteNodeMarksSql;
  private final String deleteNodeSql;
  private final String fenceSql;
  private static final Logger LOGGER = Logger.getLogger(MySqlEphemraStore.class.getName());

  /**
   * Closes a timed-out hook's connection, or one its transaction's guard can't clean up, so the pool can't reuse it;
   * replaceable only by tests.
   */
  private final Function<SqlConnection, Future<Void>> closeConnection;
  /** Told why each delete's transaction failed; for tests. */
  private final Consumer<Throwable> deleteFailures;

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
    this(heartbeatPool, sweepPool, tables, TransactionObserver.NONE);
  }

  /**
   * As {@link #MySqlEphemraStore(Pool, Pool, MySqlTables)}, reporting each of its transactions to {@code observer},
   * labelled with an {@code OP_} constant.
   */
  public MySqlEphemraStore(Pool heartbeatPool, Pool sweepPool, MySqlTables tables, TransactionObserver observer) {
    this(heartbeatPool, sweepPool, tables, observer, EphemraStoreObserver.NONE);
  }

  /**
   * As {@link #MySqlEphemraStore(Pool, Pool, MySqlTables, TransactionObserver)}, also reporting each heartbeat,
   * snapshot read and mark write, with its checkout, to {@code storeObserver}.
   */
  public MySqlEphemraStore(
      Pool heartbeatPool,
      Pool sweepPool,
      MySqlTables tables,
      TransactionObserver observer,
      EphemraStoreObserver storeObserver) {
    this(heartbeatPool, sweepPool, tables, PhysicalConnections::close, failure -> {}, observer, storeObserver);
  }

  /** For tests: {@code closeConnection} stands in for closing the physical connection, e.g. to keep it open. */
  MySqlEphemraStore(
      Pool heartbeatPool,
      Pool sweepPool,
      MySqlTables tables,
      Function<SqlConnection, Future<Void>> closeConnection) {
    this(heartbeatPool, sweepPool, tables, closeConnection, failure -> {});
  }

  /**
   * For tests: {@code deleteFailures} is told why each delete's transaction failed, before a conflict, or a node that
   * doesn't qualify, becomes {@code false}.
   */
  MySqlEphemraStore(
      Pool heartbeatPool,
      Pool sweepPool,
      MySqlTables tables,
      Function<SqlConnection, Future<Void>> closeConnection,
      Consumer<Throwable> deleteFailures) {
    this(
        heartbeatPool,
        sweepPool,
        tables,
        closeConnection,
        deleteFailures,
        TransactionObserver.NONE,
        EphemraStoreObserver.NONE);
  }

  private MySqlEphemraStore(
      Pool heartbeatPool,
      Pool sweepPool,
      MySqlTables tables,
      Function<SqlConnection, Future<Void>> closeConnection,
      Consumer<Throwable> deleteFailures,
      TransactionObserver observer,
      EphemraStoreObserver storeObserver) {
    this.observer = Objects.requireNonNull(observer, "observer");
    this.storeObserver = Objects.requireNonNull(storeObserver, "storeObserver");
    this.closeConnection = closeConnection;
    this.deleteFailures = deleteFailures;
    this.heartbeatPool = heartbeatPool;
    this.sweepPool = sweepPool;
    this.tables = tables;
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

  @Override
  public CompletableFuture<Void> insertNode(InsertedNode node, Instant now, StoreInsertHook<SqlConnection> hook) {
    return toCompletable(insertNodeVertx(node, now, hook, null));
  }

  @Override
  public CompletableFuture<Void> insertNode(
      InsertedNode node, Instant now, StoreInsertHook<SqlConnection> hook, Duration hookTimeout) {
    return toCompletable(insertNodeVertx(node, now, hook, hookTimeout));
  }

  private Future<Void> insertNodeVertx(
      InsertedNode node, Instant now, StoreInsertHook<SqlConnection> hook, @Nullable Duration hookTimeout) {
    // Only the node row: the owner entity is the application's, written by its hooks if at all (see StoreInsertHook)
    return GuardedTransactions.run(
        heartbeatPool,
        OP_INSERT_NODE,
        observer,
        connection ->
            connection
                .preparedQuery(insertNodeSql)
                .execute(
                    Tuple.of(
                        node.nodeId(),
                        node.ownerEntityId(),
                        node.voting(),
                        ConfigJson.write(node.config()),
                        toDb(now)))
                .compose(v -> runHook(connection, hookTimeout, () -> hook.onInsert(connection, node))),
        closeConnection);
  }

  @Override
  public CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
    return toCompletable(heartbeatVertx(nodeId, now));
  }

  private Future<Boolean> heartbeatVertx(String nodeId, Instant now) {
    return statement(
            StoreStatement.Operation.HEARTBEAT,
            heartbeatPool,
            StoreStatement.PoolRole.HEARTBEAT,
            connection -> connection.preparedQuery(heartbeatSql).execute(Tuple.of(toDb(now), nodeId)))
        .map(rows -> rows.rowCount() == 1);
  }

  @Override
  public CompletableFuture<EphemeralNodesSnapshot> readEphemeralNodesSnapshot() {
    return toCompletable(readEphemeralNodesSnapshotVertx());
  }

  private Future<EphemeralNodesSnapshot> readEphemeralNodesSnapshotVertx() {
    return statement(
            StoreStatement.Operation.SNAPSHOT,
            sweepPool,
            StoreStatement.PoolRole.SWEEP,
            connection -> connection.query(readEphemeralNodesSnapshotSql).execute())
        .map(
            rows -> {
              // A record comes once per mark on it, or once with no mark
              Map<String, EphemeralNodeRecord> records = new LinkedHashMap<>();
              List<NodeMark> marks = new ArrayList<>();
              for (Row row : rows) {
                String nodeId = row.getString("ephemeral_node_id");
                if (!records.containsKey(nodeId)) {
                  String config = row.getString("config");
                  records.put(
                      nodeId,
                      new EphemeralNodeRecord(
                          nodeId,
                          row.getString("owner_entity_id"),
                          row.getInteger("voting") != 0,
                          row.getLong("heartbeat_version"),
                          fromDb(row.getLocalDateTime("last_heartbeat_at")),
                          ConfigJson.read(config),
                          ConfigJson.policy(config)));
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
    return statement(
            StoreStatement.Operation.MARK,
            sweepPool,
            StoreStatement.PoolRole.SWEEP,
            connection ->
                connection
                    .preparedQuery(upsertMarkSql)
                    .execute(
                        Tuple.of(
                            mark.markedNodeId(),
                            mark.markerNodeId(),
                            mark.observedVersion(),
                            mark.elapsedMs(),
                            toDb(mark.markedAt()))))
        .map(true)
        // A node deleted meanwhile, marked or marker, fails the foreign key: its marks are gone with it
        .recover(err -> isConflict(err) || isNodeGone(err) ? Future.succeededFuture(false) : Future.failedFuture(err));
  }

  @Override
  public CompletableFuture<Boolean> delete(DeleteRequest request, StoreDeleteHook<SqlConnection> hook) {
    return toCompletable(deleteVertx(request, hook, null));
  }

  @Override
  public CompletableFuture<Boolean> delete(
      DeleteRequest request, StoreDeleteHook<SqlConnection> hook, Duration hookTimeout) {
    return toCompletable(deleteVertx(request, hook, hookTimeout));
  }

  private Future<Boolean> deleteVertx(
      DeleteRequest request, StoreDeleteHook<SqlConnection> hook, @Nullable Duration hookTimeout) {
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

    // Doesn't touch the owner entity: a hook that keeps its state writes it (see StoreDeleteHook)
    return GuardedTransactions.<Boolean>run(
            sweepPool,
            OP_DELETE_NODE,
            observer,
            connection ->
                connection
                    .preparedQuery(lockSql)
                    .execute(params)
                    .compose(
                        rows -> {
                          if (rows.size() == 1) {
                            return runHook(
                                    connection, hookTimeout, () -> hook.onDelete(connection, request.deletedNode()))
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
                        }),
            closeConnection)
        .andThen(
            done -> {
              if (done.failed()) {
                deleteFailures.accept(done.cause());
              }
            })
        .recover(
            err ->
                err == NotDeleted.INSTANCE || isConflict(err)
                    ? Future.succeededFuture(false)
                    : Future.failedFuture(err));
  }

  /** The node doesn't qualify for the delete: rolls the transaction back. */
  private static final class NotDeleted extends RuntimeException {
    static final NotDeleted INSTANCE = new NotDeleted();

    private NotDeleted() {
      super("node doesn't qualify for the delete", null, false, false);
    }
  }

  /**
   * Fences an acquisition on an instance, in the caller's transaction {@code tx}: completes with true if the
   * instance {@code nodeId} still exists as {@code tx} sees it.
   *
   * <p><b>Act on an acquisition only after its transaction has committed.</b> On a single server the node
   * row's lock makes a concurrent delete wait until {@code tx} ends. On Galera a delete on another member can
   * commit while {@code tx} is open. Every statement in {@code tx}, including the fence, can succeed and its
   * commit can still fail with a conflict.
   *
   * <p>Call this before acquiring anything the delete hook releases, and roll back on false. If the delete
   * commits first, the fence finds no row or the acquisition transaction loses the race. If the acquisition
   * commits first, a competing delete may need to retry before its hook can release the claim.
   *
   * <p>A confirmed rollback leaves nothing acquired. If the commit acknowledgement is lost, the outcome is
   * unknown. Before acting, verify the expected owner and generation against an up-to-date claim: on Galera, read
   * it causally ({@code wsrep_sync_wait = 1}), since a member may not have applied the commit yet. For a
   * protected operation with an uncertain outcome, verify that specific operation's result before acting or
   * retrying. The claim alone cannot tell you whether the operation committed.
   *
   * <p>It writes the node row: on Galera, it can also fail with a certification conflict against a concurrent
   * heartbeat, like any write; retry the transaction then.
   *
   * <p>The same holds for each later use of what was acquired: make it conditional on the claim, e.g. its owner and
   * generation, in its own transaction, and act on it only once that commits. See "Guarantees and fencing" in
   * docs/design.md.
   */
  public CompletableFuture<Boolean> fence(SqlConnection tx, String nodeId) {
    return toCompletable(tx.preparedQuery(fenceSql).execute(Tuple.of(nodeId)).map(rows -> rows.rowCount() == 1));
  }

  @Override
  public CompletableFuture<Void> runLossHook(LostNode node, StoreLossHook<SqlConnection> hook) {
    return toCompletable(runLossHookVertx(node, hook, null));
  }

  @Override
  public CompletableFuture<Void> runLossHook(LostNode node, StoreLossHook<SqlConnection> hook, Duration hookTimeout) {
    return toCompletable(runLossHookVertx(node, hook, hookTimeout));
  }

  private Future<Void> runLossHookVertx(
      LostNode node, StoreLossHook<SqlConnection> hook, @Nullable Duration hookTimeout) {
    return GuardedTransactions.<Void>run(
        sweepPool,
        OP_LOSS_HOOK,
        observer,
        connection -> runHook(connection, hookTimeout, () -> hook.onLost(connection, node)),
        closeConnection);
  }

  /**
   * Runs one statement on a connection checked out of {@code pool} explicitly, and given back once it's done: what
   * {@code pool.preparedQuery(...)} does, with the checkout measurable. Reports it to the store observer, if any,
   * before its caller is told.
   */
  private <T> Future<T> statement(
      StoreStatement.Operation operation,
      Pool pool,
      StoreStatement.PoolRole role,
      Function<SqlConnection, Future<T>> work) {
    boolean observing = storeObserver != EphemraStoreObserver.NONE;
    long started = observing ? System.nanoTime() : 0;
    Future<SqlConnection> checkout;
    try {
      checkout = pool.getConnection();
    } catch (RuntimeException e) {
      checkout = Future.failedFuture(e);
    }
    return checkout.transform(
        got -> {
          long checkedOut = observing ? System.nanoTime() : 0;
          if (got.failed()) {
            if (observing) {
              report(operation, role, checkedOut - started, 0, got.cause());
            }
            return Future.failedFuture(got.cause());
          }
          SqlConnection connection = got.result();
          Future<T> ran;
          try {
            ran = work.apply(connection);
          } catch (RuntimeException e) {
            ran = Future.failedFuture(e);
          }
          return ran.transform(
              done -> {
                if (observing) {
                  report(operation, role, checkedOut - started, System.nanoTime() - checkedOut, done.cause());
                }
                // Given back whatever the statement's outcome; a failure to is the pool's, not the statement's
                return connection
                    .close()
                    .transform(
                        closed ->
                            done.succeeded()
                                ? Future.succeededFuture(done.result())
                                : Future.<T>failedFuture(done.cause()));
              });
        });
  }

  private void report(
      StoreStatement.Operation operation,
      StoreStatement.PoolRole role,
      long checkoutNanos,
      long queryNanos,
      @Nullable Throwable failure) {
    try {
      storeObserver.onStatement(
          new StoreStatement(
              operation,
              role,
              Duration.ofNanos(Math.max(0, checkoutNanos)),
              Duration.ofNanos(Math.max(0, queryNanos)),
              failure == null,
              failure));
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      logObserverFailure(e);
    }
  }

  /** Logs an observer's failure at most once a minute; a logger that throws is ignored too. */
  private void logObserverFailure(Throwable error) {
    try {
      long now = System.nanoTime();
      long last = observerFailureLogged.get();
      if (now - last >= OBSERVER_LOG_INTERVAL_NANOS && observerFailureLogged.compareAndSet(last, now)) {
        LOGGER.log(Level.WARNING, "An EphemraStoreObserver failed; ignored, and not logged again for a minute", error);
      }
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      // Logging failed too: the statement's outcome must stand
    }
  }

  private static <T> CompletableFuture<T> toCompletable(Future<T> future) {
    return future.toCompletionStage().toCompletableFuture();
  }

  /**
   * Runs a hook, on the transaction's Vert.x context, on {@code connection}; a hook that throws fails the
   * transaction. One that outlasts {@code timeout}, if given, has its connection closed, and the transaction fails with
   * a {@link TimeoutException} only once the connection is closed: see the class documentation.
   */
  private Future<Void> runHook(
      SqlConnection connection, @Nullable Duration timeout, Supplier<CompletableFuture<Void>> hook) {
    Context context = Vertx.currentContext();
    Promise<Void> closed = Promise.promise();
    if (timeout != null && context != null) {
      // Before the hook runs, so a close at any time is seen. Vert.x calls the close handler before it removes the
      // connection from the pool: completing inline would fail the transaction, and free a borrower to be handed the
      // closed connection. On the next turn, the removal is already submitted to the pool, which handles requests
      // in order, so no borrow made after this completes can get it
      connection.closeHandler(v -> context.runOnContext(ignored -> closed.tryComplete()));
    }
    CompletableFuture<Void> hookFuture;
    try {
      hookFuture = hook.get();
    } catch (RuntimeException e) {
      connection.closeHandler(null);
      return Future.failedFuture(e);
    }
    Future<Void> result =
        context != null ? Future.fromCompletionStage(hookFuture, context) : Future.fromCompletionStage(hookFuture);
    if (timeout == null || context == null) {
      // A transaction always runs its function on a context: without one there's no transaction to bound
      return result;
    }
    Promise<Void> outcome = Promise.promise();
    AtomicBoolean settled = new AtomicBoolean();
    // Both handlers run on the transaction's context
    long timer =
        context
            .owner()
            .setTimer(
                Math.max(1, timeout.toMillis()),
                id -> {
                  if (settled.compareAndSet(false, true)) {
                    // Only the close handler proves the connection closed. Until then the transaction stays open
                    close(connection, timeout);
                    closed
                        .future()
                        .onComplete(
                            v ->
                                outcome.fail(
                                    new TimeoutException(
                                        "hook took longer than " + timeout + "; its connection was closed")));
                  }
                });
    result.onComplete(
        ar -> {
          if (settled.compareAndSet(false, true)) {
            context.owner().cancelTimer(timer);
            connection.closeHandler(null);
            outcome.handle(ar);
          }
        });
    return outcome.future();
  }

  /**
   * Closes {@code connection} so that nothing queued on it afterwards reaches the server, and the server rolls back its
   * open transaction. If it can't be closed, nothing else is tried: a {@code KILL CONNECTION} on itself would commit
   * the transaction on Galera. The caller then keeps waiting for the close, so the connection stays out of the pool
   * until it closes otherwise.
   */
  private void close(SqlConnection connection, Duration timeout) {
    String failed =
        "a hook outlasted " + timeout + ", and its connection couldn't be closed: the operation is outstanding, and "
            + "the connection out of the pool, until it closes otherwise, e.g. by the idle timeout";
    try {
      closeConnection.apply(connection).onFailure(error -> LOGGER.log(Level.WARNING, failed, error));
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, failed, e);
    }
  }

  /**
   * A concurrent transaction won: retry the whole transaction. Also when a hook's statement reports it, e.g. a delete
   * hook writing an entity row that a concurrent membership change wrote first.
   */
  static boolean isConflict(Throwable err) {
    Throwable cause = unwrap(err);
    if (cause instanceof HiddenRollbackException) {
      // Rolled back, as by a conflict, unreported: on Galera, a conflict swallowed by a statement's close
      return true;
    }
    if (cause instanceof MySQLException) {
      int code = ((MySQLException) cause).getErrorCode();
      return code == ER_LOCK_DEADLOCK || code == ER_CHECKREAD;
    }
    return false;
  }

  /** A mark's node, marked or marker, no longer exists. */
  static boolean isNodeGone(Throwable err) {
    Throwable cause = unwrap(err);
    return cause instanceof MySQLException && ((MySQLException) cause).getErrorCode() == ER_NO_REFERENCED_ROW;
  }

  /** The error itself, not a {@link CompletionException} wrapping it, as a hook's dependent stage reports it. */
  private static Throwable unwrap(Throwable err) {
    Throwable cause = err;
    while (cause instanceof CompletionException && cause.getCause() != null) {
      cause = cause.getCause();
    }
    return cause;
  }

  static LocalDateTime toDb(Instant instant) {
    return LocalDateTime.ofInstant(instant.truncatedTo(ChronoUnit.MILLIS), ZoneOffset.UTC);
  }

  static Instant fromDb(LocalDateTime value) {
    return value.toInstant(ZoneOffset.UTC);
  }
}
