package com.flower.ephemra.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.InsertedNode;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.StoreDeleteHook;
import com.flower.ephemra.StoreInsertHook;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.NodeMark;
import com.flower.mysql.transactions.RecordingObserver;
import com.flower.mysql.transactions.TransactionEvent;
import com.flower.mysql.transactions.TransactionObserver;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Each of the store's transactions reported with its label, without a database: pools whose connections are refused,
 * so every attempt fails at checkout, and is still reported, once.
 */
class MySqlEphemraStoreObserverTest {
  private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

  private Vertx vertx;
  private Pool refused;

  @BeforeEach
  void setUp() {
    vertx = Vertx.vertx();
    // Port 1 on the loopback: nothing listens there, so connecting is refused at once
    refused =
        MySQLBuilder.pool()
            .with(new PoolOptions().setMaxSize(1))
            .connectingTo(new MySQLConnectOptions().setHost("127.0.0.1").setPort(1))
            .using(vertx)
            .build();
  }

  @AfterEach
  void tearDown() throws Exception {
    refused.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
    vertx.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
  }

  @Test
  void eachTransactionReportsOneAttemptWithItsLabel() {
    RecordingObserver observer = new RecordingObserver();
    MySqlEphemraStore store = new MySqlEphemraStore(refused, refused, MySqlTables.DEFAULT, observer);
    EphemeralNodeRecord node = new EphemeralNodeRecord("n1", "A", false, 0, T0, EphemraConfig.DEFAULTS);

    assertFails(
        store.insertNode(new InsertedNode("n1", "A", false, EphemraConfig.DEFAULTS), T0, StoreInsertHook.none()));
    assertFails(store.delete(new DeleteRequest(node, List.of("v1"), 1, "v1"), StoreDeleteHook.none()));
    assertFails(
        store.runLossHook(
            new LostNode("n1", "A", false, LossReason.ABANDON), (tx, lost) -> CompletableFuture.completedFuture(null)));

    assertEquals(
        List.of(MySqlEphemraStore.OP_INSERT_NODE, MySqlEphemraStore.OP_DELETE_NODE, MySqlEphemraStore.OP_LOSS_HOOK),
        observer.operations());
    for (TransactionEvent event : observer.events()) {
      assertEquals(TransactionEvent.Outcome.NOT_STARTED, event.outcome(), event.toString());
      assertEquals(TransactionEvent.ConnectionDisposition.NOT_ACQUIRED, event.connection(), event.toString());
    }
  }

  /**
   * Each single statement reported with its operation and pool: the checkout failed, so there was no query, and the
   * caller gets the checkout's failure.
   */
  @Test
  void eachStatementReportsItsOperationAndPool() {
    List<EphemraStoreObserver.StoreStatement> statements = new CopyOnWriteArrayList<>();
    MySqlEphemraStore store =
        new MySqlEphemraStore(
            refused,
            refused,
            MySqlTables.DEFAULT,
            TransactionObserver.NONE,
            new EphemraStoreObserver() {
              @Override
              public void onStatement(StoreStatement event) {
                statements.add(event);
              }
            });

    assertFails(store.heartbeat("n1", T0));
    assertFails(store.readEphemeralNodesSnapshot());
    assertFails(store.upsertMark(new NodeMark("n1", "v1", 0, 5000, T0)));

    assertEquals(
        List.of(
            EphemraStoreObserver.StoreStatement.Operation.HEARTBEAT,
            EphemraStoreObserver.StoreStatement.Operation.SNAPSHOT,
            EphemraStoreObserver.StoreStatement.Operation.MARK),
        statements.stream().map(EphemraStoreObserver.StoreStatement::operation).toList());
    assertEquals(
        List.of(
            EphemraStoreObserver.StoreStatement.PoolRole.HEARTBEAT,
            EphemraStoreObserver.StoreStatement.PoolRole.SWEEP,
            EphemraStoreObserver.StoreStatement.PoolRole.SWEEP),
        statements.stream().map(EphemraStoreObserver.StoreStatement::pool).toList());
    for (EphemraStoreObserver.StoreStatement statement : statements) {
      assertFalse(statement.succeeded(), statement.toString());
      assertNotNull(statement.failure(), statement.toString());
      assertEquals(Duration.ZERO, statement.query(), "no connection, no query");
    }
  }

  /** A store observer that throws: the caller still gets the statement's own outcome. */
  @Test
  void aStoreObserverThatThrowsChangesNothing() {
    MySqlEphemraStore store =
        new MySqlEphemraStore(
            refused,
            refused,
            MySqlTables.DEFAULT,
            TransactionObserver.NONE,
            new EphemraStoreObserver() {
              @Override
              public void onStatement(StoreStatement event) {
                throw new IllegalStateException("the observer's own failure");
              }
            });
    ExecutionException e =
        assertThrows(ExecutionException.class, () -> store.heartbeat("n1", T0).get(30, TimeUnit.SECONDS));
    assertFalse(
        String.valueOf(e.getCause().getMessage()).contains("the observer's own failure"), String.valueOf(e.getCause()));
  }

  private static void assertFails(CompletableFuture<?> future) {
    assertThrows(ExecutionException.class, () -> future.get(30, TimeUnit.SECONDS));
  }
}
