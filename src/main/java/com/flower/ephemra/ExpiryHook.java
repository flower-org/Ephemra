package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Application logic run when a node expires, e.g. an entity status change.
 *
 * <p>Runs inside the transaction that performs the {@code ACTIVE -> EXPIRED} transition, on the one holder
 * that won it, so it commits atomically with the transition and runs exactly once. All writes must go
 * through {@code tx}. If the returned future fails, the transaction rolls back and the node stays
 * {@code ACTIVE} until a later tick.
 *
 * <p>Must never block: with {@link com.flower.ephemra.mysql.MySqlEphemraStore} it runs on the Vert.x context of the transaction. Long-running
 * work should be started after the commit or queued, not done here.
 *
 * @param <TX> the store's transaction type; {@code io.vertx.sqlclient.SqlConnection} for MySQL
 */
@FunctionalInterface
public interface ExpiryHook<TX> {
  CompletableFuture<Void> onExpired(TX tx, ExpiredNode node);

  static <TX> ExpiryHook<TX> none() {
    return (tx, node) -> CompletableFuture.completedFuture(null);
  }
}
