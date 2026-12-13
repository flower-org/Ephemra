package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Logic run when a node expires, e.g. an entity status change.
 *
 * <p>Runs inside the transaction that performs the {@code ACTIVE -> EXPIRED} transition, on the one voting node
 * that won it, so it commits atomically with the transition and runs exactly once. All writes must go
 * through {@code tx}. If the returned future fails, the transaction rolls back and the node stays
 * {@code ACTIVE} until a later tick.
 *
 * <p>An expired node doesn't mean its entity is gone. The owner may already run a new incarnation of the node (it
 * gives a node up locally before others expire it, and starts anew), or own other nodes. A hook that changes an
 * entity's status should check, within {@code tx}, that the entity has no other {@code ACTIVE} node.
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
