package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Logic run when a node's instance is lost, on the node that lost it, e.g. releasing rows of your tables tied to
 * the instance.
 *
 * <p>Runs in a transaction Ephemra opens for it, which commits when the returned future completes. All writes must
 * go through {@code tx}. If the future fails, the transaction rolls back; the failure is logged and not retried.
 * Ephemra waits for the hook together with the listener's {@link EphemeralNodeListener#onLost wrap-up}, at most
 * {@link EphemraConfig#wrapUpTimeout()}, before establishing a new instance; a transaction that takes longer may
 * still commit after that.
 *
 * <p>Best effort: an instance is often lost because the database is unreachable ({@link LossReason#ABANDON}), and
 * then the hook fails or times out. Cleanup that must happen belongs in an {@link ExpiryHook} or a
 * {@link DeleteHook}, which voting nodes run when they expire and delete the instance's row.
 *
 * <p>Must never block: with {@link com.flower.ephemra.mysql.MySqlEphemraStore} it runs on the Vert.x context of the
 * transaction. Long-running work should be started after the commit or queued, not done here.
 *
 * @param <TX> the store's transaction type; {@code io.vertx.sqlclient.SqlConnection} for MySQL
 */
@FunctionalInterface
public interface LossHook<TX> {
  CompletableFuture<Void> onLost(TX tx, LostNode node);
}
