package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Logic run when a node's instance is lost, on the node that lost it, e.g. releasing rows of your tables tied to
 * the instance.
 *
 * <p>Runs in a transaction Ephemra opens for it, which commits when the returned future completes. All writes must
 * go through {@code tx}. If the future fails, the transaction rolls back; the failure is logged and not retried.
 * Ephemra waits for the hook together with the listener's {@link EphemeralNodeListener#onLost wrap-up} before
 * establishing a new instance. The hook is bounded by {@link EphemraConfig#wrapUpTimeout()}: one that takes longer
 * fails, and its transaction rolls back; nothing it writes through {@code tx} afterwards takes effect. A node runs at
 * most {@link EphemraConfig#maxAbandonedOperations()} hook transactions at a time; under
 * {@link WrapUpTimeoutPolicy#CONTINUE}, ones left running past {@code wrapUpTimeout}, e.g. waiting for a
 * connection, count until they settle. At that limit, a lost instance's hook isn't run, and is counted in
 * {@link EphemeralNode#abandonedLossOperations()}.
 *
 * <p>Best effort: an instance is often lost because the database is unreachable ({@link LossReason#ABANDON}), and
 * then the hook fails or times out. Cleanup that must happen belongs in a {@link StoreDeleteHook}, which voting nodes
 * run when they delete the instance's row.
 *
 * <p>Must never block: with {@link com.flower.ephemra.mysql.MySqlEphemraStore} it runs on the Vert.x context of the
 * transaction. Long-running work should be started after the commit or queued, not done here.
 *
 * @param <TX> the store's transaction type; {@code io.vertx.sqlclient.SqlConnection} for MySQL
 */
@FunctionalInterface
public interface StoreLossHook<TX> {
  CompletableFuture<Void> onLost(TX tx, LostNode node);
}
