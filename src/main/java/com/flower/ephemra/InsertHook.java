package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Logic run in the transaction that inserts a new instance of a node, e.g. setting its owner entity's status to
 * {@code ONLINE}, so the status changes atomically with the membership.
 *
 * <p>The same transaction creates the owner's entity row, or bumps its {@code membership_version}; the transaction
 * that deletes a node bumps it too, before its {@link DeleteHook}. So every change of an entity's membership writes
 * that one row, and concurrent changes are serialized: by its row lock on one server, and by certification on Galera,
 * where the loser fails and is retried as a whole. A status derived from the entity's node rows inside these
 * transactions can't go stale, e.g. two last nodes deleted on different Galera members can't both see the other
 * and leave the entity {@code ONLINE}. See "Entity membership" in docs/design.md.
 *
 * <p>If the returned future fails, or takes longer than {@code N - safetyMargin}, the transaction rolls back: there's
 * no row, and the attempt counts as failed and is retried with a new instance. All writes must go through
 * {@code tx}.
 *
 * <p>It runs when the row is inserted, not when the instance is established: an insert handled after the local loss
 * deadline is never established, and voters delete its row, running the delete hook.
 *
 * <p>Must never block: with {@link com.flower.ephemra.mysql.MySqlEphemraStore} it runs on the Vert.x context of the
 * transaction.
 *
 * @param <TX> the store's transaction type; {@code io.vertx.sqlclient.SqlConnection} for MySQL
 */
@FunctionalInterface
public interface InsertHook<TX> {
  CompletableFuture<Void> onInsert(TX tx, InsertedNode node);

  static <TX> InsertHook<TX> none() {
    return (tx, node) -> CompletableFuture.completedFuture(null);
  }
}
