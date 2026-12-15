package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Logic run in the transaction that inserts a new instance of a node, e.g. setting its owner entity's status to
 * {@code ONLINE}, so the status changes atomically with the membership.
 *
 * <p>Ephemra never creates or writes the owner entity: the node's owner entity id is your application's opaque id,
 * and the entity, if you keep one, is yours to create and retire. The hook decides what a missing owner means, e.g.
 * failing, so that a retired owner's node isn't established.
 *
 * <p>To keep a status in step with the node rows, the insert hook and the {@link StoreDeleteHook} must both write one
 * row of yours per entity, e.g. bump a version on your extension of {@code ephemeral_entity}, so that concurrent
 * membership changes of an entity conflict: by the row lock on one server, and by certification on Galera, where the
 * loser fails and is retried as a whole. Otherwise two last nodes deleted on different Galera members can each see
 * the other and leave the entity {@code ONLINE}: write skew. See "Entity membership" in docs/design.md.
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
public interface StoreInsertHook<TX> {
  CompletableFuture<Void> onInsert(TX tx, InsertedNode node);

  static <TX> StoreInsertHook<TX> none() {
    return (tx, node) -> CompletableFuture.completedFuture(null);
  }
}
