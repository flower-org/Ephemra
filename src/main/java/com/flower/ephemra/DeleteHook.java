package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Logic run when an expired node is deleted, e.g. deleting the rows of your tables that reference it.
 *
 * <p>Runs inside the transaction that deletes the node, on the voting node that deletes it, before the node's row
 * is deleted, so rows referencing it can be deleted first. It commits atomically with the delete and runs exactly
 * once per node. All writes must go through {@code tx}. Nodes are deleted in batches, one transaction per batch: if
 * the returned future fails, the batch's transaction rolls back and its nodes stay {@code EXPIRED} until a later
 * tick.
 *
 * <p>Must never block: with {@link com.flower.ephemra.mysql.MySqlEphemraStore} it runs on the Vert.x context of the
 * transaction. Long-running work should be started after the commit or queued, not done here.
 *
 * @param <TX> the store's transaction type; {@code io.vertx.sqlclient.SqlConnection} for MySQL
 */
@FunctionalInterface
public interface DeleteHook<TX> {
  CompletableFuture<Void> onDelete(TX tx, ExpiredNode node);

  static <TX> DeleteHook<TX> none() {
    return (tx, node) -> CompletableFuture.completedFuture(null);
  }
}
