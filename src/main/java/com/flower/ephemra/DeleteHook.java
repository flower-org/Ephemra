package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Logic run when voting nodes delete a node they judged dead, e.g. an entity status change, or deleting the rows of
 * your tables that reference the node.
 *
 * <p>Runs inside the transaction that deletes the node, on the one voting node that deletes it, before the node's row
 * is deleted, so rows referencing it can be deleted first. It commits atomically with the delete and runs exactly
 * once per node. All writes must go through {@code tx}. Each node is deleted in a transaction of its own: if the
 * returned future fails, only that node's transaction rolls back, and the node stays until a later tick.
 *
 * <p>A deleted node doesn't mean its entity is gone. The owner may already run a new instance of the node (it gives
 * a node up locally before others delete it, and starts anew), or own other nodes. A hook that changes an entity's
 * status should check, within {@code tx}, that the entity has no other node. That's sound because the transaction
 * first writes the entity's row, as every insert of its nodes does, so concurrent membership changes are serialized;
 * set the status on insert with an {@link InsertHook}.
 *
 * <p>Must never block: with {@link com.flower.ephemra.mysql.MySqlEphemraStore} it runs on the Vert.x context of the
 * transaction. Long-running work should be started after the commit or queued, not done here.
 *
 * @param <TX> the store's transaction type; {@code io.vertx.sqlclient.SqlConnection} for MySQL
 */
@FunctionalInterface
public interface DeleteHook<TX> {
  CompletableFuture<Void> onDelete(TX tx, DeletedNode node);

  static <TX> DeleteHook<TX> none() {
    return (tx, node) -> CompletableFuture.completedFuture(null);
  }
}
