package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Logic run when voting nodes delete a node they judged dead, e.g. an entity status change, or deleting the rows of
 * your tables that reference the node. Ephemra itself never writes the owner entity.
 *
 * <p>Runs inside the transaction that deletes the node, before the node's row is deleted, so rows referencing it can
 * be deleted first. All writes must go through {@code tx}. Each node is deleted in a transaction of its own: if the
 * returned future fails, only that node's transaction rolls back, and the node stays until a later tick.
 *
 * <p>The hook may be invoked multiple times for one node. Its transactional database changes commit atomically with
 * the node's deletion, at most once per node instance. On Galera, voters on different members can each lock the node
 * and run the hook, and certification commits only one of them; anywhere, a transaction that fails after the hook
 * ran, e.g. on a conflict or a foreign key, rolls it back, and a later tick runs it again. So side effects outside
 * {@code tx}, e.g. a notification, may happen more than once, or for a delete that never committed. For those, use a
 * transactional outbox: insert an event row through {@code tx}, and deliver it after the commit, independently and
 * deduplicated by the node id.
 *
 * <p>A deleted node doesn't mean its entity is gone. The owner may already run a new instance of the node (it gives
 * a node up locally before others delete it, and starts anew), or own other nodes. A hook that changes an entity's
 * status should check, within {@code tx}, that the entity has no other node. That's sound only if the hook first
 * writes a row of yours for the entity, as the {@link StoreInsertHook} does on every insert, so concurrent membership
 * changes are serialized, and then checks with a locking read, e.g. in the {@code UPDATE} itself: the transaction's
 * snapshot was taken before the hook, when the node was locked. With MariaDB's {@code innodb_snapshot_isolation}, the
 * first write fails with {@code ER_CHECKREAD} instead if a concurrent change committed meanwhile; the delete is then
 * retried on a later tick. See "Entity membership" in docs/design.md.
 *
 * <p>Must never block: with {@link com.flower.ephemra.mysql.MySqlEphemraStore} it runs on the Vert.x context of the
 * transaction. Long-running work should be started after the commit or queued, not done here.
 *
 * @param <TX> the store's transaction type; {@code io.vertx.sqlclient.SqlConnection} for MySQL
 */
@FunctionalInterface
public interface StoreDeleteHook<TX> {
  CompletableFuture<Void> onDelete(TX tx, DeletedNode node);

  /**
   * No cleanup: the default. A voting node with it may only delete unversioned instances: it can't have a
   * {@link EphemraConfig#deleteHookVersion()} or accept one, since it fulfils no cleanup contract.
   */
  @SuppressWarnings("unchecked")
  static <TX> StoreDeleteHook<TX> none() {
    return (StoreDeleteHook<TX>) NoStoreDeleteHook.INSTANCE;
  }
}
