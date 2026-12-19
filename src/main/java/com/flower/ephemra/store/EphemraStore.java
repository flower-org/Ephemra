package com.flower.ephemra.store;

import com.flower.ephemra.InsertedNode;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.StoreDeleteHook;
import com.flower.ephemra.StoreInsertHook;
import com.flower.ephemra.StoreLossHook;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Non-blocking storage for the Ephemra protocol. {@link com.flower.ephemra.mysql.MySqlEphemraStore} is the production implementation.
 * Every method returns immediately. Futures may complete on any thread, e.g. a database client's; Ephemra's
 * Flows continue on Flower's scheduler.
 *
 * @param <TX> the transaction type handed to {@link StoreDeleteHook}s and {@link StoreLossHook}s
 */
public interface EphemraStore<TX> {
  /**
   * In one transaction: inserts the node at {@code heartbeat_version = 0}, and runs {@code hook}. Rolls back if
   * either fails. Never reads or writes the owner entity: {@code ownerEntityId} is an opaque application id; see
   * {@link StoreInsertHook}.
   */
  CompletableFuture<Void> insertNode(InsertedNode node, Instant now, StoreInsertHook<TX> hook);

  /**
   * {@link #insertNode(InsertedNode, Instant, StoreInsertHook)}, failing with a
   * {@link java.util.concurrent.TimeoutException} if the hook takes longer than {@code hookTimeout}. See
   * {@link #runLossHook(LostNode, StoreLossHook, Duration)} for what a store must guarantee then.
   */
  default CompletableFuture<Void> insertNode(
      InsertedNode node, Instant now, StoreInsertHook<TX> hook, Duration hookTimeout) {
    return insertNode(node, now, (tx, n) -> withTimeout(hook.onInsert(tx, n), hookTimeout));
  }

  /**
   * Bumps the node's {@code heartbeat_version}.
   *
   * @return false if no row with this id was updated
   */
  CompletableFuture<Boolean> heartbeat(String nodeId, Instant now);

  /** Reads, in one statement and so from one snapshot, the records of {@code ephemeral_node} and all marks. */
  CompletableFuture<EphemeralNodesSnapshot> readEphemeralNodesSnapshot();

  /**
   * Inserts or replaces one mark, keyed by {@code (markedNodeId, markerNodeId)}.
   *
   * @return false if it wasn't written because of a conflict, or because its marked or marker node is gone: a mark
   *     exists only while both its nodes do
   */
  CompletableFuture<Boolean> upsertMark(NodeMark mark);

  /**
   * In one transaction: if the node is still at the requested version and has at least {@code quorum} marks at that
   * version from {@code liveVoters}, runs {@code hook}, and then deletes the node with its marks: marks on it, and
   * marks by it as a voter. The node is locked first, so it's deleted, and its hook's changes committed with it, at
   * most once; the hook itself may run in transactions that don't commit. Never reads or writes the owner entity; see
   * {@link StoreDeleteHook}.
   *
   * @return true if this call deleted the node; false if another voter did, the node heartbeated, the quorum isn't
   *     met, or a concurrent transaction won a conflict, also one reported by the hook's statements
   */
  CompletableFuture<Boolean> delete(DeleteRequest request, StoreDeleteHook<TX> hook);

  /**
   * {@link #delete(DeleteRequest, StoreDeleteHook)}, failing with a {@link java.util.concurrent.TimeoutException} if
   * the hook takes longer than {@code hookTimeout}. See {@link #runLossHook(LostNode, StoreLossHook, Duration)} for
   * what a store must guarantee then.
   */
  default CompletableFuture<Boolean> delete(DeleteRequest request, StoreDeleteHook<TX> hook, Duration hookTimeout) {
    return delete(request, (tx, n) -> withTimeout(hook.onDelete(tx, n), hookTimeout));
  }

  /** Runs {@code hook} in a new transaction, committed if the hook's future completes normally. */
  CompletableFuture<Void> runLossHook(LostNode node, StoreLossHook<TX> hook);

  /**
   * {@link #runLossHook(LostNode, StoreLossHook)}, failing with a {@link java.util.concurrent.TimeoutException} if
   * the hook takes longer than {@code hookTimeout}.
   *
   * <p>A hook that times out may still be running, and still hold {@code tx}. Once its transaction has failed, nothing
   * the hook does through {@code tx} may take effect: no statement may commit on its own, or run in a later
   * transaction. Rolling back isn't enough where {@code TX} is a pooled connection: the hook's later statements would
   * commit on their own, or join the next borrower's transaction (EPH-22). Such a store must override these methods,
   * as {@link com.flower.ephemra.mysql.MySqlEphemraStore} does; the defaults only fail the hook's future, which is
   * enough for a store whose transactions don't outlive their failure.
   */
  default CompletableFuture<Void> runLossHook(LostNode node, StoreLossHook<TX> hook, Duration hookTimeout) {
    return runLossHook(node, (tx, n) -> withTimeout(hook.onLost(tx, n), hookTimeout));
  }

  /** {@code hookFuture}, failed if it hasn't completed within {@code timeout}; the hook isn't stopped. */
  private static <T> CompletableFuture<T> withTimeout(CompletableFuture<T> hookFuture, Duration timeout) {
    return hookFuture.copy().orTimeout(timeout.toNanos(), TimeUnit.NANOSECONDS);
  }
}
