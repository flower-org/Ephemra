package com.flower.ephemra.store;

import com.flower.ephemra.ExpiryHook;
import com.flower.ephemra.NodeKind;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Non-blocking storage for the Ephemra protocol. {@link com.flower.ephemra.mysql.MySqlEphemraStore} is the production implementation.
 * Every method returns immediately. Futures may complete on any thread, e.g. a database client's; Ephemra's
 * Flows continue on Flower's scheduler.
 *
 * @param <TX> the transaction type handed to {@link ExpiryHook}s
 */
public interface EphemraStore<TX> {
  /** Creates the {@code ephemeral_entity} row if it doesn't exist. */
  CompletableFuture<Void> ensureEntity(String entityId);

  /** Inserts a new {@code ACTIVE} node at {@code heartbeat_version = 0}. */
  CompletableFuture<Void> insertNode(String nodeId, String ownerEntityId, NodeKind kind, Instant now);

  /**
   * Bumps {@code heartbeat_version} of an {@code ACTIVE} node.
   *
   * @return false if no {@code ACTIVE} node was updated, i.e. it was expired or deleted
   */
  CompletableFuture<Boolean> heartbeat(String nodeId, Instant now);

  CompletableFuture<List<ActiveNode>> readActiveNodes();

  CompletableFuture<List<NodeMark>> readMarks();

  /** Inserts or replaces marks, keyed by {@code (markedNodeId, markerEntityId)}. */
  CompletableFuture<Void> upsertMarks(List<NodeMark> marks);

  /**
   * Atomically transitions the node to {@code EXPIRED} if it is still {@code ACTIVE} at the requested
   * version and has at least {@code quorum} marks at that version from {@code liveHolders}, then runs
   * {@code hook} in the same transaction.
   *
   * @return true if this call performed the transition; false if another holder did, the node heartbeated,
   *     or the quorum isn't met
   */
  CompletableFuture<Boolean> expire(ExpireRequest request, ExpiryHook<TX> hook);

  /**
   * Deletes up to {@code limit} {@code EXPIRED} nodes whose {@code expired_at} is before
   * {@code expiredBefore}, together with their marks.
   *
   * @return the number of nodes deleted
   */
  CompletableFuture<Integer> deleteExpired(Instant expiredBefore, int limit);

  /**
   * Deletes marks whose node no longer exists, or is {@code ACTIVE} at a different version.
   *
   * @return the number of marks deleted
   */
  CompletableFuture<Integer> deleteStaleMarks();
}
