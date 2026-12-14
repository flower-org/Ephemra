package com.flower.ephemra.store;

import com.flower.ephemra.DeleteHook;
import com.flower.ephemra.LossHook;
import com.flower.ephemra.LostNode;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Non-blocking storage for the Ephemra protocol. {@link com.flower.ephemra.mysql.MySqlEphemraStore} is the production implementation.
 * Every method returns immediately. Futures may complete on any thread, e.g. a database client's; Ephemra's
 * Flows continue on Flower's scheduler.
 *
 * @param <TX> the transaction type handed to {@link DeleteHook}s and {@link LossHook}s
 */
public interface EphemraStore<TX> {
  /** Creates the {@code ephemeral_entity} row if it doesn't exist. */
  CompletableFuture<Void> ensureEntity(String entityId);

  /** Inserts a new node at {@code heartbeat_version = 0}. */
  CompletableFuture<Void> insertNode(String nodeId, String ownerEntityId, boolean voting, Instant now);

  /**
   * Bumps the node's {@code heartbeat_version}.
   *
   * @return false if no row with this id was updated
   */
  CompletableFuture<Boolean> heartbeat(String nodeId, Instant now);

  /** Reads, in one statement and so from one snapshot, the records of {@code ephemeral_node} and all marks. */
  CompletableFuture<EphemeralNodesSnapshot> readEphemeralNodesSnapshot();

  /**
   * Inserts or replaces marks, keyed by {@code (markedNodeId, markerEntityId)}, each in its own statement: a mark that
   * can't be written doesn't stop the others. Fails, once all were tried, if any couldn't be written for a reason
   * other than a conflict.
   */
  CompletableFuture<Void> upsertMarks(List<NodeMark> marks);

  /**
   * In one transaction: if the node is still at the requested version and has at least {@code quorum} marks at that
   * version from {@code liveVoters}, runs {@code hook} and then deletes the node with its marks. The node is locked
   * first, so it's deleted, and its hook committed, exactly once.
   *
   * @return true if this call deleted the node; false if another voter did, the node heartbeated, or the quorum
   *     isn't met
   */
  CompletableFuture<Boolean> delete(DeleteRequest request, DeleteHook<TX> hook);

  /**
   * Deletes marks whose node no longer exists, or is at a different version.
   *
   * @return the number of marks deleted
   */
  CompletableFuture<Integer> deleteStaleMarks();

  /** Runs {@code hook} in a new transaction, committed if the hook's future completes normally. */
  CompletableFuture<Void> runLossHook(LostNode node, LossHook<TX> hook);
}
