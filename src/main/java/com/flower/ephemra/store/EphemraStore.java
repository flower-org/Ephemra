package com.flower.ephemra.store;

import com.flower.ephemra.DeleteHook;
import com.flower.ephemra.InsertHook;
import com.flower.ephemra.InsertedNode;
import com.flower.ephemra.LossHook;
import com.flower.ephemra.LostNode;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;

/**
 * Non-blocking storage for the Ephemra protocol. {@link com.flower.ephemra.mysql.MySqlEphemraStore} is the production implementation.
 * Every method returns immediately. Futures may complete on any thread, e.g. a database client's; Ephemra's
 * Flows continue on Flower's scheduler.
 *
 * @param <TX> the transaction type handed to {@link DeleteHook}s and {@link LossHook}s
 */
public interface EphemraStore<TX> {
  /**
   * In one transaction: creates the owner's {@code ephemeral_entity} row, or bumps its {@code membership_version};
   * inserts the node at {@code heartbeat_version = 0}; and runs {@code hook}. Rolls back if any of them fails.
   * Writing the entity row serializes the change with every other change of the entity's membership; see
   * {@link InsertHook}.
   */
  CompletableFuture<Void> insertNode(InsertedNode node, Instant now, InsertHook<TX> hook);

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
   * version from {@code liveVoters}, bumps its owner entity's {@code membership_version}, runs {@code hook}, and
   * then deletes the node with its marks: marks on it, and marks by it as a voter. The node is locked first, so it's
   * deleted, and its hook committed, exactly once. Writing the entity row serializes the delete with every other
   * change of the entity's membership; see {@link InsertHook}.
   *
   * @return true if this call deleted the node; false if another voter did, the node heartbeated, or the quorum
   *     isn't met
   */
  CompletableFuture<Boolean> delete(DeleteRequest request, DeleteHook<TX> hook);

  /** Runs {@code hook} in a new transaction, committed if the hook's future completes normally. */
  CompletableFuture<Void> runLossHook(LostNode node, LossHook<TX> hook);
}
