package com.flower.ephemra;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nullable;

/**
 * An ephemeral node, kept alive until it's closed. Created with {@link Ephemra#node}.
 *
 * <p>It's a sequence of instances, each a row with a new id. Ephemra establishes one and heartbeats it. When
 * anything goes wrong, the instance is lost: the {@link EphemeralNodeListener} is told, and Ephemra starts anew
 * with a new one. A lost instance is never revived, since voting nodes may already have deleted it.
 *
 * <p>A voting node also runs an expiry sweep: it marks other nodes that stopped heartbeating, and deletes them once
 * a quorum of live voting nodes agrees. Each voting node has one vote.
 *
 * <p>Ephemra can't stop a paused process (a long GC pause, a frozen VM) from acting on an instance it has already
 * lost, before the listener is told: protect resources with fencing; see "Guarantees and fencing" in
 * docs/design.md. {@link #isCurrent} narrows that window, but can't close it.
 */
public interface EphemeralNode {
  /** The entity that owns this node, e.g. a process or a service instance. */
  String ownerEntityId();

  /** Whether this node votes on expiring other nodes. */
  boolean voting();

  /**
   * The id of the currently established instance; null while (re-)establishing, from the moment {@link #close()} is
   * called or the node fails, or once its local loss deadline has passed. From then on voting nodes may delete it at any time, even if the loss hasn't been
   * reported yet, e.g. right after the process was frozen.
   */
  @Nullable
  String currentNodeId();

  /**
   * Whether {@code nodeId} is the currently established instance, within its local loss deadline, and close hasn't
   * been requested. Check it right before acting as that instance; it doesn't replace fencing, since the process may be paused right after.
   */
  boolean isCurrent(String nodeId);

  /**
   * How long the current instance stays valid locally if no further heartbeat succeeds: the time left to its
   * local loss deadline. Zero while no instance is established, from the moment {@link #close()} is called or the
   * node fails, or once the deadline has passed.
   */
  Duration remainingValidity();

  /**
   * Completes with the id of the currently established instance, if it's within its local loss deadline, or else of
   * the next one to be established. Fails at once if close was already requested or the node failed, and otherwise
   * if the node is closed or fails first. It's an event: the instance can expire
   * right after; check {@link #isCurrent} before acting as it. It's completed outside Ephemra's locks, so a non-async
   * continuation may call into any node, e.g. close it.
   */
  CompletableFuture<String> established();

  /** Database operations this node's heartbeats abandoned: inserts and heartbeats; see {@link AbandonedOperations}. */
  AbandonedOperations abandonedHeartbeatOperations();

  /**
   * Combined counts for snapshot reads, marks and deletes. At most one read and
   * {@link EphemraConfig#maxAbandonedOperations()} writes can be outstanding. Empty for a non-voter.
   */
  AbandonedOperations abandonedSweepOperations();

  /**
   * This node's {@link StoreLossHook} transactions. {@code outstanding}: running now, at most
   * {@link EphemraConfig#maxAbandonedOperations()}; at that limit, a lost instance's hook isn't run, and counts as
   * withheld, since it's best effort. {@code abandoned}: those still running when the wrap-up stopped waiting for
   * them, under {@link WrapUpTimeoutPolicy#CONTINUE}. {@link WrapUpTimeoutPolicy#KEEP_WAITING} waits for each one,
   * so it runs at most one at a time, and abandons and withholds none.
   */
  AbandonedOperations abandonedLossOperations();

  /**
   * Voting nodes: whether the expiry sweep actually contributes votes, not only heartbeats; see
   * {@link SweepHealth}.
   */
  SweepHealth sweepHealth();

  /**
   * Voting nodes: the config of every instance in the last snapshot the sweep read, this node's own included, in
   * the snapshot's order; empty before the first read, and for a non-voting node, which reads none. Voters judge
   * each node by the group policy stored with it, not by its whole config; see {@link EphemraConfig#policy()}.
   */
  List<NodeConfig> lastSeenConfigs();

  /**
   * Stops this node: if an instance is established, the listener is told it's {@link LossReason#CLOSED lost}. The
   * instance is withdrawn as soon as close is called: from then on {@link #currentNodeId()} is null,
   * {@link #isCurrent} false, {@link #remainingValidity()} zero, and {@link #established()} fails, though the
   * listener's wrap-up still gets the id, and an {@code onEstablished} queued just before may still arrive. The
   * row is left in the database for voting nodes to delete. Close wins over an instance not yet published, even if
   * its insert has already succeeded: it's never established, {@code onEstablished} isn't called for it, and
   * {@link #established()} fails.
   *
   * @return completes once the node has stopped, after the listener's wrap-up; fails if the node had failed (see
   *     {@link EphemeralNodeListener#onFailed})
   */
  CompletableFuture<Void> close();
}
