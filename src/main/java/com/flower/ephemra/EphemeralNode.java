package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;
import javax.annotation.Nullable;

/**
 * An ephemeral node, kept alive until it's closed. Created with {@link Ephemra#node}.
 *
 * <p>It's a sequence of incarnations, each a row with a new id. Ephemra establishes one and heartbeats it. When
 * anything goes wrong, the incarnation is lost: the {@link EphemeralNodeListener} is told, and Ephemra starts anew
 * with a new one. A lost incarnation is never revived, since voting nodes may already have acted on its expiry.
 *
 * <p>A voting node also runs an expiry sweep: it marks other nodes that stopped heartbeating, and expires them once
 * a quorum of live voting nodes agrees. Each voting node has one vote.
 */
public interface EphemeralNode {
  /** The entity that owns this node, e.g. a process or a service instance. */
  String ownerEntityId();

  /** Whether this node votes on expiring other nodes. */
  boolean voting();

  /** The id of the currently established incarnation, or null while (re-)establishing or after close. */
  @Nullable
  String currentNodeId();

  /**
   * Completes with the id of the currently established incarnation, or of the next one to be established. Fails if
   * the node is closed first.
   */
  CompletableFuture<String> established();

  /**
   * Stops this node: if an incarnation is established, the listener is told it's {@link LossReason#CLOSED lost}. The
   * row is left in the database for voting nodes to expire.
   *
   * @return completes once the node has stopped, after the listener's wrap-up
   */
  CompletableFuture<Void> close();
}
