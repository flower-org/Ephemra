package com.flower.ephemra.flow;

import com.flower.ephemra.LossReason;
import java.util.concurrent.CompletableFuture;

/**
 * One incarnation of an ephemeral node: a row with its own id, heartbeated by the node's {@link HeartbeatFlow} until
 * it's lost. A voting node's {@link ExpirySweepFlow} votes as its current incarnation, and watches {@link #ended}.
 */
final class Incarnation {
  final String nodeId;
  /** Monotonic send time of the last heartbeat (or insert) that succeeded. */
  volatile long lastSuccessSentNanos;
  /** Completes when the incarnation is lost; it must not be relied on after that. */
  final CompletableFuture<LossReason> ended = new CompletableFuture<>();

  Incarnation(String nodeId) {
    this.nodeId = nodeId;
  }

  @Override
  public String toString() {
    return "node " + nodeId;
  }
}
