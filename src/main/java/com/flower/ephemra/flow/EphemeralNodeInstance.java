package com.flower.ephemra.flow;

import com.flower.ephemra.LossReason;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One instance of an ephemeral node: a row with its own id, heartbeated by the node's {@link HeartbeatFlow} until
 * it's lost. A voting node's {@link ExpirySweepFlow} votes as its current instance, and watches {@link #ended}.
 */
final class EphemeralNodeInstance {
  final String nodeId;
  /** Monotonic send time of the last heartbeat (or insert) that succeeded. */
  final AtomicLong lastSuccessSentNanos = new AtomicLong();
  /** Completes when the instance is lost; it must not be relied on after that. */
  final CompletableFuture<LossReason> ended = new CompletableFuture<>();

  EphemeralNodeInstance(String nodeId) {
    this.nodeId = nodeId;
  }

  @Override
  public String toString() {
    return "node " + nodeId;
  }
}
