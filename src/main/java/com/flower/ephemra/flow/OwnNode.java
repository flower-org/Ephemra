package com.flower.ephemra.flow;

import com.flower.ephemra.Ephemra;
import com.flower.ephemra.NodeKind;
import java.util.concurrent.CompletableFuture;

/**
 * A node owned by this holder, kept alive by its {@link HeartbeatFlow}. Shared with {@link ExpirySweepFlow}, which
 * watches its holder node's {@link #ended} and reads {@link #lastSuccessSentNanos} for anomaly checks.
 */
public final class OwnNode {
  enum Outcome {
    /** The insert failed; the node never existed. */
    NOT_CREATED,
    /** No heartbeat succeeded for {@code N - safetyMargin}. */
    LOST_DEADLINE,
    /** A heartbeat matched no {@code ACTIVE} node: it was expired or deleted. */
    LOST_EXPIRED,
    /** {@link Ephemra#close()} stopped the heartbeats. */
    CLOSED
  }

  final String nodeId;
  final NodeKind kind;
  /** Monotonic send time of the last heartbeat (or insert) that succeeded. */
  volatile long lastSuccessSentNanos;
  /** Completes with the node id once it's inserted, or exceptionally if the insert fails. */
  final CompletableFuture<String> created = new CompletableFuture<>();
  /** Completes when its {@link HeartbeatFlow} stops; the node must not be relied on after that. */
  final CompletableFuture<Outcome> ended = new CompletableFuture<>();

  public OwnNode(String nodeId, NodeKind kind) {
    this.nodeId = nodeId;
    this.kind = kind;
  }

  /** Completes with the node id once it's inserted, or exceptionally if the insert fails. */
  public CompletableFuture<String> created() {
    return created;
  }

  @Override
  public String toString() {
    return kind + " node " + nodeId;
  }
}
