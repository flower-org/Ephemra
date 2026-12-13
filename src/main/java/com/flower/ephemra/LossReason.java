package com.flower.ephemra;

/** Why an ephemeral node was lost. */
public enum LossReason {
  /**
   * No heartbeat succeeded for {@code N - safetyMargin}, so the owner gave the node up before anyone else could
   * expire it. The row may still be {@code ACTIVE} until voting nodes expire it.
   */
  DEADLINE,
  /** A heartbeat matched no {@code ACTIVE} node: voting nodes expired it, or it was deleted. */
  EXPIRED,
  /** {@link EphemeralNode#close()} was called. */
  CLOSED
}
