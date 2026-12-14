package com.flower.ephemra;

/** Why an ephemeral node was lost. */
public enum LossReason {
  /**
   * No heartbeat succeeded for {@code N - safetyMargin}, so the owner abandoned the node before anyone else could
   * expire it. The row may still be {@code ACTIVE} until voting nodes expire it.
   */
  ABANDON,
  /** A heartbeat matched no {@code ACTIVE} row with this instance's id. */
  RECORD_NOT_FOUND,
  /** {@link EphemeralNode#close()} was called. */
  CLOSED
}
