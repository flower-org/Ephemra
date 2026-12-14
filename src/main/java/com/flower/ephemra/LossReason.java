package com.flower.ephemra;

/** Why an ephemeral node was lost. */
public enum LossReason {
  /**
   * No heartbeat succeeded for {@code N - safetyMargin}, so the owner abandoned the node before voting nodes could
   * delete it. The row stays until they do.
   */
  ABANDON,
  /** A heartbeat matched no row with this instance's id. */
  RECORD_NOT_FOUND,
  /** {@link EphemeralNode#close()} was called. */
  CLOSED
}
