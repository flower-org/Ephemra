package com.flower.ephemra;

import java.time.Duration;

/**
 * A node's group policy: the settings, stored with each of its instances, that decide how other voting nodes may
 * expire the instance. The rest of {@link EphemraConfig} is local. See docs/design.md#group-policy.
 *
 * <ul>
 *   <li>{@code expiryThreshold} and {@code safetyMargin}: the instance is valid until {@link #lossTimeout()},
 *     {@code N - safetyMargin}, after its last successful heartbeat; a voter mustn't delete it earlier
 *   <li>{@code minQuorum}: how many voters must agree to delete it, at least
 *   <li>{@code deleteHookVersion}: the cleanup contract its deleting voter's {@link StoreDeleteHook} must fulfil
 * </ul>
 */
public record NodePolicy(
    Duration expiryThreshold, Duration safetyMargin, int minQuorum, String deleteHookVersion) {
  public NodePolicy {
    if (expiryThreshold == null || expiryThreshold.isNegative() || expiryThreshold.isZero()) {
      throw new IllegalArgumentException("expiryThreshold must be positive");
    }
    if (safetyMargin == null || safetyMargin.isNegative() || safetyMargin.isZero()) {
      throw new IllegalArgumentException("safetyMargin must be positive");
    }
    if (safetyMargin.compareTo(expiryThreshold) >= 0) {
      throw new IllegalArgumentException("safetyMargin must be less than expiryThreshold");
    }
    if (minQuorum < 1) {
      throw new IllegalArgumentException("minQuorum must be at least 1");
    }
    if (deleteHookVersion == null || deleteHookVersion.length() > 64) {
      throw new IllegalArgumentException("deleteHookVersion must be set, at most 64 characters");
    }
  }

  /** {@code N - safetyMargin}: how long the instance stays valid after its last successful heartbeat was sent. */
  public Duration lossTimeout() {
    return expiryThreshold.minus(safetyMargin);
  }
}
