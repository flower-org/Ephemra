package com.flower.ephemra;

import java.time.Duration;

/**
 * Protocol timing and quorum settings. See docs/design.md#configuration.
 *
 * <ul>
 *   <li>{@code heartbeatInterval}: {@code H}: how often owners heartbeat each node
 *   <li>{@code expiryThreshold}: {@code N}: stall time before a voting node marks a node, and after which it stops
 *     counting another voting node as live
 *   <li>{@code tickInterval}: {@code T}: pause between the end of one expiry sweep tick and the start of the next
 *   <li>{@code safetyMargin}: an owner gives up a node after {@code N - safetyMargin} without a successful heartbeat
 *   <li>{@code minQuorum}: lower bound on the quorum, however few voting nodes are live. The quorum is a majority of
 *     the voters the deleting voter sees as live, so with 1, a single erroneous voter can delete nodes alone; 2 or
 *     more, with voting nodes in independent processes, is recommended in production. See docs/design.md#2-check
 *   <li>{@code timestampTolerance}: how far timestamps may disagree with the reference time before it's an anomaly
 *   <li>{@code wrapUpTimeout}: how long a lost instance's {@link EphemeralNodeListener#onLost} wrap-up may take
 *     before {@code wrapUpTimeoutPolicy} applies; also bounds the {@link StoreLossHook}
 *   <li>{@code wrapUpTimeoutPolicy}: whether to keep waiting for a wrap-up past {@code wrapUpTimeout}, or establish
 *     a new instance anyway; see {@link WrapUpTimeoutPolicy}
 *   <li>{@code sweepTimeout}: how long one expiry sweep operation (the read, one mark, one delete with its
 *     {@link StoreDeleteHook}) may take before the sweep abandons it and goes on
 *   <li>{@code maxAbandonedOperations}: how many database operations each of a node's Flows (its heartbeats, its
 *     expiry sweep) may have abandoned and still running; past that, it issues no new one until one of them
 *     completes. Also bounds a node's running {@link StoreLossHook} transactions, which can
 *     accumulate under {@link WrapUpTimeoutPolicy#CONTINUE}: past it, a lost instance's hook isn't run. Abandoning a wait doesn't cancel the query, so this bounds the load a node adds to a degraded
 *     database. At least 1. It relies on the connection idle timeout to fail operations stuck on a dead connection; see
 *     {@link AbandonedOperations}
 * </ul>
 *
 * <p>Failed attempts to establish a node are retried after {@code H}, doubling up to {@code N}.
 */
public record EphemraConfig(
    Duration heartbeatInterval,
    Duration expiryThreshold,
    Duration tickInterval,
    Duration safetyMargin,
    int minQuorum,
    Duration timestampTolerance,
    Duration wrapUpTimeout,
    Duration sweepTimeout,
    WrapUpTimeoutPolicy wrapUpTimeoutPolicy,
    int maxAbandonedOperations) {

  public static final EphemraConfig DEFAULTS = builder().build();

  public EphemraConfig {
    requirePositive(heartbeatInterval, "heartbeatInterval");
    requirePositive(expiryThreshold, "expiryThreshold");
    requirePositive(tickInterval, "tickInterval");
    requirePositive(safetyMargin, "safetyMargin");
    requirePositive(timestampTolerance, "timestampTolerance");
    requirePositive(wrapUpTimeout, "wrapUpTimeout");
    requirePositive(sweepTimeout, "sweepTimeout");
    if (wrapUpTimeoutPolicy == null) {
      throw new IllegalArgumentException("wrapUpTimeoutPolicy must be set");
    }
    if (safetyMargin.compareTo(expiryThreshold) >= 0) {
      throw new IllegalArgumentException("safetyMargin must be less than expiryThreshold");
    }
    if (heartbeatInterval.compareTo(expiryThreshold.minus(safetyMargin)) >= 0) {
      throw new IllegalArgumentException(
          "heartbeatInterval must be less than expiryThreshold - safetyMargin, "
              + "or owners give up their nodes between heartbeats");
    }
    if (minQuorum < 1) {
      throw new IllegalArgumentException("minQuorum must be at least 1");
    }
    if (maxAbandonedOperations < 1) {
      // At 0 a Flow would withhold every operation, even the first, and never reach the database
      throw new IllegalArgumentException("maxAbandonedOperations must be at least 1");
    }
  }

  /** {@code N - safetyMargin}: how long an owner may go without a successful heartbeat. */
  public Duration localLossTimeout() {
    return expiryThreshold.minus(safetyMargin);
  }

  /** Delay before retry number {@code failures} of establishing a node: {@code H}, doubling up to {@code N}. */
  public Duration retryDelay(int failures) {
    Duration delay = heartbeatInterval;
    for (int i = 1; i < failures && delay.compareTo(expiryThreshold) < 0; i++) {
      delay = delay.multipliedBy(2);
    }
    return delay.compareTo(expiryThreshold) < 0 ? delay : expiryThreshold;
  }

  public static Builder builder() {
    return new Builder();
  }

  public Builder toBuilder() {
    return new Builder()
        .heartbeatInterval(heartbeatInterval)
        .expiryThreshold(expiryThreshold)
        .tickInterval(tickInterval)
        .safetyMargin(safetyMargin)
        .minQuorum(minQuorum)
        .timestampTolerance(timestampTolerance)
        .wrapUpTimeout(wrapUpTimeout)
        .sweepTimeout(sweepTimeout)
        .wrapUpTimeoutPolicy(wrapUpTimeoutPolicy)
        .maxAbandonedOperations(maxAbandonedOperations);
  }

  private static void requirePositive(Duration value, String name) {
    if (value == null || value.isNegative() || value.isZero()) {
      throw new IllegalArgumentException(name + " must be positive");
    }
  }

  public static final class Builder {
    private Duration heartbeatInterval = Duration.ofSeconds(3);
    private Duration expiryThreshold = Duration.ofSeconds(10);
    private Duration tickInterval = Duration.ofSeconds(2);
    private Duration safetyMargin = Duration.ofSeconds(3);
    private int minQuorum = 1;
    private Duration timestampTolerance = Duration.ofSeconds(30);
    private Duration wrapUpTimeout = Duration.ofSeconds(10);
    private Duration sweepTimeout = Duration.ofSeconds(5);
    private WrapUpTimeoutPolicy wrapUpTimeoutPolicy = WrapUpTimeoutPolicy.KEEP_WAITING;
    private int maxAbandonedOperations = 2;

    private Builder() {}

    public Builder heartbeatInterval(Duration value) {
      heartbeatInterval = value;
      return this;
    }

    public Builder expiryThreshold(Duration value) {
      expiryThreshold = value;
      return this;
    }

    public Builder tickInterval(Duration value) {
      tickInterval = value;
      return this;
    }

    public Builder safetyMargin(Duration value) {
      safetyMargin = value;
      return this;
    }

    public Builder minQuorum(int value) {
      minQuorum = value;
      return this;
    }

    public Builder timestampTolerance(Duration value) {
      timestampTolerance = value;
      return this;
    }

    public Builder wrapUpTimeout(Duration value) {
      wrapUpTimeout = value;
      return this;
    }

    public Builder sweepTimeout(Duration value) {
      sweepTimeout = value;
      return this;
    }

    public Builder wrapUpTimeoutPolicy(WrapUpTimeoutPolicy value) {
      wrapUpTimeoutPolicy = value;
      return this;
    }

    public Builder maxAbandonedOperations(int value) {
      maxAbandonedOperations = value;
      return this;
    }

    public EphemraConfig build() {
      return new EphemraConfig(
          heartbeatInterval,
          expiryThreshold,
          tickInterval,
          safetyMargin,
          minQuorum,
          timestampTolerance,
          wrapUpTimeout,
          sweepTimeout,
          wrapUpTimeoutPolicy,
          maxAbandonedOperations);
    }
  }
}
