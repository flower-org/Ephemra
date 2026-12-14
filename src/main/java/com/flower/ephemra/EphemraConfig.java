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
 *   <li>{@code minQuorum}: lower bound on the quorum, however few voting nodes are live
 *   <li>{@code timestampTolerance}: how far timestamps may disagree with the reference time before it's an anomaly
 *   <li>{@code tombstoneGrace}: how long {@code EXPIRED} rows are kept before they're deleted
 *   <li>{@code deleteBatchSize}: maximum number of expired nodes deleted per transaction
 *   <li>{@code wrapUpTimeout}: how long a lost node's {@link EphemeralNodeListener#onLost} wrap-up may take before
 *     a new node is established anyway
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
    Duration tombstoneGrace,
    int deleteBatchSize,
    Duration wrapUpTimeout) {

  public static final EphemraConfig DEFAULTS = builder().build();

  public EphemraConfig {
    requirePositive(heartbeatInterval, "heartbeatInterval");
    requirePositive(expiryThreshold, "expiryThreshold");
    requirePositive(tickInterval, "tickInterval");
    requirePositive(safetyMargin, "safetyMargin");
    requirePositive(timestampTolerance, "timestampTolerance");
    requirePositive(tombstoneGrace, "tombstoneGrace");
    requirePositive(wrapUpTimeout, "wrapUpTimeout");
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
    if (deleteBatchSize < 1) {
      throw new IllegalArgumentException("deleteBatchSize must be at least 1");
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
        .tombstoneGrace(tombstoneGrace)
        .deleteBatchSize(deleteBatchSize)
        .wrapUpTimeout(wrapUpTimeout);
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
    private Duration tombstoneGrace = Duration.ofSeconds(60);
    private int deleteBatchSize = 100;
    private Duration wrapUpTimeout = Duration.ofSeconds(10);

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

    public Builder tombstoneGrace(Duration value) {
      tombstoneGrace = value;
      return this;
    }

    public Builder deleteBatchSize(int value) {
      deleteBatchSize = value;
      return this;
    }

    public Builder wrapUpTimeout(Duration value) {
      wrapUpTimeout = value;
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
          tombstoneGrace,
          deleteBatchSize,
          wrapUpTimeout);
    }
  }
}
