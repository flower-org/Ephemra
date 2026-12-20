package com.flower.ephemra;

import java.time.Duration;
import java.util.Set;

/**
 * Protocol timing and quorum settings. See docs/design.md#configuration.
 *
 * <ul>
 *   <li>{@code heartbeatInterval}: {@code H}: how often owners heartbeat each node. A failed heartbeat is retried
 *     sooner, from {@code H / 20} up, with backoff and jitter; see docs/design.md#keeping-a-node-alive
 *   <li>{@code expiryThreshold}: {@code N}: stall time before a voting node marks a node, and after which it stops
 *     counting another voting node as live
 *   <li>{@code tickInterval}: {@code T}: pause between the end of one expiry sweep tick and the start of the next.
 *     With {@code N / 1000} for clock drift, at most {@code safetyMargin}: see docs/design.md#1-mark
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
 *   <li>{@code maxAbandonedOperations}: the limit on abandoned inserts and heartbeats still running. The same limit
 *     applies separately to marks and deletes together. Snapshot reads have their own fixed limit of one. Also
 *     bounds a node's running {@link StoreLossHook} transactions, which can accumulate under
 *     {@link WrapUpTimeoutPolicy#CONTINUE}: past it, a lost instance's hook isn't run. Abandoning a wait doesn't
 *     cancel the query, so this bounds the load a node adds to a degraded database. At least 1.
 *     It relies on the connection idle timeout to fail operations stuck on a dead connection; see
 *     {@link AbandonedOperations}
 *   <li>{@code deleteHookVersion}: the version of the cleanup contract this node's instances require of the voter
 *     that deletes them, and that this node's own {@link StoreDeleteHook} fulfils if it votes. Opaque, compared
 *     exactly; at most 64 ASCII letters, digits, {@code .}, {@code _} and {@code -}, so it's stored exactly
 *     in any character set. Empty, the default, means unversioned: any voter with an empty version may
 *     delete the instance, including one that left the delete hook out. See docs/design.md#delete-hook-versions
 *   <li>{@code acceptsDeleteHookVersions}: further versions this node's delete hook can also clean up, e.g. the
 *     previous one during a migration. Local: only this voter accepts them; a voter of such a version doesn't
 *     accept this node's. Compared exactly, without patterns; at most {@link #MAX_ACCEPTED_DELETE_HOOK_VERSIONS},
 *     each like {@code deleteHookVersion}
 * </ul>
 *
 * <p>{@code expiryThreshold}, {@code safetyMargin}, {@code minQuorum} and {@code deleteHookVersion} are the node's
 * {@linkplain #policy() group policy}: stored with each instance, they decide how other voting nodes may expire it.
 * The others are local: they only decide what this node does.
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
    int maxAbandonedOperations,
    String deleteHookVersion,
    Set<String> acceptsDeleteHookVersions) {

  public static final EphemraConfig DEFAULTS = builder().build();

  /**
   * The most {@code acceptsDeleteHookVersions} a config may have: with each version at most 64 ASCII characters,
   * the stored config stays well within its {@code TEXT} column's 65,535 bytes (EPH-37).
   */
  public static final int MAX_ACCEPTED_DELETE_HOOK_VERSIONS = 64;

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
    if (tickInterval.plus(maxClockDrift(expiryThreshold)).compareTo(safetyMargin) > 0) {
      throw new IllegalArgumentException(
          "tickInterval + expiryThreshold / " + DRIFT_DIVISOR + " must be at most safetyMargin: a sweep tick "
              + "firing early after a clock jump, plus clock drift, must not use up the margin by which "
              + "owners give their nodes up before voters can delete them");
    }
    if (minQuorum < 1) {
      throw new IllegalArgumentException("minQuorum must be at least 1");
    }
    if (maxAbandonedOperations < 1) {
      // At 0 a Flow would withhold every operation, even the first, and never reach the database
      throw new IllegalArgumentException("maxAbandonedOperations must be at least 1");
    }
    requireVersion(deleteHookVersion, "deleteHookVersion");
    if (acceptsDeleteHookVersions == null) {
      throw new IllegalArgumentException("acceptsDeleteHookVersions must be set");
    }
    if (acceptsDeleteHookVersions.size() > MAX_ACCEPTED_DELETE_HOOK_VERSIONS) {
      // So the stored config always fits its column (EPH-37)
      throw new IllegalArgumentException(
          "acceptsDeleteHookVersions must have at most " + MAX_ACCEPTED_DELETE_HOOK_VERSIONS + " versions: "
              + acceptsDeleteHookVersions.size());
    }
    for (String version : acceptsDeleteHookVersions) {
      requireVersion(version, "acceptsDeleteHookVersions");
    }
    acceptsDeleteHookVersions = Set.copyOf(acceptsDeleteHookVersions);
  }

  /** The constructor before delete hook versions: unversioned, accepting no other version. */
  public EphemraConfig(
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
    this(
        heartbeatInterval,
        expiryThreshold,
        tickInterval,
        safetyMargin,
        minQuorum,
        timestampTolerance,
        wrapUpTimeout,
        sweepTimeout,
        wrapUpTimeoutPolicy,
        maxAbandonedOperations,
        "",
        Set.of());
  }

  /** This node's group policy: the settings that decide how other voting nodes may expire its instances. */
  public NodePolicy policy() {
    return new NodePolicy(expiryThreshold, safetyMargin, minQuorum, deleteHookVersion);
  }

  /** Whether this node, voting, may delete an instance that requires {@code version}: its own, or one it accepts. */
  public boolean acceptsDeleteHookVersion(String version) {
    return deleteHookVersion.equals(version) || acceptsDeleteHookVersions.contains(version);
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
        .maxAbandonedOperations(maxAbandonedOperations)
        .deleteHookVersion(deleteHookVersion)
        .acceptsDeleteHookVersions(acceptsDeleteHookVersions);
  }

  /**
   * {@code N / 1000}: the drift between two nodes' monotonic clocks over {@code N} that the margin allows for,
   * i.e. their rates may differ by at most 1000 ppm. This is a requirement on the environment, not something
   * Ephemra can check or that every clock discipline guarantees: e.g. chrony slews a clock by up to 83,333 ppm by
   * default. See docs/design.md#1-mark.
   */
  private static final long DRIFT_DIVISOR = 1000;

  /** {@code N / 1000}, rounded up: a safety bound mustn't come out smaller than the inequality it stands for. */
  private static Duration maxClockDrift(Duration expiryThreshold) {
    Duration drift = expiryThreshold.dividedBy(DRIFT_DIVISOR);
    return drift.multipliedBy(DRIFT_DIVISOR).compareTo(expiryThreshold) < 0 ? drift.plusNanos(1) : drift;
  }

  private static void requireVersion(String version, String name) {
    DeleteHookVersions.check(version, name);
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
    private String deleteHookVersion = "";
    private Set<String> acceptsDeleteHookVersions = Set.of();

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

    public Builder deleteHookVersion(String value) {
      deleteHookVersion = value;
      return this;
    }

    public Builder acceptsDeleteHookVersions(Set<String> value) {
      acceptsDeleteHookVersions = value;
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
          maxAbandonedOperations,
          deleteHookVersion,
          acceptsDeleteHookVersions);
    }
  }
}
