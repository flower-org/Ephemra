package com.flower.ephemra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Set;
import org.junit.jupiter.api.Test;

public class EphemraConfigTest {
  @Test
  void defaultsMatchTheDesignDoc() {
    EphemraConfig config = EphemraConfig.DEFAULTS;
    assertEquals(Duration.ofSeconds(3), config.heartbeatInterval());
    assertEquals(Duration.ofSeconds(10), config.expiryThreshold());
    assertEquals(Duration.ofSeconds(2), config.tickInterval());
    assertEquals(Duration.ofSeconds(3), config.safetyMargin());
    assertEquals(1, config.minQuorum());
    assertEquals(Duration.ofSeconds(30), config.timestampTolerance());
    assertEquals(Duration.ofSeconds(7), config.localLossTimeout());
    assertEquals(Duration.ofSeconds(10), config.wrapUpTimeout());
    assertEquals(Duration.ofSeconds(5), config.sweepTimeout());
    assertEquals(WrapUpTimeoutPolicy.KEEP_WAITING, config.wrapUpTimeoutPolicy());
    assertEquals(2, config.maxAbandonedOperations());
    assertEquals("", config.deleteHookVersion());
    assertEquals(Set.of(), config.acceptsDeleteHookVersions());
  }

  @Test
  void theGroupPolicyIsTheSettingsOthersJudgeTheNodeBy() {
    EphemraConfig config =
        EphemraConfig.builder()
            .expiryThreshold(Duration.ofSeconds(30))
            .heartbeatInterval(Duration.ofSeconds(15))
            .minQuorum(2)
            .deleteHookVersion("claims-v2")
            .sweepTimeout(Duration.ofSeconds(9))
            .build();
    assertEquals(new NodePolicy(Duration.ofSeconds(30), Duration.ofSeconds(3), 2, "claims-v2"), config.policy());
    assertEquals(Duration.ofSeconds(27), config.policy().lossTimeout());
  }

  /** The constructor from before EPH-30 still works, unversioned. */
  @Test
  void theEarlierConstructorIsUnversioned() {
    EphemraConfig d = EphemraConfig.DEFAULTS;
    EphemraConfig config =
        new EphemraConfig(
            d.heartbeatInterval(),
            d.expiryThreshold(),
            d.tickInterval(),
            d.safetyMargin(),
            d.minQuorum(),
            d.timestampTolerance(),
            d.wrapUpTimeout(),
            d.sweepTimeout(),
            d.wrapUpTimeoutPolicy(),
            d.maxAbandonedOperations());
    assertEquals(d, config);
  }

  @Test
  void aVoterAcceptsItsOwnDeleteHookVersionAndTheOnesItLists() {
    EphemraConfig config =
        EphemraConfig.builder().deleteHookVersion("v2").acceptsDeleteHookVersions(Set.of("v1")).build();
    assertTrue(config.acceptsDeleteHookVersion("v2"));
    assertTrue(config.acceptsDeleteHookVersion("v1"));
    assertFalse(config.acceptsDeleteHookVersion("v3"));
    assertFalse(config.acceptsDeleteHookVersion(""), "unversioned nodes only if listed");
    assertFalse(config.acceptsDeleteHookVersion("*"), "no patterns");
    assertFalse(config.acceptsDeleteHookVersion("V2"), "exactly");

    assertTrue(EphemraConfig.DEFAULTS.acceptsDeleteHookVersion(""));
    assertFalse(EphemraConfig.DEFAULTS.acceptsDeleteHookVersion("v1"));

    String tooLong = "v".repeat(65);
    assertThrows(IllegalArgumentException.class, () -> EphemraConfig.builder().deleteHookVersion(tooLong).build());
    assertThrows(
        IllegalArgumentException.class,
        () -> EphemraConfig.builder().acceptsDeleteHookVersions(Set.of(tooLong)).build());
  }

  @Test
  void retryDelayDoublesFromHeartbeatIntervalUpToExpiryThreshold() {
    EphemraConfig config = EphemraConfig.DEFAULTS;
    assertEquals(Duration.ofSeconds(3), config.retryDelay(1));
    assertEquals(Duration.ofSeconds(6), config.retryDelay(2));
    assertEquals(Duration.ofSeconds(10), config.retryDelay(3));
    assertEquals(Duration.ofSeconds(10), config.retryDelay(4));
    assertEquals(Duration.ofSeconds(10), config.retryDelay(1000));
  }

  @Test
  void rejectsInconsistentSettings() {
    assertThrows(
        IllegalArgumentException.class,
        () -> EphemraConfig.builder().safetyMargin(Duration.ofSeconds(10)).build());
    assertThrows(
        IllegalArgumentException.class,
        () -> EphemraConfig.builder().heartbeatInterval(Duration.ofSeconds(8)).build());
    assertThrows(
        IllegalArgumentException.class, () -> EphemraConfig.builder().minQuorum(0).build());
    assertThrows(
        IllegalArgumentException.class, () -> EphemraConfig.builder().maxAbandonedOperations(0).build());
    assertThrows(
        IllegalArgumentException.class, () -> EphemraConfig.builder().maxAbandonedOperations(-1).build());
    assertEquals(1, EphemraConfig.builder().maxAbandonedOperations(1).build().maxAbandonedOperations());
    assertThrows(
        IllegalArgumentException.class,
        () -> EphemraConfig.builder().tickInterval(Duration.ZERO).build());
    assertThrows(
        IllegalArgumentException.class,
        () -> EphemraConfig.builder().wrapUpTimeout(Duration.ZERO).build());
    assertThrows(
        IllegalArgumentException.class,
        () -> EphemraConfig.builder().sweepTimeout(Duration.ZERO).build());
  }

  /** EPH-23: a tick firing early after a clock jump, plus drift (N / 1000), must fit in the safety margin. */
  @Test
  void theTickAndDriftMustFitInTheSafetyMargin() {
    // Review 4's example: a 5 s tick with the default 3 s margin and 10 s expiry
    assertThrows(
        IllegalArgumentException.class,
        () -> EphemraConfig.builder().tickInterval(Duration.ofSeconds(5)).build());
    // T = safetyMargin leaves nothing for drift
    assertThrows(
        IllegalArgumentException.class,
        () -> EphemraConfig.builder().tickInterval(Duration.ofSeconds(3)).build());
    // Drift over N = 10 s is 10 ms
    Duration limit = Duration.ofSeconds(3).minusMillis(10);
    assertEquals(limit, EphemraConfig.builder().tickInterval(limit).build().tickInterval());
    assertThrows(
        IllegalArgumentException.class,
        () -> EphemraConfig.builder().tickInterval(limit.plusNanos(1)).build());
    // Drift grows with N
    EphemraConfig.Builder longExpiry =
        EphemraConfig.builder().expiryThreshold(Duration.ofSeconds(100)).safetyMargin(Duration.ofSeconds(3));
    assertEquals(
        Duration.ofMillis(2900), longExpiry.tickInterval(Duration.ofMillis(2900)).build().tickInterval());
    assertThrows(
        IllegalArgumentException.class, () -> longExpiry.tickInterval(Duration.ofMillis(2901)).build());
    // Drift is rounded up: (10 s + 1 ns) / 1000 is just over 10 ms, so a 2.010 s margin is too small for a 2 s tick
    EphemraConfig.Builder fractional =
        EphemraConfig.builder().expiryThreshold(Duration.ofSeconds(10).plusNanos(1)).tickInterval(Duration.ofSeconds(2));
    assertThrows(
        IllegalArgumentException.class, () -> fractional.safetyMargin(Duration.ofMillis(2010)).build());
    assertEquals(
        Duration.ofMillis(2010).plusNanos(1),
        fractional.safetyMargin(Duration.ofMillis(2010).plusNanos(1)).build().safetyMargin());
  }

  /** EPH-36: versions are ASCII, so they're stored exactly in any character set. */
  @Test
  void deleteHookVersionsAreAscii() {
    for (String version : java.util.List.of("", "v2", "claims-v2", "A.b_c-9", "x".repeat(64))) {
      assertEquals(version, EphemraConfig.builder().deleteHookVersion(version).build().deleteHookVersion());
      assertTrue(
          EphemraConfig.builder().acceptsDeleteHookVersions(Set.of(version)).build()
              .acceptsDeleteHookVersion(version));
      assertEquals(version, new NodePolicy(Duration.ofSeconds(10), Duration.ofSeconds(3), 1, version)
          .deleteHookVersion());
    }
    // A latin1 database would store vЖ and v😀 as v?, and the driver sends a lone surrogate as ?
    for (String version :
        java.util.List.of(
            "v\u0416", "v\uD83D\uDE00", "v\uD83D", "v?", "v 2", "v/2", "v\u00e9", "x".repeat(65))) {
      assertThrows(
          IllegalArgumentException.class,
          () -> EphemraConfig.builder().deleteHookVersion(version).build(),
          version);
      assertThrows(
          IllegalArgumentException.class,
          () -> EphemraConfig.builder().acceptsDeleteHookVersions(Set.of("v1", version)).build(),
          version);
      assertThrows(
          IllegalArgumentException.class,
          () -> new NodePolicy(Duration.ofSeconds(10), Duration.ofSeconds(3), 1, version),
          version);
    }
  }

  /** EPH-37: a bounded number of accepted versions, so the stored config fits its column. */
  @Test
  void aVoterAcceptsABoundedNumberOfVersions() {
    Set<String> most = new java.util.HashSet<>();
    for (int i = 0; i < EphemraConfig.MAX_ACCEPTED_DELETE_HOOK_VERSIONS; i++) {
      most.add("v" + i);
    }
    assertEquals(most, EphemraConfig.builder().acceptsDeleteHookVersions(most).build().acceptsDeleteHookVersions());
    most.add("one-too-many");
    assertThrows(
        IllegalArgumentException.class, () -> EphemraConfig.builder().acceptsDeleteHookVersions(most).build());
  }
}
