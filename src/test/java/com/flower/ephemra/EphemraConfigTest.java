package com.flower.ephemra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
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
}
