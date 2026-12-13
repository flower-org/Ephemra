package com.flower.ephemra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import org.junit.jupiter.api.Test;

public class EphemraConfigTest {
  @Test
  void defaultsMatchTheDesignDoc() {
    EphemraConfig config = EphemraConfig.DEFAULTS;
    assertEquals(Duration.ofSeconds(2), config.heartbeatInterval());
    assertEquals(Duration.ofSeconds(10), config.expiryThreshold());
    assertEquals(Duration.ofSeconds(1), config.tickInterval());
    assertEquals(Duration.ofSeconds(2), config.safetyMargin());
    assertEquals(1, config.minQuorum());
    assertEquals(Duration.ofSeconds(30), config.timestampTolerance());
    assertEquals(Duration.ofSeconds(60), config.tombstoneGrace());
    assertEquals(Duration.ofSeconds(8), config.localLossTimeout());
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
        IllegalArgumentException.class,
        () -> EphemraConfig.builder().tickInterval(Duration.ZERO).build());
    assertThrows(
        IllegalArgumentException.class, () -> EphemraConfig.builder().deleteBatchSize(0).build());
  }
}
