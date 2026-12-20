package com.flower.ephemra.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.WrapUpTimeoutPolicy;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

public class ConfigJsonTest {
  private static final EphemraConfig CUSTOM =
      EphemraConfig.builder()
          .heartbeatInterval(Duration.ofMillis(1500))
          .expiryThreshold(Duration.ofSeconds(20))
          .tickInterval(Duration.ofSeconds(1))
          .safetyMargin(Duration.ofSeconds(4))
          .minQuorum(3)
          .timestampTolerance(Duration.ofMinutes(1))
          .wrapUpTimeout(Duration.ofSeconds(7))
          .sweepTimeout(Duration.ofSeconds(6))
          .wrapUpTimeoutPolicy(WrapUpTimeoutPolicy.CONTINUE)
          .maxAbandonedOperations(4)
          .build();

  @Test
  void aConfigIsReadBackAsWritten() {
    assertEquals(CUSTOM, ConfigJson.read(ConfigJson.write(CUSTOM)));
    assertEquals(EphemraConfig.DEFAULTS, ConfigJson.read(ConfigJson.write(EphemraConfig.DEFAULTS)));
  }

  /** Exact to the nanosecond: a rounded config could hide a real difference between nodes. */
  @Test
  void durationsKeepTheirPrecision() {
    List<Duration> ticks =
        List.of(Duration.ofNanos(500_000), Duration.ofNanos(1_500_000), Duration.ofNanos(2_000_000_001));
    for (Duration tick : ticks) {
      EphemraConfig config = CUSTOM.toBuilder().tickInterval(tick).build();
      assertEquals(config, ConfigJson.read(ConfigJson.write(config)), tick.toString());
    }
  }

  @Test
  void unknownFieldsAreIgnored() {
    String json = ConfigJson.write(CUSTOM);
    assertEquals(CUSTOM, ConfigJson.read(json.substring(0, json.length() - 1) + ",\"futureSetting\":1}"));
  }

  @Test
  void anUnreadableConfigIsNull() {
    String json = ConfigJson.write(CUSTOM);
    assertNull(ConfigJson.read(null));
    assertNull(ConfigJson.read("not json"));
    assertNull(ConfigJson.read("[]"));
    assertNull(ConfigJson.read(json.replace("\"minQuorum\":3,", "")), "a missing field");
    assertNull(ConfigJson.read(json.replace("CONTINUE", "RETRY")), "an unknown policy");
    assertNull(ConfigJson.read(json.replace("\"minQuorum\":3", "\"minQuorum\":\"three\"")), "a wrong type");
    assertNull(ConfigJson.read(json.replace("\"minQuorum\":3", "\"minQuorum\":0")), "an invalid config");
    assertNull(
        ConfigJson.read(json.replace("\"tickInterval\":\"PT1S\"", "\"tickInterval\":\"PT5S\"")),
        "a tick longer than the safety margin, which earlier versions accepted (EPH-23)");
    assertNull(ConfigJson.read(json.replace("\"minQuorum\":3", "\"minQuorum\":1.9")), "a fraction");
    assertNull(ConfigJson.read(json.replace("\"minQuorum\":3", "\"minQuorum\":4294967297")), "out of int range");
    assertNull(ConfigJson.read(json.replace("\"PT1S\"", "1000")), "a duration that isn't a string");
    assertNull(ConfigJson.read(json.replace("\"PT1S\"", "\"1 second\"")), "a duration that isn't ISO-8601");
  }
}
