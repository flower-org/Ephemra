package com.flower.ephemra.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.NodePolicy;
import com.flower.ephemra.WrapUpTimeoutPolicy;
import com.flower.ephemra.store.StoredPolicy;
import io.vertx.core.json.JsonObject;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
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
          .deleteHookVersion("claims-v2")
          .acceptsDeleteHookVersions(Set.of("claims-v1", ""))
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

  /** EPH-30: a voter reads only the policy's fields, and tells why it can't. */
  @Test
  void aPolicyIsReadFromTheCurrentFormat() {
    assertEquals(
        StoredPolicy.known(new NodePolicy(Duration.ofSeconds(20), Duration.ofSeconds(4), 3, "claims-v2")),
        ConfigJson.policy(ConfigJson.write(CUSTOM)));
  }

  /** Written from EPH-12 until EPH-30: no format, no delete hook versions. */
  @Test
  void anOlderFormatHasAnUnversionedPolicy() {
    String older = olderFormat(CUSTOM, object -> {});
    assertEquals(
        StoredPolicy.known(new NodePolicy(Duration.ofSeconds(20), Duration.ofSeconds(4), 3, "")),
        ConfigJson.policy(older));
    assertEquals(
        CUSTOM.toBuilder().deleteHookVersion("").acceptsDeleteHookVersions(Set.of()).build(),
        ConfigJson.read(older));

    // Its policy is known even if the rest is now rejected, e.g. a tick EPH-23 rejects
    String olderTick = olderFormat(CUSTOM, object -> object.put("tickInterval", "PT5S"));
    assertNull(ConfigJson.read(olderTick));
    assertEquals(StoredPolicy.Status.KNOWN, ConfigJson.policy(olderTick).status());
  }

  @Test
  void aPolicyThatCantBeReadIsMissingMalformedOrUnsupported() {
    assertEquals(StoredPolicy.missing(), ConfigJson.policy(null));

    String json = ConfigJson.write(CUSTOM);
    List<String> malformed =
        List.of(
            "not json",
            "[]",
            json.replace("\"expiryThreshold\":\"PT20S\",", ""),
            json.replace("\"safetyMargin\":\"PT4S\"", "\"safetyMargin\":\"PT20S\""),
            json.replace("\"minQuorum\":3", "\"minQuorum\":0"),
            json.replace("\"minQuorum\":3", "\"minQuorum\":1.9"),
            json.replace("\"safetyMargin\":\"PT4S\"", "\"safetyMargin\":4"),
            json.replace("\"deleteHookVersion\":\"claims-v2\",", ""),
            json.replace("\"policyFormat\":1", "\"policyFormat\":\"1\""),
            olderFormat(CUSTOM, object -> object.remove("minQuorum")));
    for (String bad : malformed) {
      assertEquals(StoredPolicy.Status.MALFORMED, ConfigJson.policy(bad).status(), bad);
    }

    // Without a format but with a field added with it, it isn't the older format: read as that, a versioned
    // policy would become unversioned, and deletable without its cleanup
    List<Consumer<JsonObject>> partlyOlder =
        List.of(
            object -> object.remove("policyFormat"),
            object -> {
              object.remove("policyFormat");
              object.remove("deleteHookVersion");
            },
            object -> {
              object.remove("policyFormat");
              object.remove("acceptsDeleteHookVersions");
            });
    for (Consumer<JsonObject> change : partlyOlder) {
      JsonObject object = new JsonObject(json);
      change.accept(object);
      String bad = object.encode();
      assertEquals(StoredPolicy.Status.MALFORMED, ConfigJson.policy(bad).status(), bad);
      assertNull(ConfigJson.read(bad), bad);
    }

    String later = json.replace("\"policyFormat\":1", "\"policyFormat\":2");
    assertEquals(StoredPolicy.Status.UNSUPPORTED, ConfigJson.policy(later).status());
    assertNull(ConfigJson.read(later));
  }

  private static String olderFormat(EphemraConfig config, Consumer<JsonObject> change) {
    JsonObject object = new JsonObject(ConfigJson.write(config));
    object.remove("policyFormat");
    object.remove("deleteHookVersion");
    object.remove("acceptsDeleteHookVersions");
    change.accept(object);
    return object.encode();
  }

  /** EPH-37: the largest config the builder accepts fits the schema's {@code TEXT} column, and reads back exactly. */
  @Test
  void theLargestConfigFitsItsColumn() {
    Set<String> accepted = new java.util.HashSet<>();
    for (int i = 0; i < EphemraConfig.MAX_ACCEPTED_DELETE_HOOK_VERSIONS; i++) {
      String index = String.valueOf(i);
      accepted.add("x".repeat(64 - index.length()) + index);
    }
    EphemraConfig largest =
        EphemraConfig.builder().deleteHookVersion("y".repeat(64)).acceptsDeleteHookVersions(accepted).build();
    String json = ConfigJson.write(largest);
    int bytes = json.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
    // About 4.5 KB: ASCII versions aren't escaped
    org.junit.jupiter.api.Assertions.assertTrue(bytes <= 65_535, bytes + " bytes");
    assertEquals(largest, ConfigJson.read(json));
    assertEquals(StoredPolicy.known(largest.policy()), ConfigJson.policy(json));
  }

  /** A stored version that isn't one, e.g. written by hand or corrupted, makes the policy malformed: withheld. */
  @Test
  void aStoredVersionThatIsntAsciiIsMalformed() {
    for (String version : List.of("v\u0416", "v?")) {
      JsonObject json = new JsonObject(ConfigJson.write(EphemraConfig.DEFAULTS)).put("deleteHookVersion", version);
      assertEquals(StoredPolicy.Status.MALFORMED, ConfigJson.policy(json.encode()).status(), version);
      assertNull(ConfigJson.read(json.encode()), version);
    }
  }
}
