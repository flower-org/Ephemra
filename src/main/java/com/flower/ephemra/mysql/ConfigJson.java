package com.flower.ephemra.mysql;

import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.WrapUpTimeoutPolicy;
import io.vertx.core.json.JsonObject;
import java.time.Duration;
import javax.annotation.Nullable;

/**
 * The JSON of {@code ephemeral_node.config}: a node's {@link EphemraConfig}, durations as ISO-8601 strings (e.g.
 * {@code "PT2.5S"}), exact to the nanosecond. Written once, with the instance; other nodes only read it, for
 * visibility.
 */
final class ConfigJson {
  private ConfigJson() {}

  static String write(EphemraConfig config) {
    return new JsonObject()
        .put("heartbeatInterval", config.heartbeatInterval().toString())
        .put("expiryThreshold", config.expiryThreshold().toString())
        .put("tickInterval", config.tickInterval().toString())
        .put("safetyMargin", config.safetyMargin().toString())
        .put("minQuorum", config.minQuorum())
        .put("timestampTolerance", config.timestampTolerance().toString())
        .put("wrapUpTimeout", config.wrapUpTimeout().toString())
        .put("sweepTimeout", config.sweepTimeout().toString())
        .put("wrapUpTimeoutPolicy", config.wrapUpTimeoutPolicy().name())
        .put("maxAbandonedOperations", config.maxAbandonedOperations())
        .encode();
  }

  /**
   * The config {@code json} describes; null if it doesn't describe a valid one exactly, e.g. one written by an
   * incompatible version, or with a value of the wrong type or out of range. Never fails: a peer's config is only
   * informational, and mustn't stop a sweep.
   */
  @Nullable
  static EphemraConfig read(@Nullable String json) {
    if (json == null) {
      return null;
    }
    try {
      JsonObject object = new JsonObject(json);
      return EphemraConfig.builder()
          .heartbeatInterval(duration(object, "heartbeatInterval"))
          .expiryThreshold(duration(object, "expiryThreshold"))
          .tickInterval(duration(object, "tickInterval"))
          .safetyMargin(duration(object, "safetyMargin"))
          .minQuorum(integer(object, "minQuorum"))
          .timestampTolerance(duration(object, "timestampTolerance"))
          .wrapUpTimeout(duration(object, "wrapUpTimeout"))
          .sweepTimeout(duration(object, "sweepTimeout"))
          .wrapUpTimeoutPolicy(WrapUpTimeoutPolicy.valueOf(string(object, "wrapUpTimeoutPolicy")))
          .maxAbandonedOperations(integer(object, "maxAbandonedOperations"))
          .build();
    } catch (RuntimeException e) {
      return null;
    }
  }

  private static Duration duration(JsonObject object, String key) {
    return Duration.parse(string(object, key));
  }

  /** Only a JSON integer within int range: JsonObject's getters would narrow e.g. 1.9 or 2^32 + 1 to 1. */
  private static int integer(JsonObject object, String key) {
    Object value = object.getValue(key);
    if (value instanceof Integer i) {
      return i;
    }
    if (value instanceof Long l && l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) {
      return l.intValue();
    }
    throw new IllegalArgumentException(key + " isn't an int: " + value);
  }

  private static String string(JsonObject object, String key) {
    Object value = object.getValue(key);
    if (value instanceof String s) {
      return s;
    }
    throw new IllegalArgumentException(key + " isn't a string: " + value);
  }
}
