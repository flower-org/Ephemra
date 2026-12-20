package com.flower.ephemra.mysql;

import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.NodePolicy;
import com.flower.ephemra.WrapUpTimeoutPolicy;
import com.flower.ephemra.store.StoredPolicy;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * The JSON of {@code ephemeral_node.config}: a node's {@link EphemraConfig}, durations as ISO-8601 strings (e.g.
 * {@code "PT2.5S"}), exact to the nanosecond. Written once, with the instance. Other nodes read the whole config for
 * visibility, and its {@link NodePolicy} to decide how they may expire the instance.
 *
 * <p>{@code policyFormat} is the version of the policy fields' format, {@value #POLICY_FORMAT}. Configs written
 * before it existed have none, and neither delete hook version field: their policy is read from the fields they
 * have, with an empty, unversioned {@code deleteHookVersion}. One with either field but no format is malformed.
 */
final class ConfigJson {
  static final int POLICY_FORMAT = 1;

  private ConfigJson() {}

  static String write(EphemraConfig config) {
    return new JsonObject()
        .put("policyFormat", POLICY_FORMAT)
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
        .put("deleteHookVersion", config.deleteHookVersion())
        .put("acceptsDeleteHookVersions", new JsonArray(config.acceptsDeleteHookVersions().stream().sorted().toList()))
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
      boolean legacy = legacyFormat(object);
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
          .deleteHookVersion(legacy ? "" : string(object, "deleteHookVersion"))
          .acceptsDeleteHookVersions(legacy ? Set.of() : strings(object, "acceptsDeleteHookVersions"))
          .build();
    } catch (RuntimeException e) {
      return null;
    }
  }

  /**
   * The policy {@code json} describes. Reads only the policy's fields, so a config the rest of which this version
   * rejects, e.g. one predating a stricter validation rule, still has a known policy. Never fails.
   */
  static StoredPolicy policy(@Nullable String json) {
    if (json == null) {
      return StoredPolicy.missing();
    }
    JsonObject object;
    try {
      object = new JsonObject(json);
    } catch (RuntimeException e) {
      return StoredPolicy.malformed("not a JSON object: " + e.getMessage());
    }
    boolean legacy;
    try {
      legacy = legacyFormat(object);
    } catch (UnsupportedFormatException e) {
      return StoredPolicy.unsupported(String.valueOf(e.getMessage()));
    } catch (RuntimeException e) {
      return StoredPolicy.malformed(String.valueOf(e.getMessage()));
    }
    try {
      return StoredPolicy.known(
          new NodePolicy(
              duration(object, "expiryThreshold"),
              duration(object, "safetyMargin"),
              integer(object, "minQuorum"),
              legacy ? "" : string(object, "deleteHookVersion")));
    } catch (RuntimeException e) {
      return StoredPolicy.malformed(String.valueOf(e.getMessage()));
    }
  }

  /**
   * True for a config written before {@code policyFormat} existed, false for the current format. Legacy only if none
   * of the fields added with it is there: a delete hook version without a format would otherwise be read as
   * unversioned, and lose its cleanup contract.
   *
   * @throws UnsupportedFormatException for another format
   * @throws IllegalArgumentException for a config with some of those fields, but no format
   */
  private static boolean legacyFormat(JsonObject object) {
    if (!object.containsKey("policyFormat")) {
      for (String added : List.of("deleteHookVersion", "acceptsDeleteHookVersions")) {
        if (object.containsKey(added)) {
          throw new IllegalArgumentException(added + " without policyFormat");
        }
      }
      return true;
    }
    int format = integer(object, "policyFormat");
    if (format != POLICY_FORMAT) {
      throw new UnsupportedFormatException("policy format " + format + ", this version reads " + POLICY_FORMAT);
    }
    return false;
  }

  private static final class UnsupportedFormatException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    UnsupportedFormatException(String message) {
      super(message);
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

  private static Set<String> strings(JsonObject object, String key) {
    Object value = object.getValue(key);
    if (!(value instanceof JsonArray array)) {
      throw new IllegalArgumentException(key + " isn't an array: " + value);
    }
    Set<String> strings = new HashSet<>();
    for (Object element : array) {
      if (!(element instanceof String s) || !strings.add(s)) {
        throw new IllegalArgumentException(key + " isn't an array of distinct strings: " + value);
      }
    }
    return strings;
  }
}
