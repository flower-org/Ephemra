package com.flower.ephemra.store;

import com.flower.ephemra.EphemraConfig;
import java.time.Instant;
import javax.annotation.Nullable;

/**
 * A row of {@code ephemeral_node}, as read by an expiry sweep.
 *
 * <ul>
 *   <li>{@code config}: the config the node's owner inserted it with; null if the store couldn't read it, e.g. one
 *     written by an incompatible version. For visibility only
 *   <li>{@code policy}: the owner's group policy, which decides how voters may expire the node. It may be known even
 *     if {@code config} isn't, e.g. from an older format whose policy fields are readable
 * </ul>
 */
public record EphemeralNodeRecord(
    String nodeId,
    String ownerEntityId,
    boolean voting,
    long heartbeatVersion,
    Instant lastHeartbeatAt,
    @Nullable EphemraConfig config,
    StoredPolicy policy) {
  /** A record whose policy is {@code config}'s, or missing without one. */
  public EphemeralNodeRecord(
      String nodeId,
      String ownerEntityId,
      boolean voting,
      long heartbeatVersion,
      Instant lastHeartbeatAt,
      @Nullable EphemraConfig config) {
    this(
        nodeId,
        ownerEntityId,
        voting,
        heartbeatVersion,
        lastHeartbeatAt,
        config,
        config == null ? StoredPolicy.missing() : StoredPolicy.known(config.policy()));
  }
}
