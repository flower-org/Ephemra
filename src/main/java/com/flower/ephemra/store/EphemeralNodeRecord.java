package com.flower.ephemra.store;

import com.flower.ephemra.EphemraConfig;
import java.time.Instant;
import javax.annotation.Nullable;

/**
 * A row of {@code ephemeral_node}, as read by an expiry sweep. {@code config} is the config the node's owner
 * inserted it with; null if the store couldn't read it, e.g. one written by an incompatible version.
 */
public record EphemeralNodeRecord(
    String nodeId,
    String ownerEntityId,
    boolean voting,
    long heartbeatVersion,
    Instant lastHeartbeatAt,
    @Nullable EphemraConfig config) {}
