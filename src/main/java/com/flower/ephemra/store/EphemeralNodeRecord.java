package com.flower.ephemra.store;

import java.time.Instant;

/** An {@code ACTIVE} row of {@code ephemeral_node}, as read by an expiry sweep. */
public record EphemeralNodeRecord(
    String nodeId,
    String ownerEntityId,
    boolean voting,
    long heartbeatVersion,
    Instant lastHeartbeatAt) {}
