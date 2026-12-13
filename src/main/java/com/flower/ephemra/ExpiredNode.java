package com.flower.ephemra;

import java.time.Instant;

/** A node that has just been transitioned to {@code EXPIRED}; passed to {@link ExpiryHook}s. */
public record ExpiredNode(
    String nodeId,
    String ownerEntityId,
    NodeKind kind,
    long heartbeatVersion,
    Instant expiredAt,
    String expiredBy) {}
