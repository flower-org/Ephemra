package com.flower.ephemra;

import java.time.Instant;

/**
 * A node that has just been transitioned to {@code EXPIRED}; passed to {@link ExpiryHook}s.
 *
 * <ul>
 *   <li>{@code voting}: whether the node was a voting node
 *   <li>{@code expiredBy}: the id of the voting node that performed the transition
 * </ul>
 */
public record ExpiredNode(
    String nodeId,
    String ownerEntityId,
    boolean voting,
    long heartbeatVersion,
    Instant expiredAt,
    String expiredBy) {}
