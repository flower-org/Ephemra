package com.flower.ephemra;

import java.time.Instant;

/**
 * An {@code EXPIRED} node: passed to {@link ExpiryHook}s when it has just been expired, and to {@link DeleteHook}s
 * when it's being deleted.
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
