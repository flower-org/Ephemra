package com.flower.ephemra.store;

import java.time.Instant;

/**
 * A row of {@code ephemeral_node_mark}: voting node {@code markerNodeId}'s vote that a node has been stalled at
 * {@code observedVersion} for {@code elapsedMs} of the marker's monotonic time.
 */
public record NodeMark(
    String markedNodeId,
    String markerNodeId,
    long observedVersion,
    long elapsedMs,
    Instant markedAt) {}
