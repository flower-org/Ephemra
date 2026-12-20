package com.flower.ephemra;

import javax.annotation.Nullable;

/**
 * A reported protocol anomaly. Anomalies are never silently corrected; see docs/design.md#anomaly-reporting.
 *
 * <ul>
 *   <li>{@code type}: what went wrong
 *   <li>{@code nodeId}: the node concerned
 *   <li>{@code suspectNodeId}: the node whose clock or behaviour is suspect: the node itself for its heartbeat
 *     timestamps, the voting node that marked it for marks, or null when unknown
 *   <li>{@code detail}: a human-readable description
 * </ul>
 */
public record Anomaly(Type type, String nodeId, @Nullable String suspectNodeId, String detail) {
  public enum Type {
    /** A timestamp is ahead of the observing voter's reference time by more than the tolerance. */
    FUTURE_TIMESTAMP,
    /**
     * A mark's {@code marked_at} is inconsistent with the node's {@code last_heartbeat_at} plus the
     * marker's measured stall.
     */
    MARK_TIME_MISMATCH,
    /** "Someone marked me expired, but I'm OK": a mark on a voting node, seen by itself while it heartbeats fine. */
    MARKED_WHILE_HEALTHY,
    /** A node's heartbeat matched no row while its own local loss deadline hadn't passed yet. */
    EXPIRED_WHILE_HEALTHY,
    /**
     * A node's stored group policy differs from the observing voter's. Supported, e.g. during a rolling change:
     * the voter waits for the node's own validity, and uses the higher {@code minQuorum}; it won't delete the node
     * if it doesn't accept the node's delete hook version. See docs/design.md#group-policy.
     */
    POLICY_MISMATCH,
    /**
     * A node's stored group policy is missing, malformed or in an unsupported format: the observing voter can't tell
     * when the node stops being valid, so it never marks or deletes it, and counts it as live if it votes.
     */
    UNKNOWN_POLICY
  }
}
