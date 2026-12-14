package com.flower.ephemra;

import java.time.Duration;

/**
 * How a voting node's expiry sweep is doing. A node can heartbeat fine while its sweep fails, e.g. its reads fail or
 * hang: it then counts as live in every voter's quorum, but contributes few or no votes, and enough such voters
 * stop all cleanup while every node looks healthy. Alert on sustained loss of voting capacity, e.g. a voter whose
 * {@code sinceLastCompletedTick} stays above a few {@code N}; don't lower the quorum on a transient error. See
 * docs/design.md#monitoring-voting-capacity.
 *
 * <p>A tick is completed if it read a snapshot as a voter within its deadline, and none of its marks or deletes
 * failed, timed out or was withheld. A mark that isn't written (a conflict, or its node is gone) or a delete that
 * isn't committed (the node heartbeated, another voter deleted it, or the quorum isn't met) is a normal outcome.
 * Ages count from the node's start until the first snapshot or completed tick. Meaningless for a non-voting node.
 *
 * <p>Fields: {@code votingNow}: the sweep's lifecycle state: an instance is established, and the sweep ticks as
 * it. It stays true while the sweep's operations fail, and briefly after the local deadline passes, until the loss
 * is handled; it doesn't prove the node can vote: the ages and counts do. {@code sinceLastSnapshot}:
 * time since the last successful snapshot read; {@code sinceLastCompletedTick}: time since the last completed
 * tick; {@code consecutiveFailedTicks}: ticks since then that didn't complete; {@code failedReads}: reads that
 * failed, timed out or were withheld; {@code marksWritten}, {@code marksNotWritten}, {@code failedMarks}: mark
 * outcomes; {@code deletes}, {@code deletesNotCommitted}, {@code failedDeletes}: delete outcomes. Counts are since
 * the node's start.
 */
public record SweepHealth(
    boolean votingNow,
    Duration sinceLastSnapshot,
    Duration sinceLastCompletedTick,
    int consecutiveFailedTicks,
    long failedReads,
    long marksWritten,
    long marksNotWritten,
    long failedMarks,
    long deletes,
    long deletesNotCommitted,
    long failedDeletes) {}
