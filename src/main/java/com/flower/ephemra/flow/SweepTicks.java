package com.flower.ephemra.flow;

import com.flower.ephemra.SweepHealth;
import java.time.Duration;
import java.util.function.LongSupplier;

/**
 * The outcomes of a voting node's sweep ticks, for {@link SweepHealth}. Written by the node's ExpirySweepFlow,
 * read from anywhere; guarded by this object's lock.
 */
final class SweepTicks {
  private final String ownerEntityId;
  /** How long without a completed tick before the voter is reported degraded: {@code N}. */
  private final long degradedAfterNanos;
  private long lastSnapshotNanos;
  private long lastCompletedTickNanos;
  private int consecutiveFailedTicks;
  private boolean inTick;
  private boolean tickFailed;
  private boolean degradedReported;
  private long failedReads;
  private long marksWritten;
  private long marksNotWritten;
  private long failedMarks;
  private long deletes;
  private long deletesNotCommitted;
  private long failedDeletes;

  SweepTicks(String ownerEntityId, long startNanos, long degradedAfterNanos) {
    this.ownerEntityId = ownerEntityId;
    this.degradedAfterNanos = degradedAfterNanos;
    lastSnapshotNanos = startNanos;
    lastCompletedTickNanos = startNanos;
  }

  synchronized void tickStarted() {
    inTick = true;
    tickFailed = false;
  }

  /** Read a snapshot; if not {@code asVoter}, e.g. past the deadline, the tick doesn't complete. */
  synchronized void snapshotRead(long now, boolean asVoter) {
    lastSnapshotNanos = now;
    if (!asVoter) {
      tickFailed = true;
    }
  }

  /** A read failed, timed out, or was withheld. */
  synchronized void readFailed() {
    failedReads++;
    tickFailed = true;
  }

  synchronized void marked(boolean written) {
    if (written) {
      marksWritten++;
    } else {
      marksNotWritten++;
    }
  }

  synchronized void markFailed() {
    failedMarks++;
    tickFailed = true;
  }

  synchronized void deleted(boolean committed) {
    if (committed) {
      deletes++;
    } else {
      deletesNotCommitted++;
    }
  }

  synchronized void deleteFailed() {
    failedDeletes++;
    tickFailed = true;
  }

  /** The tick ended normally, before the wait for the next one. */
  synchronized void tickEnded(long now) {
    if (!inTick) {
      return;
    }
    inTick = false;
    if (!tickFailed) {
      lastCompletedTickNanos = now;
      consecutiveFailedTicks = 0;
      if (degradedReported) {
        degradedReported = false;
        NodeRuntime.LOGGER.info("Ephemra: voting node of " + ownerEntityId + " completes its ticks again");
      }
      return;
    }
    consecutiveFailedTicks++;
    if (!degradedReported && now - lastCompletedTickNanos >= degradedAfterNanos) {
      degradedReported = true;
      NodeRuntime.LOGGER.warning(
          "Ephemra: voting node of " + ownerEntityId + " hasn't completed a tick for "
              + Duration.ofNanos(now - lastCompletedTickNanos) + " (" + consecutiveFailedTicks
              + " failed): it counts in the quorum, but its voting capacity may be degraded");
    }
  }

  /** The tick was cut short: the voter's instance was lost, or close. */
  synchronized void tickAborted() {
    inTick = false;
  }

  /**
   * Samples the clock under this lock: a sample taken before it could precede a timestamp a concurrent tick records,
   * and report a negative age.
   */
  synchronized SweepHealth snapshot(LongSupplier nanoTime, boolean votingNow) {
    long now = nanoTime.getAsLong();
    return new SweepHealth(
        votingNow,
        Duration.ofNanos(now - lastSnapshotNanos),
        Duration.ofNanos(now - lastCompletedTickNanos),
        consecutiveFailedTicks,
        failedReads,
        marksWritten,
        marksNotWritten,
        failedMarks,
        deletes,
        deletesNotCommitted,
        failedDeletes);
  }
}
