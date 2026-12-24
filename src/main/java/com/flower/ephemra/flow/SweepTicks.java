package com.flower.ephemra.flow;

import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.SweepHealth;
import java.time.Duration;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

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

  // The running tick's own figures, for EphemraObserver.SweepTick
  private String tickVoter = "";
  private long tickStartNanos;
  private long snapshotLatencyNanos;
  private int tickMarksWritten;
  private int tickDeletes;
  private int liveNodes;
  private int stalledNodes;
  private long longestStallNanos;

  SweepTicks(String ownerEntityId, long startNanos, long degradedAfterNanos) {
    this.ownerEntityId = ownerEntityId;
    this.degradedAfterNanos = degradedAfterNanos;
    lastSnapshotNanos = startNanos;
    lastCompletedTickNanos = startNanos;
  }

  /** A tick started, voting as {@code voter}, at {@code now}. */
  synchronized void tickStarted(String voter, long now) {
    inTick = true;
    tickFailed = false;
    tickVoter = voter;
    tickStartNanos = now;
    snapshotLatencyNanos = 0;
    tickMarksWritten = 0;
    tickDeletes = 0;
    liveNodes = 0;
    stalledNodes = 0;
    longestStallNanos = 0;
  }

  /** Read a snapshot; if not {@code asVoter}, e.g. past the deadline, the tick doesn't complete. */
  synchronized void snapshotRead(long now, boolean asVoter) {
    lastSnapshotNanos = now;
    snapshotLatencyNanos = Math.max(0, now - tickStartNanos);
    if (!asVoter) {
      tickFailed = true;
    }
  }

  /**
   * A read failed, timed out, or was withheld, at {@code now}; {@code sent} if it was sent, so it took the time
   * until then.
   */
  synchronized void readFailed(long now, boolean sent) {
    failedReads++;
    tickFailed = true;
    if (sent) {
      snapshotLatencyNanos = Math.max(0, now - tickStartNanos);
    }
  }

  /** What the tick's snapshot showed of the other nodes: see {@link EphemraObserver.SweepTick}. */
  synchronized void observed(int live, int stalled, long longestStall) {
    liveNodes = live;
    stalledNodes = stalled;
    longestStallNanos = longestStall;
  }

  synchronized void marked(boolean written) {
    if (written) {
      marksWritten++;
      tickMarksWritten++;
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
      tickDeletes++;
    } else {
      deletesNotCommitted++;
    }
  }

  synchronized void deleteFailed() {
    failedDeletes++;
    tickFailed = true;
  }

  /**
   * The tick ended normally, before the wait for the next one.
   *
   * @return the tick's event if {@code report}, and a tick was running; else null
   */
  @Nullable
  synchronized EphemraObserver.SweepTick tickEnded(long now, boolean report) {
    if (!inTick) {
      return null;
    }
    inTick = false;
    EphemraObserver.SweepTick event = report ? event(!tickFailed) : null;
    if (!tickFailed) {
      lastCompletedTickNanos = now;
      consecutiveFailedTicks = 0;
      if (degradedReported) {
        degradedReported = false;
        NodeRuntime.LOGGER.info("Ephemra: voting node of " + ownerEntityId + " completes its ticks again");
      }
      return event;
    }
    consecutiveFailedTicks++;
    if (!degradedReported && now - lastCompletedTickNanos >= degradedAfterNanos) {
      degradedReported = true;
      NodeRuntime.LOGGER.warning(
          "Ephemra: voting node of " + ownerEntityId + " hasn't completed a tick for "
              + Duration.ofNanos(now - lastCompletedTickNanos) + " (" + consecutiveFailedTicks
              + " failed): it counts in the quorum, but its voting capacity may be degraded");
    }
    return event;
  }

  /**
   * The tick was cut short: the voter's instance was lost, or close.
   *
   * @return the tick's event, not completed, if {@code report}, and a tick was running; else null
   */
  @Nullable
  synchronized EphemraObserver.SweepTick tickAborted(boolean report) {
    if (!inTick) {
      return null;
    }
    inTick = false;
    return report ? event(false) : null;
  }

  private EphemraObserver.SweepTick event(boolean completed) {
    return new EphemraObserver.SweepTick(
        tickVoter,
        completed,
        Duration.ofNanos(snapshotLatencyNanos),
        liveNodes,
        stalledNodes,
        Duration.ofNanos(longestStallNanos),
        tickMarksWritten,
        tickDeletes);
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
