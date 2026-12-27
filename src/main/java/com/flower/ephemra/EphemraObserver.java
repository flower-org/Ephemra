package com.flower.ephemra;

import java.time.Duration;
import java.util.Objects;
import javax.annotation.Nullable;

/**
 * Told what a node does, for metrics and diagnostics: its lifecycle, each heartbeat attempt, and, for a voting node,
 * each sweep tick and the membership changes it sees. Set with {@link Ephemra.NodeBuilder#observer}. {@link
 * EphemeralNodeListener} stays the API for logic tied to a node: Ephemra waits for its wrap-up, never for this.
 *
 * <p>Every method has a no-op default, so an observer implements only what it uses. Methods are called:
 *
 * <ul>
 *   <li><b>Synchronously</b>, on whichever thread completed the work: a Flower thread, or the thread completing a
 *       database operation. That thread waits, so an observer must return quickly; a slow one delays the work it
 *       reports, heartbeats included. Hand anything slow to an executor of your own.
 *   <li><b>Contained</b>: an exception from an observer is caught, logged at most once a minute per method, and
 *       changes nothing.
 *   <li><b>Without re-entry</b>: an observer mustn't call back into the node.
 *   <li><b>In completion order</b>. Only the lifecycle has a guaranteed order: for an instance, {@code onEstablished}
 *       before {@code onLost}.
 * </ul>
 *
 * <p>Ids (node ids, owner entity ids) are for logs: don't use them as metric labels. Durations come from the node's
 * monotonic clock. The records may gain components in minor releases: read them through their accessors.
 *
 * <p><b>Counting heartbeats.</b> {@link #onHeartbeat} is one per attempt: count attempts from it alone. An {@link
 * Heartbeat.Decision#ABANDONED} attempt's database operation goes on, and {@link #onAbandonedHeartbeatCompleted}
 * reports how it ended, at most once, as a separate metric: don't add the two up. A heartbeat withheld because too
 * many abandoned ones are still running was never sent: it's {@link #onHeartbeatWithheld}, not an attempt.
 */
public interface EphemraObserver {
  /** Observes nothing: the default. A node with it builds no event. */
  EphemraObserver NONE = new EphemraObserver() {};

  /**
   * One per attempt to establish an instance, once its outcome is known. For an established one, it comes alongside
   * {@link #onEstablished}, usually right after it, but without a guaranteed order between the two.
   */
  default void onEstablishAttempt(EstablishAttempt event) {}

  /** An instance was established and published; {@link EphemeralNodeListener#onEstablished} is called alongside. */
  default void onEstablished(String nodeId) {}

  /** An established instance was lost, once per instance. */
  default void onLost(Lost event) {}

  /** The node's decision about one heartbeat attempt: one per attempt. */
  default void onHeartbeat(Heartbeat event) {}

  /** How an abandoned heartbeat's database operation finally ended: at most once per abandoned attempt. */
  default void onAbandonedHeartbeatCompleted(AbandonedHeartbeatCompleted event) {}

  /** A heartbeat not sent: too many abandoned operations are still running. */
  default void onHeartbeatWithheld(HeartbeatWithheld event) {}

  /** A voting node's sweep tick ended, completed or not. */
  default void onSweepTick(SweepTick event) {}

  /** A change of membership a voting node saw, or made. */
  default void onMembershipChange(MembershipChange event) {}

  /** An anomaly, as {@link Ephemra.NodeBuilder#onAnomaly} reports it: invariant violations only. */
  default void onAnomaly(Anomaly anomaly) {}

  /**
   * One attempt to establish an instance.
   *
   * <ul>
   *   <li>{@code nodeId}: the instance's id, new with each attempt
   *   <li>{@code latency}: from sending the insert to its completion, or, if it didn't complete ({@code TIMED_OUT},
   *       {@code CLOSED}), to the decision; zero if it was withheld
   *   <li>{@code failure}: why it failed: the insert's failure, the withholding, or a {@link
   *       java.util.concurrent.TimeoutException} for a timeout or a late result; null if established, or closed
   * </ul>
   */
  record EstablishAttempt(String nodeId, Outcome outcome, Duration latency, @Nullable Throwable failure) {
    public enum Outcome {
      /** Inserted within the local loss deadline, and published. */
      ESTABLISHED,
      /** The insert failed; retried after a backoff. */
      FAILED,
      /** Not sent: too many abandoned operations are still running. Retried after a backoff. */
      WITHHELD,
      /** The insert didn't complete in time: abandoned, and retried. If it commits, voters delete its row. */
      TIMED_OUT,
      /**
       * The insert succeeded, but was handled after the local loss deadline: it completed after it, or was handled
       * late, e.g. after a JVM pause. Not established, and retried.
       */
      PROCESSED_LATE,
      /** Close was requested, or the node failed, first: never published. A committed row is left to voters. */
      CLOSED
    }
  }

  /**
   * An instance's loss.
   *
   * <ul>
   *   <li>{@code sinceLastSuccessfulHeartbeat}: from sending the last heartbeat that succeeded (or the insert) to the
   *       loss
   * </ul>
   */
  record Lost(String nodeId, LossReason reason, Duration sinceLastSuccessfulHeartbeat) {}

  /**
   * The node's decision about one heartbeat attempt.
   *
   * <ul>
   *   <li>{@code schedulingDelay}: from when the attempt was due to when it was sent: the timer's and the Flow's
   *       lateness. A heartbeat is due {@code H} after the last successful one was sent, so this includes a
   *       previous heartbeat decided after the next was due; a retry is due its retry delay after the failure
   *   <li>{@code validityAtSend}: the time left before the local loss deadline when it was sent: the attempt's
   *       headroom
   *   <li>{@code validityAtDecision}: the time left before that same deadline, never one the attempt renewed, when
   *       the decision was made: how close the node came to expiring; negative once the deadline had passed
   *   <li>{@code latency}: from sending it to its completion, or, if it didn't complete ({@code ABANDONED},
   *       {@code CLOSED}), to the decision. The decision can come well after the completion, e.g. after a JVM pause
   *   <li>{@code failure}: why it failed; null otherwise
   * </ul>
   */
  record Heartbeat(
      String nodeId,
      Decision decision,
      Duration schedulingDelay,
      Duration validityAtSend,
      Duration validityAtDecision,
      Duration latency,
      @Nullable Throwable failure) {
    public enum Decision {
      /** It updated the node: the deadline counts from its send time. */
      SUCCEEDED,
      /**
       * It updated the node, but was handled after the deadline: it doesn't renew the instance, which is lost. It
       * completed after the deadline if {@code latency} exceeds {@code validityAtSend}; otherwise it was handled
       * late, e.g. after a JVM pause.
       */
      SUCCEEDED_PROCESSED_LATE,
      /** It matched no row: voters deleted the instance, which is lost. */
      NOT_FOUND,
      /** It failed; retried sooner than {@code H}, while the deadline allows. */
      FAILED,
      /** It didn't complete in time: abandoned, its database operation going on, and retried. */
      ABANDONED,
      /** Close was requested while it was in flight: abandoned, its database operation going on. */
      CLOSED
    }
  }

  /**
   * How an abandoned heartbeat's database operation ended: for an attempt decided {@code ABANDONED} or {@code CLOSED}.
   * An operation that never ends reports nothing.
   *
   * <ul>
   *   <li>{@code succeeded}: the statement ran, whether or not it matched the row
   *   <li>{@code matched}: whether it updated the node's row in the database: {@link Matched#MATCHED} if it did, {@link
   *       Matched#UNMATCHED} if it ran but matched no row, e.g. the node was deleted meanwhile, {@link
   *       Matched#UNAVAILABLE} if it failed, so there's no row count, or the event was made without one. The
   *       database's side: whether the node kept its membership is {@code renewed}
   *   <li>{@code renewed}: it renewed the instance locally, from when it was sent: it was {@code MATCHED}, abandoned
   *       rather than closed, and handled while the instance was neither lost nor past its deadline. A {@code MATCHED}
   *       one that isn't renewed was too late: expiry is final. That's the deadline when it's handled, which an earlier
   *       attempt's late success may have moved since this one was sent: so one can be both {@code renewed} and {@code
   *       completedAfterDeadline}, e.g. a retry sent while that earlier attempt was still running
   *   <li>{@code completedAfterDeadline}: the operation itself finished after the local loss deadline that stood when
   *       it was sent: the database or the pool was slow. Not whether it was too late to renew: see {@code renewed}
   *   <li>{@code sinceSent}: from sending it to its completion
   * </ul>
   */
  record AbandonedHeartbeatCompleted(
      String nodeId,
      boolean succeeded,
      Matched matched,
      boolean renewed,
      boolean completedAfterDeadline,
      Duration sinceSent,
      @Nullable Throwable failure) {
    /** Whether an abandoned heartbeat's statement updated the node's row. */
    public enum Matched {
      MATCHED,
      UNMATCHED,
      UNAVAILABLE
    }

    public AbandonedHeartbeatCompleted {
      Objects.requireNonNull(matched, "matched");
    }

    /** Without {@code renewed}: false. */
    public AbandonedHeartbeatCompleted(
        String nodeId,
        boolean succeeded,
        Matched matched,
        boolean completedAfterDeadline,
        Duration sinceSent,
        @Nullable Throwable failure) {
      this(nodeId, succeeded, matched, false, completedAfterDeadline, sinceSent, failure);
    }

    /** Without its {@code matched}: {@link Matched#UNAVAILABLE}, not renewed. */
    public AbandonedHeartbeatCompleted(
        String nodeId,
        boolean succeeded,
        boolean completedAfterDeadline,
        Duration sinceSent,
        @Nullable Throwable failure) {
      this(nodeId, succeeded, Matched.UNAVAILABLE, false, completedAfterDeadline, sinceSent, failure);
    }

    /** What an operation that completed with {@code result}, or failed with {@code error}, matched. */
    public static Matched matched(@Nullable Boolean result, @Nullable Throwable error) {
      if (error != null || result == null) {
        return Matched.UNAVAILABLE;
      }
      return result ? Matched.MATCHED : Matched.UNMATCHED;
    }
  }

  /** A heartbeat not sent, while {@code outstandingAbandoned} abandoned operations were still running. */
  record HeartbeatWithheld(String nodeId, int outstandingAbandoned) {}

  /**
   * A voting node's sweep tick, as its voter saw it.
   *
   * <ul>
   *   <li>{@code voterNodeId}: the instance the tick voted as
   *   <li>{@code completed}: as {@link SweepHealth} defines it; false for a tick cut short by the voter's loss, or
   *       close
   *   <li>{@code snapshotLatency}: from sending the snapshot read to its outcome; zero if it was withheld, or the tick
   *       was cut short before it
   *   <li>{@code liveNodes}: the nodes in the snapshot, this voter's own included; zero without a snapshot
   *   <li>{@code stalledNodes}: the other nodes whose heartbeat version this voter has seen unchanged for longer than
   *       {@code H + T}, its own heartbeat and tick intervals, the most a healthy node's can look unchanged: the
   *       earliest warning, long before a node qualifies for a mark
   *   <li>{@code longestStall}: the longest any of them has looked unchanged
   *   <li>{@code marksWritten}, {@code deletes}: the marks this tick wrote, and the nodes it deleted
   * </ul>
   */
  record SweepTick(
      String voterNodeId,
      boolean completed,
      Duration snapshotLatency,
      int liveNodes,
      int stalledNodes,
      Duration longestStall,
      int marksWritten,
      int deletes) {}

  /**
   * What one voter saw happen to another node, from its snapshots. Two voters report the same change twice: count
   * deletions from {@link Kind#DELETED_BY_ME} only. A voter whose own instance is replaced starts its view anew, and
   * sees every node appear again.
   */
  record MembershipChange(String voterNodeId, String nodeId, String ownerEntityId, Kind kind) {
    public enum Kind {
      /** In a snapshot for the first time in this voter's view. */
      APPEARED,
      /** This voter wrote a mark on it, at its current heartbeat version. */
      MARKED,
      /** This voter deleted it. */
      DELETED_BY_ME,
      /** Gone from the snapshots: deleted by another voter. A closed node's row stays until voters delete it. */
      DISAPPEARED
    }
  }
}
