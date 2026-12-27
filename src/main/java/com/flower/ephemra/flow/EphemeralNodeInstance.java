package com.flower.ephemra.flow;

import com.flower.ephemra.LossReason;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nullable;

/**
 * One instance of an ephemeral node: a row with its own id, heartbeated by the node's {@link HeartbeatFlow} until
 * it's lost. A voting node's {@link ExpirySweepFlow} votes as its current instance, and watches {@link #ended}.
 *
 * <p>Its local validity counts down to the loss deadline, {@code N - safetyMargin} after the send time of the last
 * heartbeat (or insert) that succeeded. Validity only ever goes from valid to expired: once anyone sees the
 * deadline passed, a heartbeat succeeding later doesn't make it valid again.
 */
final class EphemeralNodeInstance {
  final String nodeId;
  /** Completes when the instance is lost; it must not be relied on after that. */
  final CompletableFuture<LossReason> ended = new CompletableFuture<>();
  /** Its wrap-up once it's lost: one per instance, however often the loss is reported. Guarded by the NodeRuntime. */
  @Nullable CompletableFuture<Void> wrapUp;
  /** Its loss hook's transaction once it's lost, if one was started. */
  @Nullable volatile CompletableFuture<Void> lossHookTransaction;
  /** When its insert completed: recorded only for an observer. */
  final Completion insertCompletion;

  /** Monotonic send time of the last heartbeat (or insert) that succeeded. */
  private long lastSuccessSentNanos;
  /** Whether the deadline was seen passed; final once set. */
  private boolean expired;
  /** Whether it was lost, for any reason; final once set. */
  private boolean lost;

  EphemeralNodeInstance(String nodeId) {
    this(nodeId, Completion.UNOBSERVED);
  }

  EphemeralNodeInstance(String nodeId, Completion insertCompletion) {
    this.nodeId = nodeId;
    this.insertCompletion = insertCompletion;
  }

  /** Starts the validity, from when the insert was sent. */
  synchronized void start(long sentNanos) {
    lastSuccessSentNanos = sentNanos;
  }

  /** Monotonic send time of the last heartbeat (or insert) that succeeded. */
  synchronized long lastSuccessSentNanos() {
    return lastSuccessSentNanos;
  }

  /** Time left at {@code now} to the loss deadline; zero once it has passed, ever after. */
  synchronized long remainingNanos(long now, long lossTimeoutNanos) {
    if (!expired) {
      long remaining = lossTimeoutNanos - (now - lastSuccessSentNanos);
      if (remaining > 0) {
        return remaining;
      }
      expired = true;
    }
    return 0;
  }

  /**
   * A heartbeat sent at {@code sentNanos} succeeded: the deadline counts from then, unless it has already passed.
   *
   * @return false if the deadline had passed: the instance stays expired
   */
  synchronized boolean renew(long sentNanos, long now, long lossTimeoutNanos) {
    if (remainingNanos(now, lossTimeoutNanos) > 0) {
      lastSuccessSentNanos = Math.max(lastSuccessSentNanos, sentNanos);
      return true;
    } else {
      return false;
    }
  }

  /** It's lost, for whatever reason: an abandoned heartbeat's late success can't renew it any more. */
  synchronized void markLost() {
    lost = true;
  }

  /**
   * An abandoned heartbeat sent at {@code sentNanos} updated the instance's row: renews it as {@link #renew} does, but
   * only if it isn't lost, as well as not expired.
   *
   * @return whether it was renewed
   */
  synchronized boolean renewAbandoned(long sentNanos, long now, long lossTimeoutNanos) {
    return !lost && renew(sentNanos, now, lossTimeoutNanos);
  }

  @Override
  public String toString() {
    return "node " + nodeId;
  }
}
