package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Follows an {@link EphemeralNode}: for each node instance, {@link #onEstablished} and then {@link #onLost}, in
 * that order. Logic tied to the node existing and being healthy (a lock, leadership, a membership) starts on
 * {@code onEstablished} and wraps up on {@code onLost}. An instance's logic doesn't overlap the next one's, unless
 * a wrap-up outlasts {@link EphemraConfig#wrapUpTimeout()} under {@link WrapUpTimeoutPolicy#CONTINUE}. Scope
 * wrap-up work to the lost instance's id anyway, so it can't touch what the next instance does.
 *
 * <p>Called on a Flower thread. Methods must not block; they may return before the work is done.
 */
public interface EphemeralNodeListener {
  /** A new node {@code nodeId} is established and being heartbeated. */
  default void onEstablished(String nodeId) {}

  /**
   * Node {@code nodeId} is lost: stop relying on it. Called before Ephemra tries to establish a new node, as soon as
   * the loss is decided locally, even if the database is unreachable.
   *
   * @return completes when wrap-up is done, successfully or not; a failure is logged. Ephemra waits for it before
   *     establishing a new instance; past {@link EphemraConfig#wrapUpTimeout()},
   *     {@link EphemraConfig#wrapUpTimeoutPolicy()} decides whether it keeps waiting, the default, or continues
   */
  default CompletableFuture<Void> onLost(String nodeId, LossReason reason) {
    return CompletableFuture.completedFuture(null);
  }

  /**
   * An attempt to establish a node failed; Ephemra retries with exponential backoff. Permanent problems (a missing
   * table, wrong permissions) show up here on every attempt.
   */
  default void onAttemptFailed(Throwable error) {}

  /**
   * The node failed and is stopped, e.g. on an exception a store threw where it should have returned a failed
   * future. An established instance is lost first ({@link LossReason#FAILED}); {@link EphemeralNode#established()}
   * and {@link EphemeralNode#close()} fail with {@code error}. A voting node stops voting. Start a new node to
   * continue. Called once.
   */
  default void onFailed(Throwable error) {}
}
