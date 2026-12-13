package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Follows an {@link EphemeralNode}: for each node incarnation, {@link #onEstablished} and then {@link #onLost}, in
 * that order, never overlapping. Logic tied to the node existing and being healthy (a lock, leadership, a
 * membership) starts on {@code onEstablished} and wraps up on {@code onLost}.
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
   * @return completes when wrap-up is done. Ephemra waits for it, at most {@link EphemraConfig#wrapUpTimeout()},
   *     before establishing a new node, so the old and the new node's logic don't overlap.
   */
  default CompletableFuture<Void> onLost(String nodeId, LossReason reason) {
    return CompletableFuture.completedFuture(null);
  }

  /**
   * An attempt to establish a node failed; Ephemra retries with exponential backoff. Permanent problems (a missing
   * table, wrong permissions) show up here on every attempt.
   */
  default void onAttemptFailed(Throwable error) {}
}
