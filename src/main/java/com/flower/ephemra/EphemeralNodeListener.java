package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/**
 * Follows an {@link EphemeralNode}: for each node instance, {@link #onEstablished} and then {@link #onLost}, in
 * that order. Logic tied to the node existing and being healthy (a lock, leadership, a membership) starts on
 * {@code onEstablished} and wraps up on {@code onLost}. An instance's logic doesn't overlap the next one's, unless
 * a wrap-up outlasts {@link EphemraConfig#wrapUpTimeout()} under {@link WrapUpTimeoutPolicy#CONTINUE}. Scope
 * wrap-up work to the lost instance's id anyway, so it can't touch what the next instance does.
 *
 * <p>Callbacks are made one at a time, in the order of the node's state changes, e.g. never {@code onLost} before
 * the {@code onEstablished} it ends, though not always on the same thread: usually a Flower thread, but also
 * whichever completes a wrap-up, e.g. the Vert.x event loop of a loss hook's transaction. Methods must not block;
 * they may return before the work is done.
 *
 * <p>The listener is for local work, and runs outside any transaction. To change persisted data, use the store
 * hooks: {@link StoreInsertHook} and {@link StoreDeleteHook} run in the transactions that insert and delete the
 * node's rows, so their changes commit with them; {@link StoreLossHook} runs in a transaction of its own.
 */
public interface EphemeralNodeListener {
  /** A new node {@code nodeId} is established and being heartbeated. Never called once the node is closed. */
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
   * future. A voting node stops voting, and no instance is established after the failure. An established instance
   * is lost first ({@link LossReason#FAILED}), and this is called only once its wrap-up, and that of an instance
   * lost just before, is done, under the same {@link EphemraConfig#wrapUpTimeoutPolicy()} as any loss, so a
   * replacement node started from here doesn't overlap them. {@link EphemeralNode#established()} fails with
   * {@code error}, and {@link EphemeralNode#close()} too, once this has been called. Start a new node to continue.
   * Called once.
   */
  default void onFailed(Throwable error) {}
}
