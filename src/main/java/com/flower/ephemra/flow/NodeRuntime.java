package com.flower.ephemra.flow;

import com.flower.ephemra.Anomaly;
import com.flower.ephemra.DeleteHook;
import com.flower.ephemra.EphemeralNode;
import com.flower.ephemra.EphemeralNodeListener;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.LossHook;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.DeleteRequest;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.annotation.Nullable;

/**
 * One ephemeral node: the {@link EphemeralNode} handed out by {@link com.flower.ephemra.Ephemra}, its dependencies,
 * and the state its Flows publish. Passed to {@link HeartbeatFlow} and, for a voting node, {@link ExpirySweepFlow} as
 * a final State field. Public only so that {@code Ephemra} can create it; not part of Ephemra's API.
 *
 * <p>Thread-safe: written by the node's Flows, which may run on different Flower threads, and read from anywhere.
 */
public final class NodeRuntime implements EphemeralNode {
  static final Logger LOGGER = Logger.getLogger("com.flower.ephemra");

  final String ownerEntityId;
  final boolean voting;
  final EphemraConfig config;
  final EphemraStore<?> store;
  final Clock clock;
  private final LongSupplier nanoTime;
  /** Runs the conditional delete, with the delete hook. */
  private final Function<DeleteRequest, CompletableFuture<Boolean>> deleter;
  /** Runs the loss hook in a transaction; null without a loss hook. */
  @Nullable private final Function<LostNode, CompletableFuture<Void>> lossHookRunner;
  private final EphemeralNodeListener listener;
  private final Consumer<Anomaly> anomalyListener;

  /** Why the node failed, if it did; see {@link #failed}. */
  @Nullable private volatile Throwable failure;

  /** Completed by {@link #close()}; the node's Flows watch it on their event buses. */
  final CompletableFuture<Void> closeSignal = new CompletableFuture<>();
  /** Futures of the node's Flows; see {@link #close()}. */
  private final Queue<CompletableFuture<?>> flows = new ConcurrentLinkedQueue<>();

  @Nullable private volatile EphemeralNodeInstance current;
  /** Completed with the established instance; replaced with a fresh future when it's lost. */
  private volatile CompletableFuture<EphemeralNodeInstance> nextEstablished = new CompletableFuture<>();
  /** Voting nodes: whether the sweep currently votes, and the live voters its last tick saw. */
  private volatile boolean votingNow;
  private volatile Set<String> lastLiveVoters = Set.of();

  private NodeRuntime(
      String ownerEntityId,
      boolean voting,
      EphemraConfig config,
      EphemraStore<?> store,
      Function<DeleteRequest, CompletableFuture<Boolean>> deleter,
      @Nullable Function<LostNode, CompletableFuture<Void>> lossHookRunner,
      Clock clock,
      LongSupplier nanoTime,
      EphemeralNodeListener listener,
      Consumer<Anomaly> anomalyListener) {
    this.ownerEntityId = ownerEntityId;
    this.voting = voting;
    this.config = config;
    this.store = store;
    this.deleter = deleter;
    this.lossHookRunner = lossHookRunner;
    this.clock = clock;
    this.nanoTime = nanoTime;
    this.listener = listener;
    this.anomalyListener = anomalyListener;
  }

  public static <TX> NodeRuntime create(
      String ownerEntityId,
      boolean voting,
      EphemraConfig config,
      EphemraStore<TX> store,
      DeleteHook<TX> deleteHook,
      @Nullable LossHook<TX> lossHook,
      Clock clock,
      LongSupplier nanoTime,
      EphemeralNodeListener listener,
      Consumer<Anomaly> anomalyListener) {
    return new NodeRuntime(
        ownerEntityId,
        voting,
        config,
        store,
        request -> store.delete(request, bounded(deleteHook, config.sweepTimeout())),
        lossHook == null ? null : lostNode -> store.runLossHook(lostNode, bounded(lossHook, config.wrapUpTimeout())),
        clock,
        nanoTime,
        listener,
        anomalyListener);
  }

  /**
   * A delete hook that fails if it takes longer than {@code timeout}, so one that never completes fails its
   * transaction: the store rolls it back, which frees its connection and row locks.
   */
  private static <TX> DeleteHook<TX> bounded(DeleteHook<TX> hook, Duration timeout) {
    return (tx, node) -> hook.onDelete(tx, node).copy().orTimeout(timeout.toNanos(), TimeUnit.NANOSECONDS);
  }

  /** A loss hook that fails if it takes longer than {@code timeout}; see {@link #bounded(DeleteHook, Duration)}. */
  private static <TX> LossHook<TX> bounded(LossHook<TX> hook, Duration timeout) {
    return (tx, node) -> hook.onLost(tx, node).copy().orTimeout(timeout.toNanos(), TimeUnit.NANOSECONDS);
  }

  /** The failure a completed future completed with, or null if it succeeded. */
  @Nullable
  static Throwable failure(CompletableFuture<?> completed) {
    try {
      completed.getNow(null);
      return null;
    } catch (CompletionException e) {
      return e.getCause() != null ? e.getCause() : e;
    } catch (CancellationException e) {
      return e;
    }
  }

  // ---------------------------------------------------------------- EphemeralNode

  @Override
  public String ownerEntityId() {
    return ownerEntityId;
  }

  @Override
  public boolean voting() {
    return voting;
  }

  @Override
  @Nullable
  public String currentNodeId() {
    EphemeralNodeInstance instance = current;
    // The deadline decides: the loss may not have been handled yet, e.g. right after the process was frozen
    return instance != null && remainingNanos(instance) > 0 ? instance.nodeId : null;
  }

  @Override
  public boolean isCurrent(String nodeId) {
    return nodeId.equals(currentNodeId());
  }

  @Override
  public Duration remainingValidity() {
    EphemeralNodeInstance instance = current;
    long remaining = instance == null ? 0 : remainingNanos(instance);
    return remaining > 0 ? Duration.ofNanos(remaining) : Duration.ZERO;
  }

  @Override
  public CompletableFuture<String> established() {
    CompletableFuture<EphemeralNodeInstance> next = nextEstablished;
    EphemeralNodeInstance instance = next.isDone() && !next.isCompletedExceptionally() ? next.getNow(null) : null;
    if (instance == null || remainingNanos(instance) > 0) {
      return next.thenApply(established -> established.nodeId);
    } else {
      // Past its deadline, but its loss isn't handled yet, e.g. right after a freeze: wait for the next one. lost()
      // replaces nextEstablished before it completes ended
      return instance.ended.thenCompose(reason -> established());
    }
  }

  @Override
  public CompletableFuture<Void> close() {
    closeSignal.complete(null);
    List<CompletableFuture<?>> ended = new ArrayList<>();
    for (CompletableFuture<?> flow : flows) {
      ended.add(flow.handle((result, error) -> null));
    }
    return CompletableFuture.allOf(ended.toArray(new CompletableFuture<?>[0]))
        .thenCompose(
            v -> {
              Throwable failed = failure;
              return failed == null ? CompletableFuture.completedFuture(null) : CompletableFuture.failedFuture(failed);
            });
  }

  // ---------------------------------------------------------------- diagnostics

  /** Voting nodes: whether the expiry sweep currently votes, i.e. an instance is established. */
  public boolean isVotingNow() {
    return votingNow;
  }

  /** Voting nodes: the ids of the live voting nodes the last tick saw, including this node's. */
  public Set<String> lastLiveVoters() {
    return lastLiveVoters;
  }

  /**
   * Keeps a Flow's future, so {@link #close()} can wait for it, and supervises the Flow: a Flow ends only after close
   * is requested, and never with an exception. One that ends otherwise fails the node; see {@link #failed}.
   */
  public void trackFlow(String flowName, CompletableFuture<?> flow) {
    flows.add(flow);
    CompletableFuture<?> unused =
        flow.whenComplete(
            (result, error) -> {
              if (error != null || !closing()) {
                failed(flowName, error);
              }
            });
  }

  /**
   * One of the node's Flows ended unexpectedly: the node fails closed. It stops, its instance is lost ({@link
   * LossReason#FAILED}) so its id is no longer current, a voting node stops voting, {@link #established()} and
   * {@link #close()} fail, and the listener is told.
   */
  private void failed(String flowName, @Nullable Throwable error) {
    Throwable cause =
        error == null
            ? new IllegalStateException(flowName + " ended without close")
            : error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    EphemeralNodeInstance instance;
    synchronized (this) {
      if (failure != null) {
        return;
      }
      failure = cause;
      instance = current;
    }
    LOGGER.log(
        Level.SEVERE,
        "Ephemra node of " + ownerEntityId + ": " + flowName + " ended unexpectedly; the node is stopped",
        cause);
    // Stops the other Flow
    closeSignal.complete(null);
    votingNow(false);
    if (instance != null) {
      CompletableFuture<Void> unusedWrapUp = lost(instance, LossReason.FAILED);
    }
    synchronized (this) {
      nextEstablished.completeExceptionally(cause);
    }
    try {
      listener.onFailed(cause);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra listener onFailed failed", e);
    }
  }

  // ---------------------------------------------------------------- for the Flows

  long nanoTime() {
    return nanoTime.getAsLong();
  }

  boolean closing() {
    return closeSignal.isDone();
  }

  CompletableFuture<Boolean> delete(DeleteRequest request) {
    return deleter.apply(request);
  }

  long expiryNanos() {
    return config.expiryThreshold().toNanos();
  }

  long lossTimeoutNanos() {
    return config.localLossTimeout().toNanos();
  }

  /** Time left before {@code instance}'s local loss deadline; zero or less once it has passed. */
  long remainingNanos(EphemeralNodeInstance instance) {
    return remainingNanos(instance, nanoTime());
  }

  long remainingNanos(EphemeralNodeInstance instance, long now) {
    return instance.remainingNanos(now, lossTimeoutNanos());
  }

  /** A heartbeat sent at {@code sentNanos} succeeded; see {@link EphemeralNodeInstance#renew}. */
  boolean renew(EphemeralNodeInstance instance, long sentNanos) {
    return instance.renew(sentNanos, nanoTime(), lossTimeoutNanos());
  }

  @Nullable
  EphemeralNodeInstance current() {
    return current;
  }

  /** The established instance, or the next one; for {@link ExpirySweepFlow}. */
  CompletableFuture<EphemeralNodeInstance> establishedInstance() {
    return nextEstablished;
  }

  void votingNow(boolean value) {
    votingNow = value;
    if (!value) {
      lastLiveVoters = Set.of();
    }
  }

  void liveVoters(Set<String> voters) {
    lastLiveVoters = Set.copyOf(voters);
  }

  void established(EphemeralNodeInstance instance) {
    synchronized (this) {
      current = instance;
      nextEstablished.complete(instance);
    }
    try {
      listener.onEstablished(instance.nodeId);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra listener onEstablished failed", e);
    }
  }

  /**
   * Marks {@code instance} lost, tells the listener, and runs the loss hook.
   *
   * @return the wrap-up: the listener's, and the loss hook's transaction; never fails
   */
  CompletableFuture<Void> lost(EphemeralNodeInstance instance, LossReason reason) {
    synchronized (this) {
      if (instance.ended.isDone()) {
        // Already lost: the node failed, and its Flow is closing the instance too
        return CompletableFuture.completedFuture(null);
      }
      current = null;
      // Before completing instance.ended, so whoever wakes on it gets the future for the next instance
      Throwable failed = failure;
      nextEstablished = failed == null ? new CompletableFuture<>() : CompletableFuture.failedFuture(failed);
      instance.ended.complete(reason);
    }
    if (reason != LossReason.CLOSED) {
      LOGGER.warning("Ephemra: lost " + instance + " of " + ownerEntityId + " (" + reason + ")");
    }
    CompletableFuture<Void> listenerWrapUp = tellListenerLost(instance, reason);
    if (lossHookRunner != null) {
      CompletableFuture<Void> lossHook =
          runLossHook(lossHookRunner, new LostNode(instance.nodeId, ownerEntityId, voting, reason));
      return CompletableFuture.allOf(listenerWrapUp, lossHook);
    } else {
      return listenerWrapUp;
    }
  }

  private CompletableFuture<Void> tellListenerLost(EphemeralNodeInstance instance, LossReason reason) {
    try {
      CompletableFuture<Void> wrapUp = listener.onLost(instance.nodeId, reason);
      if (wrapUp == null) {
        return CompletableFuture.completedFuture(null);
      }
      // A failed wrap-up is over too, but its failure is reported
      return wrapUp.handle(
          (v, error) -> {
            if (error != null) {
              LOGGER.log(Level.WARNING, "Ephemra listener onLost wrap-up of " + instance + " failed", error);
            }
            return null;
          });
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra listener onLost failed", e);
      return CompletableFuture.completedFuture(null);
    }
  }

  private CompletableFuture<Void> runLossHook(
      Function<LostNode, CompletableFuture<Void>> runner, LostNode lostNode) {
    CompletableFuture<Void> transaction;
    try {
      transaction = runner.apply(lostNode);
    } catch (RuntimeException e) {
      transaction = CompletableFuture.failedFuture(e);
    }
    return transaction.handle(
        (v, error) -> {
          if (error != null) {
            warn("loss hook of " + lostNode.nodeId() + " failed; not retried", error);
          }
          return null;
        });
  }

  void attemptFailed(Throwable error) {
    warn("establishing a node failed; retrying", error);
    try {
      listener.onAttemptFailed(error);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra listener onAttemptFailed failed", e);
    }
  }

  synchronized void stopped() {
    current = null;
    nextEstablished.completeExceptionally(new IllegalStateException("ephemeral node closed"));
  }

  void report(Anomaly anomaly) {
    LOGGER.warning("Ephemra: anomaly " + anomaly);
    try {
      anomalyListener.accept(anomaly);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra anomaly listener failed", e);
    }
  }

  void warn(String message, @Nullable Throwable error) {
    LOGGER.log(Level.WARNING, "Ephemra node of " + ownerEntityId + ": " + message, error);
  }

  static Duration nanos(long nanos) {
    return Duration.ofNanos(Math.max(1, nanos));
  }
}
