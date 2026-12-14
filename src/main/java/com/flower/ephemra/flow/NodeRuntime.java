package com.flower.ephemra.flow;

import com.flower.ephemra.Anomaly;
import com.flower.ephemra.EphemeralNode;
import com.flower.ephemra.EphemeralNodeListener;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.ExpiryHook;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.ExpireRequest;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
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
  private final Function<ExpireRequest, CompletableFuture<Boolean>> expirer;
  private final EphemeralNodeListener listener;
  private final Consumer<Anomaly> anomalyListener;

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
      Function<ExpireRequest, CompletableFuture<Boolean>> expirer,
      Clock clock,
      LongSupplier nanoTime,
      EphemeralNodeListener listener,
      Consumer<Anomaly> anomalyListener) {
    this.ownerEntityId = ownerEntityId;
    this.voting = voting;
    this.config = config;
    this.store = store;
    this.expirer = expirer;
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
      ExpiryHook<TX> hook,
      Clock clock,
      LongSupplier nanoTime,
      EphemeralNodeListener listener,
      Consumer<Anomaly> anomalyListener) {
    return new NodeRuntime(
        ownerEntityId,
        voting,
        config,
        store,
        request -> store.expire(request, hook),
        clock,
        nanoTime,
        listener,
        anomalyListener);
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
    return instance == null ? null : instance.nodeId;
  }

  @Override
  public CompletableFuture<String> established() {
    return nextEstablished.thenApply(instance -> instance.nodeId);
  }

  @Override
  public CompletableFuture<Void> close() {
    closeSignal.complete(null);
    List<CompletableFuture<?>> ended = new ArrayList<>();
    for (CompletableFuture<?> flow : flows) {
      ended.add(flow.handle((result, error) -> null));
    }
    return CompletableFuture.allOf(ended.toArray(new CompletableFuture<?>[0]));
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

  /** Keeps a Flow's future, so {@link #close()} can wait for it. */
  public void trackFlow(CompletableFuture<?> flow) {
    flows.add(flow);
  }

  // ---------------------------------------------------------------- for the Flows

  long nanoTime() {
    return nanoTime.getAsLong();
  }

  boolean closing() {
    return closeSignal.isDone();
  }

  CompletableFuture<Boolean> expire(ExpireRequest request) {
    return expirer.apply(request);
  }

  long expiryNanos() {
    return config.expiryThreshold().toNanos();
  }

  long lossTimeoutNanos() {
    return config.localLossTimeout().toNanos();
  }

  /** Time left before {@code instance}'s local loss deadline; zero or less once it has passed. */
  long remainingNanos(EphemeralNodeInstance instance) {
    return lossTimeoutNanos() - (nanoTime() - instance.lastSuccessSentNanos.get());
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
    current = instance;
    nextEstablished.complete(instance);
    try {
      listener.onEstablished(instance.nodeId);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra listener onEstablished failed", e);
    }
  }

  /**
   * Marks {@code instance} lost and tells the listener.
   *
   * @return the listener's wrap-up; never fails
   */
  CompletableFuture<Void> lost(EphemeralNodeInstance instance, LossReason reason) {
    current = null;
    // Before completing instance.ended, so whoever wakes on it gets the future for the next instance
    nextEstablished = new CompletableFuture<>();
    instance.ended.complete(reason);
    if (reason != LossReason.CLOSED) {
      LOGGER.warning("Ephemra: lost " + instance + " of " + ownerEntityId + " (" + reason + ")");
    }
    try {
      CompletableFuture<Void> wrapUp = listener.onLost(instance.nodeId, reason);
      return wrapUp == null ? CompletableFuture.completedFuture(null) : wrapUp.handle((v, e) -> null);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra listener onLost failed", e);
      return CompletableFuture.completedFuture(null);
    }
  }

  void attemptFailed(Throwable error) {
    warn("establishing a node failed; retrying", error);
    try {
      listener.onAttemptFailed(error);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra listener onAttemptFailed failed", e);
    }
  }

  void stopped() {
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
