package com.flower.ephemra.flow;

import com.flower.ephemra.Anomaly;
import com.flower.ephemra.Ephemra;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.ExpiryHook;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.ExpireRequest;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Everything one holder's Flows share: dependencies, settings, and the little mutable state that crosses Flow
 * boundaries. Passed to {@link ExpirySweepFlow} and {@link NodeKeeperFlow} as a final State field, and used by
 * {@link com.flower.ephemra.Ephemra}; not part of Ephemra's API. Thread-safe: the
 * Flows of one holder may run on different Flower threads.
 */
public final class Environment {
  static final Logger LOGGER = Logger.getLogger("com.flower.ephemra");

  final String entityId;
  final EphemraConfig config;
  final EphemraStore<?> store;
  final Clock clock;
  private final LongSupplier nanoTime;
  private final Function<ExpireRequest, CompletableFuture<Boolean>> expirer;
  private final Consumer<String> sessionLossListener;
  private final Consumer<Anomaly> anomalyListener;

  /** Completed by {@link Ephemra#close()}; every Flow of this holder watches it on its event bus. */
  final CompletableFuture<Void> closeSignal = new CompletableFuture<>();
  /** Own nodes being heartbeated, by node id. */
  final Map<String, OwnNode> ownNodes = new ConcurrentHashMap<>();
  /** Futures of every Flow started for this holder; see {@link #close()}. */
  final Queue<CompletableFuture<?>> flows = new ConcurrentLinkedQueue<>();
  final HolderStatus status = new HolderStatus();

  private <TX> Environment(
      String entityId,
      EphemraConfig config,
      EphemraStore<TX> store,
      ExpiryHook<TX> hook,
      Clock clock,
      LongSupplier nanoTime,
      Consumer<String> sessionLossListener,
      Consumer<Anomaly> anomalyListener) {
    this.entityId = entityId;
    this.config = config;
    this.store = store;
    this.expirer = request -> store.expire(request, hook);
    this.clock = clock;
    this.nanoTime = nanoTime;
    this.sessionLossListener = sessionLossListener;
    this.anomalyListener = anomalyListener;
  }

  public static <TX> Environment create(
      String entityId,
      EphemraConfig config,
      EphemraStore<TX> store,
      ExpiryHook<TX> hook,
      Clock clock,
      LongSupplier nanoTime,
      Consumer<String> sessionLossListener,
      Consumer<Anomaly> anomalyListener) {
    return new Environment(
        entityId, config, store, hook, clock, nanoTime, sessionLossListener, anomalyListener);
  }

  public String entityId() {
    return entityId;
  }

  public HolderStatus status() {
    return status;
  }

  public Set<String> ownNodeIds() {
    return Set.copyOf(ownNodes.keySet());
  }

  /** Keeps a Flow's future, so {@link #close()} can wait for it. */
  public void track(CompletableFuture<?> flow) {
    flows.add(flow);
  }

  /**
   * Signals every Flow of this holder to stop.
   *
   * @return completes once all tracked Flows have ended, successfully or not
   */
  public CompletableFuture<Void> close() {
    closeSignal.complete(null);
    List<CompletableFuture<?>> ended = new ArrayList<>();
    for (CompletableFuture<?> flow : flows) {
      ended.add(flow.handle((result, error) -> null));
    }
    return CompletableFuture.allOf(ended.toArray(new CompletableFuture<?>[0]));
  }

  long nanoTime() {
    return nanoTime.getAsLong();
  }

  public boolean closing() {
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

  /** Time left before {@code node}'s local loss deadline; zero or less once it has passed. */
  long remainingNanos(OwnNode node) {
    return lossTimeoutNanos() - (nanoTime() - node.lastSuccessSentNanos);
  }

  void report(Anomaly anomaly) {
    LOGGER.warning("Ephemra holder " + entityId + ": anomaly " + anomaly);
    try {
      anomalyListener.accept(anomaly);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra anomaly listener failed", e);
    }
  }

  void sessionLost(String nodeId) {
    try {
      sessionLossListener.accept(nodeId);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra session loss listener failed", e);
    }
  }

  void warn(String message, Throwable error) {
    LOGGER.log(Level.WARNING, "Ephemra holder " + entityId + ": " + message, error);
  }

  static Duration nanos(long nanos) {
    return Duration.ofNanos(Math.max(1, nanos));
  }
}
