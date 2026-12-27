package com.flower.ephemra.flow;

import com.flower.ephemra.AbandonedOperations;
import com.flower.ephemra.Anomaly;
import com.flower.ephemra.EphemeralNode;
import com.flower.ephemra.EphemeralNodeListener;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.InsertedNode;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.NodeConfig;
import com.flower.ephemra.StoreDeleteHook;
import com.flower.ephemra.StoreInsertHook;
import com.flower.ephemra.StoreLossHook;
import com.flower.ephemra.SweepHealth;
import com.flower.ephemra.WrapUpTimeoutPolicy;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemraStore;
import com.flower.eventbus.FlowEventBus;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.DoubleSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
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
  /** Uniform in [0, 1): spreads heartbeat retries (EPH-24). */
  private final DoubleSupplier jitter;
  /** Runs the conditional delete, with the delete hook. */
  private final Function<InsertedNode, CompletableFuture<Void>> inserter;
  private final Function<DeleteRequest, CompletableFuture<Boolean>> deleter;
  /** Runs the loss hook in a transaction; null without a loss hook. */
  @Nullable private final Function<LostNode, CompletableFuture<Void>> storeLossHookRunner;
  private final EphemeralNodeListener listener;
  private final Consumer<Anomaly> anomalyListener;
  /** The node's observer, contained; see {@link EphemraObserver}. */
  final ObserverCalls observer;

  /** Why the node failed, if it did; see {@link #failed}. Set once, under this object's lock. */
  @Nullable private volatile Throwable failure;
  /**
   * Set by {@link #close()} under this object's lock, before the close signal: decides close against publication.
   * Once set, no instance is published, and the established one is withdrawn from callers at once (EPH-32): see
   * {@link #withdrawn()}.
   */
  private volatile boolean closeRequested;
  /** Completes once a failed node's wrap-up is done and the listener is told; see {@link #failed}. */
  @Nullable private volatile CompletableFuture<Void> failureHandled;
  /**
   * When the node may go on after the last lost instance: once its wrap-up is done, or, with {@link
   * WrapUpTimeoutPolicy#CONTINUE}, {@code wrapUpTimeout} after the loss. Kept after the instance is no longer
   * current, so a failure during the wrap-up waits for it. Guarded by this object's lock.
   */
  private CompletableFuture<Void> lastWrapUpProceed = CompletableFuture.completedFuture(null);
  /**
   * Listener callbacks, and completions of the lifecycle futures ({@code nextEstablished}, an instance's
   * {@code ended}), queued under this object's lock in the order of the state changes they report, and run one at a
   * time outside it. So neither application code, nor a future's dependents run inline, run under the lock: e.g. two
   * nodes whose establishment continuations close each other can't deadlock. See {@link #notifyListener} and
   * {@link #completeLater}.
   */
  private final Queue<Runnable> notifications = new ConcurrentLinkedQueue<>();
  private final AtomicBoolean notifying = new AtomicBoolean();

  /** Completed by {@link #close()}; the node's Flows watch it on their event buses. */
  final CompletableFuture<Void> closeSignal = new CompletableFuture<>();
  /** Futures that complete once a Flow has ended and its supervision has run; see {@link #trackFlow}. */
  private final Queue<CompletableFuture<?>> flows = new ConcurrentLinkedQueue<>();
  /** Stays complete for non-voters and if the heartbeat fails before starting the sweep. */
  private volatile CompletableFuture<Void> sweepDone = CompletableFuture.completedFuture(null);

  @Nullable private volatile EphemeralNodeInstance current;
  /** Completed with the established instance; replaced with a fresh future when it's lost. */
  private volatile CompletableFuture<EphemeralNodeInstance> nextEstablished = new CompletableFuture<>();
  /** Voting nodes: whether the sweep currently votes, and the live voters its last tick saw. */
  private volatile boolean votingNow;
  /** The HeartbeatFlow's abandoned database operations: inserts and heartbeats. */
  final AbandonedWork heartbeatWork;
  /** One outstanding snapshot read, independent of the write limit (EPH-35). */
  final AbandonedWork sweepReads = new AbandonedWork(1);
  /** Marks and deletes share the configured limit. */
  final AbandonedWork sweepWrites;
  /** The order the ExpirySweepFlow works on its targets in, and their running operations (EPH-31). */
  final SweepQueue sweepQueue = new SweepQueue();
  /**
   * Running loss hook transactions, bounded so that under {@link WrapUpTimeoutPolicy#CONTINUE} they can't pile up
   * (EPH-34). {@link WrapUpTimeoutPolicy#KEEP_WAITING} waits for each one, so it runs one at a time.
   */
  private final LossHookWork lossWork;
  /** The ExpirySweepFlow's tick outcomes. */
  final SweepTicks sweepTicks;
  private volatile Set<String> lastLiveVoters = Set.of();
  private volatile List<NodeConfig> lastSeenConfigs = List.of();

  private NodeRuntime(
      String ownerEntityId,
      boolean voting,
      EphemraConfig config,
      EphemraStore<?> store,
      Function<InsertedNode, CompletableFuture<Void>> inserter,
      Function<DeleteRequest, CompletableFuture<Boolean>> deleter,
      @Nullable Function<LostNode, CompletableFuture<Void>> storeLossHookRunner,
      Clock clock,
      LongSupplier nanoTime,
      DoubleSupplier jitter,
      EphemeralNodeListener listener,
      Consumer<Anomaly> anomalyListener,
      EphemraObserver observer) {
    this.ownerEntityId = ownerEntityId;
    this.observer = new ObserverCalls(observer);
    this.voting = voting;
    this.config = config;
    this.heartbeatWork = new AbandonedWork(config.maxAbandonedOperations());
    this.sweepWrites = new AbandonedWork(config.maxAbandonedOperations());
    this.lossWork = new LossHookWork(config.maxAbandonedOperations());
    this.store = store;
    this.inserter = inserter;
    this.deleter = deleter;
    this.storeLossHookRunner = storeLossHookRunner;
    this.clock = clock;
    this.nanoTime = nanoTime;
    this.jitter = jitter;
    this.sweepTicks = new SweepTicks(ownerEntityId, nanoTime.getAsLong(), config.expiryThreshold().toNanos());
    this.listener = listener;
    this.anomalyListener = anomalyListener;
  }

  public static <TX> NodeRuntime create(
      String ownerEntityId,
      boolean voting,
      EphemraConfig config,
      EphemraStore<TX> store,
      StoreInsertHook<TX> storeInsertHook,
      StoreDeleteHook<TX> storeDeleteHook,
      @Nullable StoreLossHook<TX> storeLossHook,
      Clock clock,
      LongSupplier nanoTime,
      EphemeralNodeListener listener,
      Consumer<Anomaly> anomalyListener) {
    return create(
        ownerEntityId,
        voting,
        config,
        store,
        storeInsertHook,
        storeDeleteHook,
        storeLossHook,
        clock,
        nanoTime,
        () -> ThreadLocalRandom.current().nextDouble(),
        listener,
        anomalyListener);
  }

  /** Like the other {@code create}, with {@code jitter}, uniform in [0, 1), spreading heartbeat retries. */
  public static <TX> NodeRuntime create(
      String ownerEntityId,
      boolean voting,
      EphemraConfig config,
      EphemraStore<TX> store,
      StoreInsertHook<TX> storeInsertHook,
      StoreDeleteHook<TX> storeDeleteHook,
      @Nullable StoreLossHook<TX> storeLossHook,
      Clock clock,
      LongSupplier nanoTime,
      DoubleSupplier jitter,
      EphemeralNodeListener listener,
      Consumer<Anomaly> anomalyListener) {
    return create(
        ownerEntityId,
        voting,
        config,
        store,
        storeInsertHook,
        storeDeleteHook,
        storeLossHook,
        clock,
        nanoTime,
        jitter,
        listener,
        anomalyListener,
        EphemraObserver.NONE);
  }

  /** Like the other {@code create}s, reporting to {@code observer}. */
  public static <TX> NodeRuntime create(
      String ownerEntityId,
      boolean voting,
      EphemraConfig config,
      EphemraStore<TX> store,
      StoreInsertHook<TX> storeInsertHook,
      StoreDeleteHook<TX> storeDeleteHook,
      @Nullable StoreLossHook<TX> storeLossHook,
      Clock clock,
      LongSupplier nanoTime,
      DoubleSupplier jitter,
      EphemeralNodeListener listener,
      Consumer<Anomaly> anomalyListener,
      EphemraObserver observer) {
    if (voting && storeDeleteHook == StoreDeleteHook.<TX>none()) {
      // The default hook cleans nothing up: it mustn't claim a versioned cleanup contract (EPH-30)
      if (!config.deleteHookVersion().isEmpty()) {
        throw new IllegalArgumentException(
            "a voting node with deleteHookVersion '" + config.deleteHookVersion() + "' needs a storeDeleteHook");
      }
      if (config.acceptsDeleteHookVersions().stream().anyMatch(version -> !version.isEmpty())) {
        throw new IllegalArgumentException(
            "a voting node accepting delete hook versions " + config.acceptsDeleteHookVersions()
                + " needs a storeDeleteHook");
      }
    }
    return new NodeRuntime(
        ownerEntityId,
        voting,
        config,
        store,
        // The store bounds the hooks: only it can keep a timed-out hook's statements from taking effect (EPH-22)
        inserted -> store.insertNode(inserted, clock.instant(), storeInsertHook, config.localLossTimeout()),
        request -> store.delete(request, storeDeleteHook, config.sweepTimeout()),
        storeLossHook == null
            ? null
            : lostNode -> store.runLossHook(lostNode, storeLossHook, config.wrapUpTimeout()),
        clock,
        nanoTime,
        jitter,
        listener,
        anomalyListener,
        observer);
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
    return instance != null && !withdrawn() && remainingNanos(instance) > 0 ? instance.nodeId : null;
  }

  @Override
  public boolean isCurrent(String nodeId) {
    return nodeId.equals(currentNodeId());
  }

  @Override
  public Duration remainingValidity() {
    EphemeralNodeInstance instance = current;
    long remaining = instance == null || withdrawn() ? 0 : remainingNanos(instance);
    return remaining > 0 ? Duration.ofNanos(remaining) : Duration.ZERO;
  }

  @Override
  public CompletableFuture<String> established() {
    Throwable failed = failure;
    if (failed != null) {
      return CompletableFuture.failedFuture(failed);
    }
    if (closeRequested) {
      return CompletableFuture.failedFuture(new IllegalStateException("ephemeral node closed"));
    }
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
    synchronized (this) {
      closeRequested = true;
    }
    // Outside the lock: the Flows may handle the signal right away, on this thread
    closeSignal.complete(null);
    return CompletableFuture.allOf(flows.toArray(new CompletableFuture<?>[0]))
        // Read sweepDone only after the heartbeat ends. Its START step may still be registering the sweep at close().
        .thenCompose(v -> sweepDone)
        .thenCompose(
            v -> {
              // Seen after supervision ran: the Flows' stages complete only then
              CompletableFuture<Void> handled = failureHandled;
              return handled == null ? CompletableFuture.completedFuture(null) : handled;
            })
        .thenCompose(
            v -> {
              Throwable failed = failure;
              return failed == null ? CompletableFuture.completedFuture(null) : CompletableFuture.failedFuture(failed);
            });
  }

  @Override
  public AbandonedOperations abandonedHeartbeatOperations() {
    return heartbeatWork.snapshot();
  }

  @Override
  public AbandonedOperations abandonedSweepOperations() {
    AbandonedOperations reads = sweepReads.snapshot();
    AbandonedOperations writes = sweepWrites.snapshot();
    return new AbandonedOperations(
        reads.outstanding() + writes.outstanding(),
        reads.abandoned() + writes.abandoned(),
        reads.withheld() + writes.withheld());
  }

  @Override
  public AbandonedOperations abandonedLossOperations() {
    return lossWork.snapshot();
  }

  @Override
  public List<NodeConfig> lastSeenConfigs() {
    return lastSeenConfigs;
  }

  @Override
  public SweepHealth sweepHealth() {
    return sweepTicks.snapshot(nanoTime, votingNow);
  }

  // ---------------------------------------------------------------- diagnostics

  /**
   * Voting nodes: the sweep's lifecycle state, i.e. an instance is established and the sweep ticks as it. Not proof
   * that it can vote; see {@link SweepHealth}.
   */
  public boolean isVotingNow() {
    return votingNow;
  }

  /** Voting nodes: the ids of the live voting nodes the last tick saw, including this node's. */
  public Set<String> lastLiveVoters() {
    return lastLiveVoters;
  }

  /**
   * Supervises a Flow, and keeps it for {@link #close()}: a Flow ends only after close is requested, and never with
   * an exception. One that ends otherwise fails the node; see {@link #failed}. {@code close()} waits for the stage
   * that completes after this supervision, so it sees a failure that it records.
   */
  public void trackFlow(String flowName, CompletableFuture<?> flow) {
    flows.add(supervise(flowName, flow));
  }

  /**
   * Call synchronously from {@link HeartbeatFlow#START} when it starts the sweep. {@link #close()} relies on
   * registration being complete by the time the heartbeat ends, when it reads {@link #sweepDone}.
   */
  void trackSweep(CompletableFuture<?> flow) {
    sweepDone = supervise("ExpirySweepFlow", flow);
  }

  private CompletableFuture<Void> supervise(String flowName, CompletableFuture<?> flow) {
    return flow.handle(
        (result, error) -> {
          if (error != null || !closing()) {
            failed(flowName, error);
          }
          return null;
        });
  }

  /**
   * One of the node's Flows ended unexpectedly: the node fails closed. The failure is recorded first, so no instance
   * is established after it. The node stops, and a voting node stops voting. An established instance is lost
   * ({@link LossReason#FAILED}), so its id is no longer current, and its wrap-up runs. Once that wrap-up is done,
   * under the same {@link WrapUpTimeoutPolicy} as any loss, the listener's {@code onFailed} is called, and
   * {@link #close()} completes, failing with the cause.
   */
  private void failed(String flowName, @Nullable Throwable error) {
    Throwable cause =
        error == null
            ? new IllegalStateException(flowName + " ended without close")
            : error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    CompletableFuture<Void> handled = new CompletableFuture<>();
    EphemeralNodeInstance instance;
    CompletableFuture<Void> earlierWrapUp;
    synchronized (this) {
      if (failure != null) {
        return;
      }
      failure = cause;
      failureHandled = handled;
      instance = current;
      // An instance lost before the failure may still be wrapping up
      earlierWrapUp = lastWrapUpProceed;
      failLater(nextEstablished, cause);
    }
    drainNotifications();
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
    CompletableFuture<Void> latestWrapUp;
    synchronized (this) {
      latestWrapUp = lastWrapUpProceed;
    }
    // Under the same policy as any loss, and from when each loss happened
    CompletableFuture<Void> waited = CompletableFuture.allOf(earlierWrapUp, latestWrapUp);
    CompletableFuture<?> unused =
        waited.whenComplete(
            (v, e) -> {
              notifyListener("onFailed", () -> listener.onFailed(cause));
              handled.complete(null);
            });
  }

  /**
   * Whether close was requested or the node failed: from then on, callers see no current instance, though the Flows
   * still hold it until its loss is processed, and its wrap-up runs as {@link LossReason#CLOSED} or
   * {@link LossReason#FAILED} (EPH-32).
   */
  private boolean withdrawn() {
    return closeRequested || failure != null;
  }

  // ---------------------------------------------------------------- for the Flows

  long nanoTime() {
    return nanoTime.getAsLong();
  }

  boolean closing() {
    return closeSignal.isDone();
  }

  /**
   * Stops awaiting {@code operation}: unregistered, so its late completion can't end a later wait, and counted as
   * outstanding until it completes, since abandoning the wait doesn't cancel the query.
   */
  static void abandon(FlowEventBus bus, AbandonedWork work, CompletableFuture<?> operation) {
    bus.unregister(operation);
    work.abandon(operation);
  }

  /** Inserts a new instance of this node, with the insert hook, in one transaction. */
  CompletableFuture<Void> insert(String nodeId) {
    return inserter.apply(new InsertedNode(nodeId, ownerEntityId, voting, config));
  }

  CompletableFuture<Boolean> delete(DeleteRequest request) {
    return deleter.apply(request);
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

  /**
   * How long to wait before retrying after {@code failures} consecutive failed or withheld heartbeats (EPH-24): a
   * backoff from {@code H / 10}, doubling up to {@code H}, and at most half the {@code remaining} time to the loss
   * deadline, so that attempts continue right up to it; then jittered down by up to half, and never less than
   * {@code H / 20}, so there's no tight loop near the deadline. The caller still never waits past the deadline.
   */
  long heartbeatRetryNanos(int failures, long remaining) {
    long interval = config.heartbeatInterval().toNanos();
    long delay = interval / 10;
    for (int i = 1; i < failures && delay < interval; i++) {
      delay *= 2;
    }
    delay = Math.min(Math.min(delay, interval), remaining / 2);
    long jittered = (long) (delay * (0.5 + 0.5 * jitter.getAsDouble()));
    return Math.max(interval / 20, jittered);
  }

  /** A heartbeat sent at {@code sentNanos} succeeded; see {@link EphemeralNodeInstance#renew}. */
  boolean renew(EphemeralNodeInstance instance, long sentNanos) {
    return instance.renew(sentNanos, nanoTime(), lossTimeoutNanos());
  }

  /** An abandoned heartbeat sent at {@code sentNanos} updated the row; see {@link EphemeralNodeInstance#renewAbandoned}. */
  boolean renewAbandoned(EphemeralNodeInstance instance, long sentNanos) {
    return instance.renewAbandoned(sentNanos, nanoTime(), lossTimeoutNanos());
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

  /** Voting nodes: a snapshot was read; see {@link #lastSeenConfigs()}. */
  void seenConfigs(List<EphemeralNodeRecord> records) {
    List<NodeConfig> configs = new ArrayList<>(records.size());
    for (EphemeralNodeRecord record : records) {
      configs.add(new NodeConfig(record.nodeId(), record.ownerEntityId(), record.voting(), record.config()));
    }
    lastSeenConfigs = Collections.unmodifiableList(configs);
  }

  /**
   * Publishes {@code instance} as established, and tells the listener. Close and failure are decided under the same
   * lock: whichever comes first wins. Once the node is closed or failed, nothing is published.
   *
   * @return false if the node was closed or failed first: the instance isn't published, its id is never exposed,
   *     and its row is left for voters to delete
   */
  boolean established(EphemeralNodeInstance instance) {
    synchronized (this) {
      if (failure != null || closeRequested) {
        return false;
      }
      current = instance;
      completeLater(nextEstablished, instance);
      enqueueNotification("onEstablished", () -> listener.onEstablished(instance.nodeId));
      // In the same queue, so an observer sees an instance established before it's lost
      if (observer.enabled()) {
        notifications.add(() -> observer.call("onEstablished", o -> o.onEstablished(instance.nodeId)));
      }
    }
    drainNotifications();
    return true;
  }

  /**
   * Marks {@code instance} lost, tells the listener, and runs the loss hook. An instance is lost once: losing it
   * again, e.g. when the node failed and its other Flow closes it too, returns the same wrap-up.
   *
   * @return the wrap-up: the listener's, and the loss hook's transaction; never fails
   */
  CompletableFuture<Void> lost(EphemeralNodeInstance instance, LossReason reason) {
    // From now on, no abandoned heartbeat renews it
    instance.markLost();
    CompletableFuture<Void> listenerWrapUp = new CompletableFuture<>();
    CompletableFuture<Void> storeLossHookDone = new CompletableFuture<>();
    CompletableFuture<Void> wrapUp;
    LossReason lossReason;
    synchronized (this) {
      CompletableFuture<Void> earlier = instance.wrapUp;
      if (earlier != null) {
        return earlier;
      }
      wrapUp = CompletableFuture.allOf(listenerWrapUp, storeLossHookDone);
      instance.wrapUp = wrapUp;
      lastWrapUpProceed =
          config.wrapUpTimeoutPolicy() == WrapUpTimeoutPolicy.KEEP_WAITING
              ? wrapUp
              : wrapUp.copy().completeOnTimeout(null, config.wrapUpTimeout().toNanos(), TimeUnit.NANOSECONDS);
      // Once the node has failed, any loss is because of it: e.g. its other Flow, woken by the failure, closing
      // the instance before the failure path does
      lossReason = failure != null ? LossReason.FAILED : reason;
      current = null;
      // Before completing instance.ended, so whoever wakes on it gets the future for the next instance
      Throwable failed = failure;
      nextEstablished = failed == null ? new CompletableFuture<>() : CompletableFuture.failedFuture(failed);
      completeLater(instance.ended, lossReason);
      enqueueNotification("onLost", () -> tellListenerLost(instance, lossReason, listenerWrapUp));
      if (observer.enabled()) {
        EphemraObserver.Lost lostEvent =
            new EphemraObserver.Lost(
                instance.nodeId,
                lossReason,
                Duration.ofNanos(Math.max(0, nanoTime() - instance.lastSuccessSentNanos())));
        notifications.add(() -> observer.call("onLost", o -> o.onLost(lostEvent)));
      }
    }
    if (lossReason != LossReason.CLOSED) {
      LOGGER.warning("Ephemra: lost " + instance + " of " + ownerEntityId + " (" + lossReason + ")");
    }
    drainNotifications();
    Function<LostNode, CompletableFuture<Void>> runner = storeLossHookRunner;
    if (runner != null) {
      LostNode lostNode = new LostNode(instance.nodeId, ownerEntityId, voting, lossReason);
      // A slot is held from before the transaction starts until it settles, whichever timeout ends the wait for it.
      // At the limit, the hook isn't run: it's best effort, and must not pile up behind a stuck pool (EPH-34)
      if (lossWork.tryReserve()) {
        CompletableFuture<Void> transaction = startStoreLossHook(runner, lostNode);
        // For continuedPastWrapUp, which counts it as abandoned if it's still running then
        instance.lossHookTransaction = transaction;
        CompletableFuture<?> unused =
            transaction.handle(
                (v, error) -> {
                  // Released before the wrap-up completes: under KEEP_WAITING, the next loss finds the slot free
                  lossWork.release();
                  if (error != null) {
                    warn("loss hook of " + lostNode.nodeId() + " failed; not retried", error);
                  }
                  storeLossHookDone.complete(null);
                  return null;
                });
      } else {
        warn(
            "loss hook of " + lostNode.nodeId() + " not run: " + config.maxAbandonedOperations()
                + " earlier loss hook transactions still running",
            null);
        storeLossHookDone.complete(null);
      }
    } else {
      storeLossHookDone.complete(null);
    }
    return wrapUp;
  }

  /** Calls {@code onLost}, and completes {@code wrapUp} when the listener's wrap-up is done, successfully or not. */
  private void tellListenerLost(
      EphemeralNodeInstance instance, LossReason reason, CompletableFuture<Void> wrapUp) {
    CompletableFuture<Void> listenerWrapUp;
    try {
      listenerWrapUp = listener.onLost(instance.nodeId, reason);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra listener onLost failed", e);
      wrapUp.complete(null);
      return;
    }
    if (listenerWrapUp == null) {
      wrapUp.complete(null);
      return;
    }
    // A failed wrap-up is over too, but its failure is reported
    CompletableFuture<?> unused =
        listenerWrapUp.whenComplete(
            (v, error) -> {
              if (error != null) {
                LOGGER.log(Level.WARNING, "Ephemra listener onLost wrap-up of " + instance + " failed", error);
              }
              wrapUp.complete(null);
            });
  }

  /**
   * The HeartbeatFlow stopped waiting for {@code instance}'s wrap-up, under {@link WrapUpTimeoutPolicy#CONTINUE}:
   * its loss hook transaction, if still running, is abandoned. Only counted, for metrics: its slot is held until it
   * settles anyway. Called from the flow's own decision, so the count doesn't depend on any other timer.
   */
  void continuedPastWrapUp(EphemeralNodeInstance instance) {
    CompletableFuture<Void> transaction = instance.lossHookTransaction;
    if (transaction != null) {
      lossWork.abandoned(transaction);
    }
  }

  /** The loss hook's transaction, as the store reports it: settled once the transaction is over. */
  private static CompletableFuture<Void> startStoreLossHook(
      Function<LostNode, CompletableFuture<Void>> runner, LostNode lostNode) {
    try {
      return runner.apply(lostNode);
    } catch (RuntimeException e) {
      return CompletableFuture.failedFuture(e);
    }
  }

  void attemptFailed(Throwable error) {
    warn("establishing a node failed; retrying", error);
    notifyListener("onAttemptFailed", () -> listener.onAttemptFailed(error));
  }

  /** Queues a listener callback, and runs the queue; see {@link #notifications}. */
  private void notifyListener(String callback, Runnable call) {
    synchronized (this) {
      enqueueNotification(callback, call);
    }
    drainNotifications();
  }

  /**
   * Completes {@code future}, this very one, once the queue gets to it, outside this object's lock: its dependents,
   * e.g. an application's non-async continuation of {@link #established()}, or a Flow's transit, may run inline, and
   * mustn't run under the lock. Called under the lock.
   */
  private <T> void completeLater(CompletableFuture<T> future, T value) {
    notifications.add(() -> future.complete(value));
  }

  /** Like {@link #completeLater}, failing {@code future}. */
  private void failLater(CompletableFuture<?> future, Throwable error) {
    notifications.add(() -> future.completeExceptionally(error));
  }

  /** Called under this object's lock, so callbacks are queued in the order of the state changes they report. */
  private void enqueueNotification(String callback, Runnable call) {
    notifications.add(
        () -> {
          try {
            call.run();
          } catch (RuntimeException e) {
            LOGGER.log(Level.WARNING, "Ephemra listener " + callback + " failed", e);
          }
        });
  }

  /** Runs queued callbacks one at a time, on whichever thread gets to it, outside this object's lock. */
  private void drainNotifications() {
    while (!notifications.isEmpty() && notifying.compareAndSet(false, true)) {
      try {
        Runnable next;
        while ((next = notifications.poll()) != null) {
          next.run();
        }
      } finally {
        notifying.set(false);
      }
    }
  }

  void stopped() {
    synchronized (this) {
      current = null;
      failLater(nextEstablished, new IllegalStateException("ephemeral node closed"));
    }
    drainNotifications();
  }

  void report(Anomaly anomaly) {
    LOGGER.warning("Ephemra: anomaly " + anomaly);
    try {
      anomalyListener.accept(anomaly);
    } catch (RuntimeException e) {
      LOGGER.log(Level.WARNING, "Ephemra anomaly listener failed", e);
    }
    observer.call("onAnomaly", o -> o.onAnomaly(anomaly));
  }

  // ---------------------------------------------------------------- for the observer

  /** Whether the node has an observer: without one, no event is built and no clock read for one. */
  boolean observing() {
    return observer.enabled();
  }

  /** The monotonic clock, for an event: zero, and not read, without an observer. */
  long observedNanoTime() {
    return observing() ? nanoTime() : 0;
  }

  /** A new record of an operation's completion: recorded only if the node is observing. */
  Completion completion() {
    return observing() ? new Completion() : Completion.UNOBSERVED;
  }

  /**
   * {@code operation}, its completion time recorded in {@code completion} before the future it returns completes,
   * with the same result. As is if the node isn't observing.
   */
  <T> Supplier<CompletableFuture<T>> timed(Supplier<CompletableFuture<T>> operation, Completion completion) {
    if (completion == Completion.UNOBSERVED) {
      return operation;
    }
    return () -> {
      CompletableFuture<T> timed = new CompletableFuture<>();
      CompletableFuture<T> unused =
          operation
              .get()
              .whenComplete(
                  (result, error) -> {
                    try {
                      completion.record(nanoTime());
                    } finally {
                      if (error != null) {
                        timed.completeExceptionally(error);
                      } else {
                        timed.complete(result);
                      }
                    }
                  });
      return timed;
    };
  }

  /** One attempt to establish {@code instance}, decided now. */
  void establishAttempt(
      EphemeralNodeInstance instance, EphemraObserver.EstablishAttempt.Outcome outcome, @Nullable Throwable failure) {
    if (!observing()) {
      return;
    }
    Duration latency =
        outcome == EphemraObserver.EstablishAttempt.Outcome.WITHHELD
            ? Duration.ZERO
            : Duration.ofNanos(
                Math.max(0, instance.insertCompletion.nanosOr(nanoTime()) - instance.lastSuccessSentNanos()));
    EphemraObserver.EstablishAttempt event =
        new EphemraObserver.EstablishAttempt(instance.nodeId, outcome, latency, failure);
    observer.call("onEstablishAttempt", o -> o.onEstablishAttempt(event));
  }

  /**
   * The decision about the heartbeat attempt {@code sent}, made now. An attempt abandoned, {@code ABANDONED} or
   * {@code CLOSED}, is watched until its database operation completes, and that's reported too.
   *
   * <p>An {@code ABANDONED} attempt is watched with or without an observer: if it updates the instance's row, it
   * renews the instance from its send, as a success decided in time would, provided the instance isn't lost and its
   * deadline hasn't passed (see {@link EphemeralNodeInstance#renewAbandoned}). Its retry may still be in flight: the
   * Flow's next look at the deadline sees the renewal. A {@code CLOSED} one never renews: the instance is closing.
   */
  void heartbeatDecided(
      EphemeralNodeInstance instance,
      HeartbeatFlow.Heartbeat sent,
      EphemraObserver.Heartbeat.Decision decision,
      @Nullable Throwable failure) {
    if (sent.equals(HeartbeatFlow.Heartbeat.NONE)) {
      return;
    }
    boolean observing = observing();
    if (observing) {
      long now = nanoTime();
      EphemraObserver.Heartbeat event =
          new EphemraObserver.Heartbeat(
              instance.nodeId,
              decision,
              Duration.ofNanos(Math.max(0, sent.sentNanos() - sent.dueNanos())),
              Duration.ofNanos(sent.deadlineNanos() - sent.sentNanos()),
              Duration.ofNanos(sent.deadlineNanos() - now),
              Duration.ofNanos(Math.max(0, sent.completion().nanosOr(now) - sent.sentNanos())),
              failure);
      observer.call("onHeartbeat", o -> o.onHeartbeat(event));
    }
    boolean abandoned = decision == EphemraObserver.Heartbeat.Decision.ABANDONED;
    if (abandoned || (observing && decision == EphemraObserver.Heartbeat.Decision.CLOSED)) {
      CompletableFuture<?> unused =
          sent.future()
              .whenComplete(
                  (result, error) -> {
                    EphemraObserver.AbandonedHeartbeatCompleted.Matched matched =
                        EphemraObserver.AbandonedHeartbeatCompleted.matched(result, error);
                    boolean renewed =
                        abandoned
                            && matched == EphemraObserver.AbandonedHeartbeatCompleted.Matched.MATCHED
                            && renewAbandoned(instance, sent.sentNanos());
                    if (!observing) {
                      return;
                    }
                    long done = sent.completion().nanosOr(nanoTime());
                    Throwable cause =
                        error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
                    EphemraObserver.AbandonedHeartbeatCompleted completed =
                        new EphemraObserver.AbandonedHeartbeatCompleted(
                            instance.nodeId,
                            error == null,
                            matched,
                            renewed,
                            done > sent.deadlineNanos(),
                            Duration.ofNanos(Math.max(0, done - sent.sentNanos())),
                            cause);
                    observer.call("onAbandonedHeartbeatCompleted", o -> o.onAbandonedHeartbeatCompleted(completed));
                  });
    }
  }

  /** A heartbeat not sent: too many abandoned operations outstanding. */
  void heartbeatWithheld(EphemeralNodeInstance instance, int outstanding) {
    if (observing()) {
      EphemraObserver.HeartbeatWithheld event = new EphemraObserver.HeartbeatWithheld(instance.nodeId, outstanding);
      observer.call("onHeartbeatWithheld", o -> o.onHeartbeatWithheld(event));
    }
  }

  /** A voting node saw, or made, a change of another node's membership. */
  void membershipChange(
      EphemeralNodeInstance voter, String nodeId, String ownerEntityId, EphemraObserver.MembershipChange.Kind kind) {
    if (observing()) {
      EphemraObserver.MembershipChange event =
          new EphemraObserver.MembershipChange(voter.nodeId, nodeId, ownerEntityId, kind);
      observer.call("onMembershipChange", o -> o.onMembershipChange(event));
    }
  }

  /** A sweep tick ended; {@code event} null if the node isn't observing, or no tick was running. */
  void sweepTick(@Nullable EphemraObserver.SweepTick event) {
    if (event != null) {
      observer.call("onSweepTick", o -> o.onSweepTick(event));
    }
  }

  void warn(String message, @Nullable Throwable error) {
    LOGGER.log(Level.WARNING, "Ephemra node of " + ownerEntityId + ": " + message, error);
  }

  static Duration nanos(long nanos) {
    return Duration.ofNanos(Math.max(1, nanos));
  }
}
