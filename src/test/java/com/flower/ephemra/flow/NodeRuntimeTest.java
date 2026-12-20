package com.flower.ephemra.flow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.ephemra.EphemeralNodeListener;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.InsertedNode;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.StoreDeleteHook;
import com.flower.ephemra.StoreInsertHook;
import com.flower.ephemra.StoreLossHook;
import com.flower.ephemra.WrapUpTimeoutPolicy;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.NodeMark;
import com.flower.ephemra.AbandonedOperations;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;

/** The node's lifecycle when one of its Flows fails: what's published, and what the listener is told. */
public class NodeRuntimeTest {
  private final List<String> events = new CopyOnWriteArrayList<>();
  /** The listener's wrap-up of a lost instance. */
  private CompletableFuture<Void> wrapUp = CompletableFuture.completedFuture(null);
  private final NodeRuntime node = newNode("A");

  private NodeRuntime newNode(String ownerEntityId) {
    return newNode(ownerEntityId, false);
  }

  private NodeRuntime newNode(String ownerEntityId, boolean voting) {
    return newNode(ownerEntityId, voting, EphemraConfig.DEFAULTS, new UnusedStore(), null);
  }

  private NodeRuntime newNode(
      String ownerEntityId,
      boolean voting,
      EphemraConfig config,
      EphemraStore<Object> store,
      @Nullable StoreLossHook<Object> storeLossHook) {
    return NodeRuntime.create(
        ownerEntityId,
        voting,
        config,
        store,
        StoreInsertHook.none(),
        StoreDeleteHook.none(),
        storeLossHook,
        Clock.fixed(Instant.EPOCH, ZoneOffset.UTC),
        System::nanoTime,
        new EphemeralNodeListener() {
          @Override
          public void onEstablished(String nodeId) {
            events.add("established " + nodeId);
          }

          @Override
          public CompletableFuture<Void> onLost(String nodeId, LossReason reason) {
            events.add("lost " + nodeId + " " + reason);
            return wrapUp;
          }

          @Override
          public void onFailed(Throwable error) {
            events.add("failed");
          }
        },
        anomaly -> {});
  }

  private static EphemeralNodeInstance started(String nodeId) {
    EphemeralNodeInstance instance = new EphemeralNodeInstance(nodeId);
    instance.start(System.nanoTime());
    return instance;
  }

  @Test
  void anAbandonedSnapshotOccupiesOnlyTheReadSlot() {
    NodeRuntime voter = newNode("V", true);
    CompletableFuture<Void> read = voter.sweepReads.issue("read", CompletableFuture::new);
    voter.sweepReads.abandon(read);
    assertTrue(voter.sweepReads.issue("second read", CompletableFuture::new).isCompletedExceptionally());
    int limit = EphemraConfig.DEFAULTS.maxAbandonedOperations();
    for (int i = 0; i < limit; i++) {
      CompletableFuture<Void> write = voter.sweepWrites.issue("write", CompletableFuture::new);
      assertFalse(write.isDone());
      voter.sweepWrites.abandon(write);
    }
    assertTrue(voter.sweepWrites.issue("extra write", CompletableFuture::new).isCompletedExceptionally());
    assertEquals(new AbandonedOperations(limit + 1, limit + 1, 2), voter.abandonedSweepOperations());
    read.complete(null);
    assertEquals(new AbandonedOperations(limit, limit + 1, 2), voter.abandonedSweepOperations());
  }

  /** EPH-24, with the defaults' H = 3 s, and the jitter at its low end: half the nominal delay. */
  @Test
  void aFailedHeartbeatsRetryDelayBacksOffAndStaysWithinTheDeadline() {
    NodeRuntime node =
        NodeRuntime.create(
            "A",
            false,
            EphemraConfig.DEFAULTS,
            new UnusedStore(),
            StoreInsertHook.none(),
            StoreDeleteHook.none(),
            null,
            Clock.fixed(Instant.EPOCH, ZoneOffset.UTC),
            System::nanoTime,
            () -> 0,
            new EphemeralNodeListener() {},
            anomaly -> {});
    long far = Duration.ofSeconds(60).toNanos();
    long ms = 1_000_000L;
    // H / 10 doubling up to H, halved by the jitter
    assertEquals(150 * ms, node.heartbeatRetryNanos(1, far));
    assertEquals(300 * ms, node.heartbeatRetryNanos(2, far));
    assertEquals(600 * ms, node.heartbeatRetryNanos(3, far));
    assertEquals(1200 * ms, node.heartbeatRetryNanos(4, far));
    assertEquals(1500 * ms, node.heartbeatRetryNanos(5, far));
    assertEquals(1500 * ms, node.heartbeatRetryNanos(1000, far));
    // At most half the time left, so attempts continue up to the deadline...
    assertEquals(250 * ms, node.heartbeatRetryNanos(5, 1000 * ms));
    // ...but never less than H / 20
    assertEquals(150 * ms, node.heartbeatRetryNanos(5, 100 * ms));
    assertEquals(150 * ms, node.heartbeatRetryNanos(5, 0));
  }

  @Test
  void lifecycleFuturesCompleteOutsideTheNodesLock() {
    List<String> held = new CopyOnWriteArrayList<>();
    EphemeralNodeInstance instance = started("a");

    // Success: non-async continuations attached before publication
    CompletableFuture<?> unused1 = node.established().thenRun(() -> held.add("established " + Thread.holdsLock(node)));
    assertTrue(node.established(instance));
    // Loss
    CompletableFuture<?> unused2 = instance.ended.thenRun(() -> held.add("ended " + Thread.holdsLock(node)));
    CompletableFuture<Void> unusedLost = node.lost(instance, LossReason.ABANDON);
    // Failure fails the pending next establishment
    CompletableFuture<?> unused3 =
        node.established().whenComplete((id, e) -> held.add("failed " + Thread.holdsLock(node)));
    CompletableFuture<Void> flow = new CompletableFuture<>();
    node.trackFlow("SomeFlow", flow);
    flow.completeExceptionally(new IllegalStateException("boom"));

    assertEquals(List.of("established false", "ended false", "failed false"), held);
  }

  @Test
  void closeCompletesTheEstablishedFutureOutsideTheNodesLock() {
    List<String> held = new CopyOnWriteArrayList<>();
    CompletableFuture<?> unused =
        node.established().whenComplete((id, e) -> held.add("closed " + Thread.holdsLock(node)));
    CompletableFuture<Void> unusedClosed = node.close();
    // Close wins: the Flow doesn't publish, and stops the node
    assertFalse(node.established(started("a")));
    node.stopped();
    assertEquals(List.of("closed false"), held);
  }

  /**
   * Two nodes whose establishment continuations close each other, both running at once on two threads: each
   * continuation waits for the other to start before closing. Under a node's lock, each thread would hold its node's
   * monitor and wait for the other's.
   */
  @Test
  void crossClosingContinuationsDontDeadlock() throws Exception {
    NodeRuntime a = newNode("A");
    NodeRuntime b = newNode("B");
    CountDownLatch bothInContinuations = new CountDownLatch(2);
    List<String> held = new CopyOnWriteArrayList<>();
    CompletableFuture<?> unusedA = a.established().thenRun(() -> closeOther(a, b, bothInContinuations, held));
    CompletableFuture<?> unusedB = b.established().thenRun(() -> closeOther(b, a, bothInContinuations, held));
    CyclicBarrier start = new CyclicBarrier(2);
    Thread ta = publisher(a, start);
    Thread tb = publisher(b, start);
    ta.start();
    tb.start();
    ta.join(10_000);
    tb.join(10_000);

    assertFalse(ta.isAlive() || tb.isAlive(), "deadlocked: " + held);
    assertEquals(List.of("false", "false"), held);
  }

  private static void closeOther(
      NodeRuntime self, NodeRuntime other, CountDownLatch bothInContinuations, List<String> held) {
    held.add(String.valueOf(Thread.holdsLock(self)));
    bothInContinuations.countDown();
    try {
      bothInContinuations.await(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    CompletableFuture<Void> unused = other.close();
  }

  private static Thread publisher(NodeRuntime node, CyclicBarrier start) {
    Thread thread =
        new Thread(
            () -> {
              try {
                start.await(5, TimeUnit.SECONDS);
              } catch (Exception e) {
                throw new IllegalStateException(e);
              }
              node.established(started("i-" + node.ownerEntityId()));
            });
    // A deadlocked thread can't be stopped: don't keep the JVM alive for it
    thread.setDaemon(true);
    return thread;
  }

  @Test
  void anInstanceIsntPublishedAfterTheNodeFailed() {
    EphemeralNodeInstance instance = new EphemeralNodeInstance("a");
    instance.start(System.nanoTime());
    CompletableFuture<Void> flow = new CompletableFuture<>();
    node.trackFlow("SomeFlow", flow);

    // A Flow fails while the instance's insert is in flight; then the insert's result is handled
    flow.completeExceptionally(new IllegalStateException("boom"));
    assertFalse(node.established(instance));

    assertEquals(List.of("failed"), events, "no onEstablished, and no onLost, for an instance never exposed");
    assertNull(node.currentNodeId());
    assertTrue(node.established().isCompletedExceptionally());
  }

  @Test
  void anInstanceEstablishedBeforeTheFailureIsLostAfterItsEstablishment() {
    EphemeralNodeInstance instance = new EphemeralNodeInstance("a");
    instance.start(System.nanoTime());
    CompletableFuture<Void> flow = new CompletableFuture<>();
    node.trackFlow("SomeFlow", flow);

    assertTrue(node.established(instance));
    flow.completeExceptionally(new IllegalStateException("boom"));

    assertEquals(List.of("established a", "lost a FAILED", "failed"), events);
    // Lost once: the same wrap-up, and no second onLost
    assertTrue(node.lost(instance, LossReason.CLOSED).isDone());
    assertEquals(3, events.size());
  }

  @Test
  void aFailureDuringAnEarlierLossWaitsForItsWrapUp() {
    EphemeralNodeInstance instance = new EphemeralNodeInstance("a");
    instance.start(System.nanoTime());
    CompletableFuture<Void> flow = new CompletableFuture<>();
    node.trackFlow("SomeFlow", flow);
    assertTrue(node.established(instance));
    wrapUp = new CompletableFuture<>();

    // The instance is lost, its wrap-up pending, when another Flow fails
    CompletableFuture<Void> lost = node.lost(instance, LossReason.ABANDON);
    flow.completeExceptionally(new IllegalStateException("boom"));
    assertEquals(List.of("established a", "lost a ABANDON"), events, "onFailed waits for the wrap-up");

    wrapUp.complete(null);
    assertTrue(lost.isDone());
    assertEquals(List.of("established a", "lost a ABANDON", "failed"), events, "one onLost");
  }

  @Test
  void aLossRacingWithTheFailureIsReportedAsFailed() {
    EphemeralNodeInstance instance = new EphemeralNodeInstance("a");
    instance.start(System.nanoTime());
    CompletableFuture<Void> flow = new CompletableFuture<>();
    node.trackFlow("SomeFlow", flow);
    assertTrue(node.established(instance));
    // The heartbeat Flow, woken by the close signal the failure completes, closes the instance first
    CompletableFuture<Void> unused = node.closeSignal.thenRun(() -> {
      CompletableFuture<Void> closed = node.lost(instance, LossReason.CLOSED);
    });

    flow.completeExceptionally(new IllegalStateException("boom"));
    assertEquals(List.of("established a", "lost a FAILED", "failed"), events);
  }

  /** EPH-13: the HeartbeatFlow's START runs the sweep asynchronously, so close() can come before it's tracked. */
  @Test
  void closeBeforeTheSweepIsTrackedWaitsForIt() {
    NodeRuntime voter = newNode("V", true);
    CompletableFuture<Void> heartbeat = new CompletableFuture<>();
    CompletableFuture<Void> other = new CompletableFuture<>();
    voter.trackFlow("HeartbeatFlow", heartbeat);
    voter.trackFlow("SomeFlow", other);

    CompletableFuture<Void> closed = voter.close();
    other.complete(null); // An unrelated Flow ending says nothing about whether START will run the sweep.
    CompletableFuture<Void> sweep = new CompletableFuture<>();
    voter.trackSweep(sweep);
    heartbeat.complete(null);
    assertFalse(closed.isDone(), "waits for the sweep, tracked after close()");
    sweep.complete(null);

    assertTrue(closed.isDone());
    assertFalse(closed.isCompletedExceptionally());
    assertEquals(List.of(), events);
  }

  @Test
  void closeReportsHeartbeatFailureBeforeTheSweepStarts() {
    NodeRuntime voter = newNode("V", true);
    CompletableFuture<Void> heartbeat = new CompletableFuture<>();
    voter.trackFlow("HeartbeatFlow", heartbeat);

    CompletableFuture<Void> closed = voter.close();
    IllegalStateException failure = new IllegalStateException("boom");
    heartbeat.completeExceptionally(failure);
    assertTrue(closed.isCompletedExceptionally());
    assertEquals(failure, NodeRuntime.failure(closed));
    assertEquals(List.of("failed"), events);
  }

  private static final Duration WRAP_UP_TIMEOUT = Duration.ofMillis(100);

  /**
   * EPH-34: under CONTINUE, loss hook transactions that can't settle, e.g. queued for a stuck sweep pool, are
   * abandoned past wrapUpTimeout. At maxAbandonedOperations outstanding, a lost instance's hook isn't run at all,
   * not even later; once the transactions settle, the next loss's hook runs again.
   */
  @Test
  void continueBoundsTheLossHooksLeftRunning() throws Exception {
    LossHookStore store = new LossHookStore();
    NodeRuntime continuing =
        newNode(
            "A",
            false,
            EphemraConfig.DEFAULTS.toBuilder()
                .wrapUpTimeoutPolicy(WrapUpTimeoutPolicy.CONTINUE)
                .wrapUpTimeout(WRAP_UP_TIMEOUT)
                .maxAbandonedOperations(1)
                .build(),
            store,
            (tx, lost) -> CompletableFuture.completedFuture(null));

    // The first loss's hook runs, and holds its slot; once the flow continues past it, it's counted as abandoned
    EphemeralNodeInstance first = started("a1");
    assertTrue(continuing.established(first));
    CompletableFuture<Void> unused = continuing.lost(first, LossReason.ABANDON);
    assertEquals(new AbandonedOperations(1, 0, 0), continuing.abandonedLossOperations());
    continuing.continuedPastWrapUp(first);
    // At the limit: the next losses' hooks aren't run
    for (int i = 2; i <= 5; i++) {
      establishAndLose(continuing, "a" + i);
    }
    assertEquals(List.of("a1"), store.lost());
    assertEquals(new AbandonedOperations(1, 1, 4), continuing.abandonedLossOperations());

    // The stuck transaction settles: capacity is back, and withheld hooks stay unrun
    store.transactions.get(0).complete(null);
    assertEquals(new AbandonedOperations(0, 1, 4), continuing.abandonedLossOperations());
    establishAndLose(continuing, "a6");
    store.transactions.get(1).complete(null);
    assertEquals(List.of("a1", "a6"), store.lost());
    Thread.sleep(WRAP_UP_TIMEOUT.toMillis() * 2);
    assertEquals(new AbandonedOperations(0, 1, 4), continuing.abandonedLossOperations());
    assertEquals(List.of("a1", "a6"), store.lost(), "a withheld hook ran later");
  }

  /**
   * EPH-34: KEEP_WAITING waits for each loss hook, so it abandons none, and withholds none: the slot is free again
   * by the time the wrap-up completes, and so before the next loss.
   */
  @Test
  void keepWaitingAbandonsNoLossHooks() throws Exception {
    LossHookStore store = new LossHookStore();
    NodeRuntime waiting =
        newNode(
            "A",
            false,
            EphemraConfig.DEFAULTS.toBuilder()
                .wrapUpTimeout(WRAP_UP_TIMEOUT)
                .maxAbandonedOperations(1)
                .build(),
            store,
            (tx, lost) -> CompletableFuture.completedFuture(null));

    CompletableFuture<Void> wrapUp = establishAndLoseWrapUp(waiting, "a1");
    Thread.sleep(WRAP_UP_TIMEOUT.toMillis() * 3);
    assertFalse(wrapUp.isDone(), "the wrap-up waits for the loss hook");
    assertEquals(new AbandonedOperations(1, 0, 0), waiting.abandonedLossOperations());

    // The flow establishes a new instance only once the wrap-up is done; its loss runs its hook too
    CompletableFuture<Void> released =
        wrapUp.thenRun(() -> assertEquals(0, waiting.abandonedLossOperations().outstanding()));
    store.transactions.get(0).complete(null);
    assertTrue(released.isDone() && !released.isCompletedExceptionally(), "the slot outlived the wrap-up");
    establishAndLose(waiting, "a2");
    assertEquals(List.of("a1", "a2"), store.lost());
    store.transactions.get(1).complete(null);
    assertEquals(new AbandonedOperations(0, 0, 0), waiting.abandonedLossOperations());
  }

  private static void establishAndLose(NodeRuntime runtime, String nodeId) {
    CompletableFuture<Void> unused = establishAndLoseWrapUp(runtime, nodeId);
  }

  /** Returns the lost instance's wrap-up. */
  private static CompletableFuture<Void> establishAndLoseWrapUp(NodeRuntime runtime, String nodeId) {
    EphemeralNodeInstance instance = started(nodeId);
    assertTrue(runtime.established(instance));
    return runtime.lost(instance, LossReason.ABANDON);
  }

  /** Loss hook transactions that settle only when the test completes them, like ones queued for a stuck pool. */
  private static final class LossHookStore implements EphemraStore<Object> {
    final List<CompletableFuture<Void>> transactions = new CopyOnWriteArrayList<>();
    private final List<String> lost = new CopyOnWriteArrayList<>();

    List<String> lost() {
      return List.copyOf(lost);
    }

    @Override
    public CompletableFuture<Void> runLossHook(LostNode node, StoreLossHook<Object> hook) {
      lost.add(node.nodeId());
      CompletableFuture<Void> transaction = new CompletableFuture<>();
      transactions.add(transaction);
      return transaction;
    }

    @Override
    public CompletableFuture<Void> insertNode(InsertedNode node, Instant now, StoreInsertHook<Object> hook) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<EphemeralNodesSnapshot> readEphemeralNodesSnapshot() {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Boolean> upsertMark(NodeMark mark) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Boolean> delete(DeleteRequest request, StoreDeleteHook<Object> hook) {
      throw new UnsupportedOperationException();
    }
  }

  /** The lifecycle doesn't touch the store. */
  private static final class UnusedStore implements EphemraStore<Object> {
    @Override
    public CompletableFuture<Void> insertNode(InsertedNode node, Instant now, StoreInsertHook<Object> hook) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<EphemeralNodesSnapshot> readEphemeralNodesSnapshot() {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Boolean> upsertMark(NodeMark mark) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Boolean> delete(DeleteRequest request, StoreDeleteHook<Object> hook) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Void> runLossHook(LostNode node, StoreLossHook<Object> hook) {
      throw new UnsupportedOperationException();
    }
  }
}
