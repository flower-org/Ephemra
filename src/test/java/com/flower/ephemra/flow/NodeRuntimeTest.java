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
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.NodeMark;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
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
    return NodeRuntime.create(
        ownerEntityId,
        voting,
        EphemraConfig.DEFAULTS,
        new UnusedStore(),
        StoreInsertHook.none(),
        StoreDeleteHook.none(),
        null,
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
