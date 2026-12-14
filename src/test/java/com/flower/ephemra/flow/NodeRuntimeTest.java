package com.flower.ephemra.flow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.ephemra.DeleteHook;
import com.flower.ephemra.EphemeralNodeListener;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.LossHook;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.LostNode;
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
import org.junit.jupiter.api.Test;

/** The node's lifecycle when one of its Flows fails: what's published, and what the listener is told. */
public class NodeRuntimeTest {
  private final List<String> events = new CopyOnWriteArrayList<>();
  /** The listener's wrap-up of a lost instance. */
  private CompletableFuture<Void> wrapUp = CompletableFuture.completedFuture(null);
  private final NodeRuntime node =
      NodeRuntime.create(
          "A",
          false,
          EphemraConfig.DEFAULTS,
          new UnusedStore(),
          DeleteHook.none(),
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

  /** The lifecycle doesn't touch the store. */
  private static final class UnusedStore implements EphemraStore<Object> {
    @Override
    public CompletableFuture<Void> ensureEntity(String entityId) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Void> insertNode(String nodeId, String ownerEntityId, boolean voting, Instant now) {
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
    public CompletableFuture<Boolean> delete(DeleteRequest request, DeleteHook<Object> hook) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Void> runLossHook(LostNode node, LossHook<Object> hook) {
      throw new UnsupportedOperationException();
    }
  }
}
