package com.flower.ephemra.flow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.engine.function.FlowerOutPrm;
import com.flower.ephemra.EphemeralNodeListener;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.InsertedNode;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.StoreDeleteHook;
import com.flower.ephemra.StoreInsertHook;
import com.flower.ephemra.StoreLossHook;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.NodeMark;
import com.flower.eventbus.FlowEventBus;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * WRITE_MARK and DELETE check that their voter still votes right before they issue their query: the step can run
 * well after its transition was chosen, e.g. after a freeze, by when the instance may be lost, the node closing, or
 * the loss deadline past.
 */
public class ExpirySweepFlowStepsTest {
  private final AtomicLong nanos = new AtomicLong(1_000_000_000L);
  /** The store's operations, in order. */
  private final List<String> issued = new CopyOnWriteArrayList<>();
  private final NodeRuntime node =
      NodeRuntime.create(
          "A",
          true,
          EphemraConfig.DEFAULTS,
          new RecordingStore(),
          StoreInsertHook.none(),
          StoreDeleteHook.none(),
          null,
          Clock.fixed(Instant.EPOCH, ZoneOffset.UTC),
          nanos::get,
          new EphemeralNodeListener() {
            @Override
            public void onEstablished(String nodeId) {}

            @Override
            public CompletableFuture<Void> onLost(String nodeId, LossReason reason) {
              return CompletableFuture.completedFuture(null);
            }
          },
          anomaly -> {});
  private final EphemeralNodeInstance voter = new EphemeralNodeInstance("v");

  {
    voter.start(nanos.get());
  }

  @Test
  void aVoterStillVotingIssuesItsWrites() {
    EphemeralNodesObservationState.TickPlan plan = plan();
    writeMark(plan);
    delete(plan);
    assertEquals(List.of("mark n1", "delete n1"), issued);
  }

  @Test
  void aLostVoterIssuesNothing() {
    voter.ended.complete(LossReason.ABANDON);
    assertIssuesNothing();
  }

  @Test
  void aVoterPastItsLossDeadlineIssuesNothing() {
    nanos.addAndGet(EphemraConfig.DEFAULTS.localLossTimeout().toNanos());
    assertIssuesNothing();
  }

  @Test
  void aClosingVoterIssuesNothing() {
    CompletableFuture<Void> unused = node.close();
    assertIssuesNothing();
  }

  private void assertIssuesNothing() {
    for (Consumer<EphemeralNodesObservationState.TickPlan> step :
        List.<Consumer<EphemeralNodesObservationState.TickPlan>>of(this::writeMark, this::delete)) {
      EphemeralNodesObservationState.TickPlan plan = plan();
      step.accept(plan);
      assertTrue(plan.newMarks.isEmpty() && plan.toDelete.isEmpty(), "the rest of the tick's plan is dropped");
    }
    assertEquals(List.of(), issued);
  }

  private void writeMark(EphemeralNodesObservationState.TickPlan plan) {
    FlowerOutPrm<CompletableFuture<Boolean>> write = new FlowerOutPrm<>();
    Optional<CompletableFuture<?>> fired =
        ExpirySweepFlow.WRITE_MARK(node, voter, plan, new FlowEventBus(), new FlowerOutPrm<>(), write).join();
    assertEquals(write.getOpt(), fired, "the step completes with its own write");
  }

  private void delete(EphemeralNodesObservationState.TickPlan plan) {
    FlowerOutPrm<CompletableFuture<Boolean>> delete = new FlowerOutPrm<>();
    Optional<CompletableFuture<?>> fired =
        ExpirySweepFlow.DELETE(node, voter, plan, new FlowEventBus(), new FlowerOutPrm<>(), delete).join();
    assertEquals(delete.getOpt(), fired, "the step completes with its own delete");
  }

  /** One new mark on {@code n1}, and {@code n1} to delete. */
  private EphemeralNodesObservationState.TickPlan plan() {
    EphemeralNodeRecord n1 = new EphemeralNodeRecord("n1", "B", false, 3, Instant.EPOCH, EphemraConfig.DEFAULTS);
    ArrayDeque<NodeMark> marks = new ArrayDeque<>(List.of(new NodeMark("n1", "v", 3, 10_000, Instant.EPOCH)));
    ArrayDeque<DeleteRequest> deletes = new ArrayDeque<>(List.of(new DeleteRequest(n1, List.of("v"), 1, "v")));
    return new EphemeralNodesObservationState.TickPlan(marks, deletes, List.of("n1"));
  }

  private final class RecordingStore implements EphemraStore<Object> {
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
      issued.add("mark " + mark.markedNodeId());
      return CompletableFuture.completedFuture(true);
    }

    @Override
    public CompletableFuture<Boolean> delete(DeleteRequest request, StoreDeleteHook<Object> hook) {
      issued.add("delete " + request.node().nodeId());
      return CompletableFuture.completedFuture(true);
    }

    @Override
    public CompletableFuture<Void> runLossHook(LostNode node, StoreLossHook<Object> hook) {
      throw new UnsupportedOperationException();
    }
  }
}
