package com.flower.ephemra.flow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.NodeMark;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import org.junit.jupiter.api.Test;

/** EPH-31: the order a sweep works on its targets in. */
public class SweepQueueTest {
  private final SweepQueue queue = new SweepQueue();
  /** One slot, as if {@code maxAbandonedOperations} were 1. */
  private final AbandonedWork work = new AbandonedWork(1);

  @Test
  void newlyStalledNodesJoinInSnapshotOrder() {
    assertEquals(List.of("a", "b", "c"), deletes(tick("a", "b", "c")));
  }

  @Test
  void anIssuedNodeGoesToTheBack() {
    tick("a", "b", "c");
    settle(issue("a"));
    assertEquals(List.of("b", "c", "a"), deletes(tick("a", "b", "c")));
  }

  @Test
  void aWithheldNodeKeepsItsPlace() {
    tick("a", "b", "c");
    CompletableFuture<Boolean> running = issue("a");
    work.abandon(running);
    CompletableFuture<Boolean> withheld = issue("b");
    assertTrue(withheld.isCompletedExceptionally());
    assertEquals(RejectedExecutionException.class, NodeRuntime.failure(withheld).getClass());
    assertEquals(List.of("b", "c", "a"), queue.queued());
  }

  @Test
  void newlyStalledNodesJoinBehindTheWaitingOnes() {
    tick("a", "b");
    settle(issue("a"));
    // c and d stall after a was issued: behind a, which was attempted, and behind b, which waits
    assertEquals(List.of("b", "a", "c", "d"), deletes(tick("c", "d", "a", "b")));
  }

  @Test
  void aNodeNoLongerStalledLeavesTheQueue() {
    tick("a", "b");
    tick("b");
    assertEquals(List.of("b"), queue.queued());
    // Stalled again: it joins at the back
    assertEquals(List.of("b", "a"), deletes(tick("a", "b")));
  }

  @Test
  void aNodeWithAnOperationRunningGetsNoOtherUntilItSettles() {
    tick("a", "b");
    CompletableFuture<Boolean> running = issue("a");
    assertTrue(queue.running("a"));
    assertEquals(List.of("b"), deletes(tick("a", "b")));
    // ... even once it's no longer stalled, and stalled again
    tick("b");
    assertTrue(queue.running("a"));
    assertEquals(List.of("b"), deletes(tick("a", "b")));

    settle(running);
    assertFalse(queue.running("a"));
    assertEquals(List.of("b", "a"), deletes(tick("a", "b")));
  }

  @Test
  void marksAndDeletesFollowOneOrderWithANodesMarkFirst() {
    tick("a", "b", "c");
    settle(issue("a"));
    // b needs a mark and a delete, c only a delete, and a only a mark
    EphemeralNodesObservationState.TickPlan plan = plan(List.of("a", "b"), List.of("b", "c"), "a", "b", "c");
    queue.order(plan);
    List<String> worked = new ArrayList<>();
    while (!plan.newMarks.isEmpty() || !plan.toDelete.isEmpty()) {
      if (plan.markNext()) {
        worked.add("mark " + plan.newMarks.remove().markedNodeId());
      } else {
        worked.add("delete " + plan.toDelete.remove().node().nodeId());
      }
    }
    assertEquals(List.of("mark b", "delete b", "delete c", "mark a"), worked);
  }

  @Test
  void issuingDoesntReorderTheTickItsIn() {
    EphemeralNodesObservationState.TickPlan plan = plan(List.of("a", "b"), List.of("a", "b"), "a", "b");
    queue.order(plan);
    assertTrue(plan.markNext());
    assertEquals("a", plan.newMarks.remove().markedNodeId());
    settle(issue("a"));
    // The tick goes on with a's delete next: a moves back for the next tick only
    assertFalse(plan.markNext(), "a's delete comes before b's mark");
  }

  /** A tick that finds {@code stalled} stalled, each with a delete to make. */
  private EphemeralNodesObservationState.TickPlan tick(String... stalled) {
    EphemeralNodesObservationState.TickPlan plan = plan(List.of(), List.of(stalled), stalled);
    queue.order(plan);
    return plan;
  }

  private static EphemeralNodesObservationState.TickPlan plan(
      List<String> marks, List<String> deletes, String... stalled) {
    ArrayDeque<NodeMark> newMarks = new ArrayDeque<>();
    for (String nodeId : marks) {
      newMarks.add(new NodeMark(nodeId, "v", 1, 10_000, Instant.EPOCH));
    }
    ArrayDeque<DeleteRequest> toDelete = new ArrayDeque<>();
    for (String nodeId : deletes) {
      EphemeralNodeRecord node =
          new EphemeralNodeRecord(nodeId, "B", false, 1, Instant.EPOCH, EphemraConfig.DEFAULTS);
      toDelete.add(new DeleteRequest(node, List.of("v"), 1, "v"));
    }
    return new EphemeralNodesObservationState.TickPlan(newMarks, toDelete, List.of(stalled));
  }

  private static List<String> deletes(EphemeralNodesObservationState.TickPlan plan) {
    return plan.toDelete.stream().map(request -> request.node().nodeId()).toList();
  }

  /** Issues an operation on {@code nodeId} that runs until settled. */
  private CompletableFuture<Boolean> issue(String nodeId) {
    return queue.issue(work, nodeId, "delete of " + nodeId, CompletableFuture::new);
  }

  private static void settle(CompletableFuture<Boolean> operation) {
    operation.complete(false);
  }
}
