package com.flower.ephemra.flow;

import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.NodeMark;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The order in which a voter's sweep works on its targets, so that slow targets can't starve the others (EPH-31).
 *
 * <p>The sweep has at most {@code maxAbandonedOperations} abandoned operations, and a tick ends at the first one
 * withheld. Worked in snapshot order, the same slow targets would come first on every tick, and take every slot
 * again as soon as one frees up; a healthy target behind them would wait forever. So each stalled node has a place
 * in a queue: it joins at the back when first seen stalled, and goes to the back again each time an operation on
 * it is issued. A withheld operation wasn't issued, so its node keeps its place. Each tick works on its targets in
 * this order, marks and deletes alike (a node's mark before its delete), so every waiting target gets a slot after
 * at most the targets ahead of it in the queue. A node that is no longer stalled, e.g. deleted or heartbeating
 * again, leaves the queue.
 *
 * <p>A node with an operation still running, e.g. one abandoned by an earlier tick, gets no other until it settles:
 * the second would likely wait on the same row lock, and take a slot from another target.
 *
 * <p>Only the order is decided here. Each tick still plans from a fresh snapshot, and the store checks each mark and
 * delete against the database, so a node that heartbeats again isn't deleted from an old plan.
 *
 * <p>The places are used only by {@link ExpirySweepFlow}'s steps, which run one at a time. The running operations
 * settle on any thread.
 */
final class SweepQueue {
  /** Each stalled node's place: the lower, the sooner. */
  private final Map<String, Long> places = new HashMap<>();
  private long nextPlace;
  /** Each node's last issued operation, until it settles. */
  private final ConcurrentMap<String, CompletableFuture<?>> running = new ConcurrentHashMap<>();

  /**
   * Orders the plan's marks and deletes by their nodes' places, and drops those on nodes with an operation still
   * running. Nodes no longer stalled leave the queue; newly stalled ones join it at the back, in snapshot order.
   */
  void order(EphemeralNodesObservationState.TickPlan plan) {
    places.keySet().retainAll(new HashSet<>(plan.stalled));
    for (String nodeId : plan.stalled) {
      places.computeIfAbsent(nodeId, k -> nextPlace++);
    }
    // The places this tick's order is decided by: issuing an operation moves its node back for the next tick only
    Map<String, Long> tickPlaces = new HashMap<>(places);
    plan.order(tickPlaces);
    sort(plan.newMarks, NodeMark::markedNodeId, tickPlaces);
    sort(plan.toDelete, request -> request.node().nodeId(), tickPlaces);
  }

  private <T> void sort(Deque<T> work, Function<T, String> nodeId, Map<String, Long> tickPlaces) {
    List<T> sorted = new ArrayList<>(work);
    sorted.removeIf(item -> running(nodeId.apply(item)));
    sorted.sort(Comparator.comparingLong(item -> tickPlaces.get(nodeId.apply(item))));
    work.clear();
    work.addAll(sorted);
  }

  /** Whether an operation on {@code nodeId} was issued and hasn't settled yet. */
  boolean running(String nodeId) {
    CompletableFuture<?> operation = running.get(nodeId);
    return operation != null && !operation.isDone();
  }

  /**
   * Issues an operation on {@code nodeId} through {@code work}, and moves the node to the back of the queue; unless
   * {@code work} withholds it, which leaves the node's place as it is.
   */
  <T> CompletableFuture<T> issue(
      AbandonedWork work, String nodeId, String what, Supplier<CompletableFuture<T>> operation) {
    return work.issue(
        what,
        () -> {
          CompletableFuture<T> issued = operation.get();
          places.put(nodeId, nextPlace++);
          running.put(nodeId, issued);
          CompletableFuture<?> unused = issued.whenComplete((result, error) -> running.remove(nodeId, issued));
          return issued;
        });
  }

  /** The nodes in the queue, front first. */
  List<String> queued() {
    List<String> queued = new ArrayList<>(places.keySet());
    queued.sort(Comparator.comparingLong(places::get));
    return queued;
  }
}
