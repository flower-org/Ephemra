package com.flower.ephemra.flow;

import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.Init;
import com.flower.anno.flow.State;
import com.flower.anno.functions.StepFunction;
import com.flower.anno.functions.TransitFunction;
import com.flower.anno.params.common.EventBus;
import com.flower.anno.params.common.Exec;
import com.flower.anno.params.common.In;
import com.flower.anno.params.common.Out;
import com.flower.anno.params.common.Output;
import com.flower.anno.params.transit.InRet;
import com.flower.anno.params.transit.InRetOrException;
import com.flower.anno.params.transit.StepRef;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.OutPrm;
import com.flower.conf.ReturnValueOrException;
import com.flower.conf.Transition;
import com.flower.ephemra.store.ActiveNode;
import com.flower.ephemra.store.ExpireRequest;
import com.flower.ephemra.store.NodeMark;
import com.flower.eventbus.FlowEventBus;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * A voting node's expiry sweep: runs the Mark / Check / Mark expired / Delete tick every {@code T}, voting as the
 * node's current incarnation while one is established. See docs/design.md#expiry-sweep.
 *
 * <p>Started by the node's {@link HeartbeatFlow} as a child Flow. Public only so that Flower can run it; not part
 * of Ephemra's API.
 *
 * <p>WAIT is an event bus wait for the tick interval that also wakes when the current incarnation is lost, or on
 * close. The sweep then stops voting, clears its stall map, and waits for the next incarnation.
 */
@FlowType(
    firstStep = "AWAIT_INCARNATION",
    note = "Voting node's expiry sweep: Mark, Check, Mark expired, Delete every T")
public class ExpirySweepFlow {
  enum Wake {
    TICK,
    ESTABLISHED,
    LOST,
    CLOSE
  }

  enum ExpireResult {
    /** Nothing left to expire this tick, or the node stopped voting. */
    NONE,
    WON,
    NOT_WON
  }

  @State final NodeRuntime node;
  @State final Observations observations = new Observations();
  /** The incarnation this sweep votes as. */
  @State(init = Init.INITIALIZED) Incarnation voter = new Incarnation("");
  @State(init = Init.INITIALIZED) Observations.TickPlan plan = Observations.TickPlan.empty();
  /** The node EXPIRE tried last, for diagnostics. */
  @State(init = Init.INITIALIZED) String expiring = "";

  public ExpirySweepFlow(NodeRuntime node) {
    this.node = node;
  }

  /** Waits until an incarnation is established, or for close. */
  // next() returns a future of a future, which Error Prone flags
  @SuppressWarnings("FutureReturnValueIgnored")
  @StepFunction(transit = "AFTER_AWAIT_INCARNATION", note = "Wait until the node is established")
  static CompletableFuture<Wake> AWAIT_INCARNATION(@In NodeRuntime node, @EventBus FlowEventBus bus) {
    bus.register(node.closeSignal);
    CompletableFuture<Incarnation> established = node.establishedIncarnation();
    bus.register(established);
    return bus.next()
        .thenApply(
            fired ->
                fired == established && !established.isCompletedExceptionally()
                    ? Wake.ESTABLISHED
                    : Wake.CLOSE);
  }

  @TransitFunction
  static Transition AFTER_AWAIT_INCARNATION(
      @In NodeRuntime node,
      @In Observations observations,
      @InRet Wake wake,
      @EventBus FlowEventBus bus,
      @Out(out = Output.OPTIONAL) OutPrm<Incarnation> voter,
      @StepRef(note = "established: start voting") Transition WAIT,
      @Terminal(note = "closed") Transition END) {
    if (wake != Wake.ESTABLISHED || node.closing()) {
      node.votingNow(false);
      return END;
    }
    Incarnation incarnation = node.establishedIncarnation().join();
    voter.setOutValue(incarnation);
    bus.register(incarnation.ended);
    observations.clear();
    node.votingNow(true);
    return WAIT;
  }

  /** Waits {@code T}, waking early if the incarnation is lost, or on close. */
  @StepFunction(transit = "AFTER_WAIT", note = "Wait T; wake early if the node is lost, or on close")
  static CompletableFuture<Wake> WAIT(
      @In NodeRuntime node, @In Incarnation voter, @EventBus FlowEventBus bus) {
    return bus.next(node.config.tickInterval())
        .thenApply(
            fired ->
                fired.isEmpty() ? Wake.TICK : fired.get() == voter.ended ? Wake.LOST : Wake.CLOSE);
  }

  @TransitFunction
  static Transition AFTER_WAIT(
      @In NodeRuntime node,
      @In Observations observations,
      @InRet Wake wake,
      @StepRef(note = "T passed") Transition READ,
      @StepRef(note = "node lost: stop voting") Transition AWAIT_INCARNATION,
      @Terminal(note = "closed") Transition END) {
    if (wake == Wake.CLOSE || node.closing()) {
      node.votingNow(false);
      return END;
    }
    if (wake == Wake.LOST) {
      // The others already count the lost incarnation as dead: stop voting until a new one is established
      node.votingNow(false);
      observations.clear();
      return AWAIT_INCARNATION;
    }
    return READ;
  }

  @StepFunction(transit = "AFTER_READ", note = "Read ACTIVE nodes and marks, then Mark and Check")
  static CompletableFuture<Snapshot> READ(@In NodeRuntime node, @Exec Executor exec) {
    return node.store
        .readActiveNodes()
        .thenComposeAsync(
            nodes -> node.store.readMarks().thenApply(marks -> new Snapshot(nodes, marks)), exec);
  }

  /** Mark and Check, on this voter's stall map. */
  @TransitFunction
  static Transition AFTER_READ(
      @In NodeRuntime node,
      @In Incarnation voter,
      @In Observations observations,
      @InRetOrException ReturnValueOrException<Snapshot> read,
      @Out(out = Output.OPTIONAL) OutPrm<Observations.TickPlan> plan,
      @StepRef(note = "tick planned") Transition WRITE_MARKS,
      @StepRef(note = "read failed, or node lost") Transition WAIT) {
    if (read.exception().isPresent()) {
      node.warn("tick read failed", read.exception().get());
      return WAIT;
    }
    Snapshot snapshot = read.returnValue().orElseThrow();
    if (voter.ended.isDone()) {
      return WAIT;
    }
    plan.setOutValue(observations.process(node, voter, snapshot.nodes, snapshot.marks));
    return WRITE_MARKS;
  }

  @StepFunction(transit = "AFTER_WRITE_MARKS", note = "Upsert this voter's new marks")
  static CompletableFuture<Void> WRITE_MARKS(@In NodeRuntime node, @In Observations.TickPlan plan) {
    return node.store.upsertMarks(plan.newMarks);
  }

  @TransitFunction
  static Transition AFTER_WRITE_MARKS(
      @In NodeRuntime node,
      @InRetOrException ReturnValueOrException<Void> written,
      @StepRef(note = "written") Transition EXPIRE,
      @StepRef(note = "write failed") Transition DELETE) {
    if (written.exception().isPresent()) {
      node.warn("writing marks failed", written.exception().get());
      return DELETE;
    }
    return EXPIRE;
  }

  /** Mark expired: one conditional transition per candidate, looping back until none are left. */
  @StepFunction(
      transit = "AFTER_EXPIRE",
      note = "Conditional ACTIVE -> EXPIRED with the expiry hook, for one candidate")
  static CompletableFuture<ExpireResult> EXPIRE(
      @In NodeRuntime node,
      @In Incarnation voter,
      @In Observations.TickPlan plan,
      @Out(out = Output.OPTIONAL) OutPrm<String> expiring) {
    ExpireRequest request = plan.toExpire.poll();
    // A node whose incarnation is lost stops voting immediately
    if (request == null || voter.ended.isDone() || node.closing()) {
      plan.toExpire.clear();
      return CompletableFuture.completedFuture(ExpireResult.NONE);
    }
    expiring.setOutValue(request.node().nodeId());
    return node.expire(request).thenApply(won -> won ? ExpireResult.WON : ExpireResult.NOT_WON);
  }

  @TransitFunction
  static Transition AFTER_EXPIRE(
      @In NodeRuntime node,
      @In Observations observations,
      @In String expiring,
      @InRetOrException ReturnValueOrException<ExpireResult> result,
      @StepRef(note = "next candidate") Transition EXPIRE,
      @StepRef(note = "none left") Transition DELETE) {
    if (result.exception().isPresent()) {
      node.warn("expire of " + expiring + " failed", result.exception().get());
      return EXPIRE;
    }
    ExpireResult value = result.returnValue().orElse(ExpireResult.NONE);
    if (value == ExpireResult.NONE) {
      return DELETE;
    }
    if (value == ExpireResult.WON) {
      observations.expired(expiring);
      NodeRuntime.LOGGER.info("Ephemra: expired node " + expiring);
    }
    return EXPIRE;
  }

  /** Delete: tombstones past {@code tombstoneGrace} with their marks, then stale marks. */
  @StepFunction(transit = "AFTER_DELETE", note = "Delete old tombstones, and stale marks")
  static CompletableFuture<Void> DELETE(
      @In NodeRuntime node, @In Observations.TickPlan plan, @Exec Executor exec) {
    CompletableFuture<Integer> deleted =
        node.store.deleteExpired(
            plan.wallNow.minus(node.config.tombstoneGrace()), node.config.deleteBatchSize());
    if (!plan.hasStaleMarks) {
      return deleted.thenApply(count -> null);
    }
    return deleted.thenComposeAsync(count -> node.store.deleteStaleMarks(), exec).thenApply(count -> null);
  }

  @TransitFunction
  static Transition AFTER_DELETE(
      @In NodeRuntime node,
      @InRetOrException ReturnValueOrException<Void> deleted,
      @StepRef(note = "done") Transition WAIT) {
    if (deleted.exception().isPresent()) {
      node.warn("delete failed", deleted.exception().get());
    }
    return WAIT;
  }

  /** One read of the {@code ACTIVE} nodes and all marks. */
  static final class Snapshot {
    final List<ActiveNode> nodes;
    final List<NodeMark> marks;

    Snapshot(List<ActiveNode> nodes, List<NodeMark> marks) {
      this.nodes = nodes;
      this.marks = marks;
    }
  }
}
