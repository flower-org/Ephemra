package com.flower.ephemra.flow;

import com.flower.anno.event.DisableDefaultEventProfiles;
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
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.ExpireRequest;
import com.flower.ephemra.store.NodeMark;
import com.flower.eventbus.FlowEventBus;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * A voting node's expiry sweep: runs the Mark / Check / Mark expired / Delete tick every {@code T}, voting as the
 * node's current instance while one is established. See docs/design.md#expiry-sweep.
 *
 * <p>Started by the node's {@link HeartbeatFlow} as a child Flow. Public only so that Flower can run it; not part
 * of Ephemra's API.
 *
 * <p>WAIT is an event bus wait for the tick interval that also wakes when the current instance is lost, or on
 * close. The sweep then stops voting, clears its stall map, and waits for the next instance.
 */
@FlowType(
    firstStep = "AWAIT_INSTANCE",
    note = "Voting node's expiry sweep: Mark, Check, Mark expired, Delete every T")
@DisableDefaultEventProfiles(all = true)
public class ExpirySweepFlow {
  @State final NodeRuntime node;
  @State final EphemeralNodesObservationState observedNodes = new EphemeralNodesObservationState();
  /** The instance this sweep votes as. */
  @State(init = Init.INITIALIZED) EphemeralNodeInstance voter = new EphemeralNodeInstance("");
  @State(init = Init.INITIALIZED)
  EphemeralNodesObservationState.TickPlan plan = EphemeralNodesObservationState.TickPlan.empty();
  /** The future AWAIT_INSTANCE waits for: the node's next established instance. */
  @State(init = Init.INITIALIZED)
  CompletableFuture<EphemeralNodeInstance> awaited = new CompletableFuture<>();
  /** The candidate EXPIRE is expiring. */
  @State(init = Init.INITIALIZED) String expiring = "";

  public ExpirySweepFlow(NodeRuntime node) {
    this.node = node;
  }

  /** Waits until the node establishes an instance, checking for close every {@code T}. */
  @StepFunction(transit = "AFTER_AWAIT_INSTANCE", note = "Wait until the node is established")
  static CompletableFuture<Optional<CompletableFuture<?>>> AWAIT_INSTANCE(
      @In NodeRuntime node,
      @EventBus FlowEventBus bus,
      @Out OutPrm<CompletableFuture<EphemeralNodeInstance>> awaited) {
    CompletableFuture<EphemeralNodeInstance> established = node.establishedInstance();
    awaited.setOutValue(established);
    bus.register(established);
    bus.register(node.closeSignal);
    return bus.next(node.config.tickInterval());
  }

  @TransitFunction
  static Transition AFTER_AWAIT_INSTANCE(
      @In NodeRuntime node,
      @In EphemeralNodesObservationState observedNodes,
      @In CompletableFuture<EphemeralNodeInstance> awaited,
      @InRet Optional<CompletableFuture<?>> fired,
      @EventBus FlowEventBus bus,
      @Out(out = Output.OPTIONAL) OutPrm<EphemeralNodeInstance> voter,
      @StepRef(note = "not established yet: keep waiting") Transition AWAIT_INSTANCE,
      @StepRef(note = "instance established: start voting") Transition WAIT,
      @Terminal(note = "close requested") Transition END) {
    if (fired.isPresent() && fired.get() == awaited) {
      if (!awaited.isCompletedExceptionally()) {
        EphemeralNodeInstance instance = awaited.getNow(null);
        voter.setOutValue(instance);
        bus.register(instance.ended);
        observedNodes.clear();
        node.votingNow(true);
        return WAIT;
      }
      // The established future fails only when the node is closed
      return stopVoting(node, END);
    }
    if (fired.isEmpty()) {
      return AWAIT_INSTANCE;
    }
    bus.unregister(awaited);
    return onClose(node, fired.get(), END);
  }

  /** Waits {@code T} before the next tick; the voter's instance being lost, or close, end the wait early. */
  @StepFunction(transit = "AFTER_WAIT", note = "Wait T; wake early if the node is lost, or on close")
  static CompletableFuture<Optional<CompletableFuture<?>>> WAIT(
      @In NodeRuntime node, @EventBus FlowEventBus bus) {
    return bus.next(node.config.tickInterval());
  }

  @TransitFunction
  static Transition AFTER_WAIT(
      @In NodeRuntime node,
      @In EphemeralNodesObservationState observedNodes,
      @In EphemeralNodeInstance voter,
      @InRet Optional<CompletableFuture<?>> fired,
      @StepRef(note = "tick interval elapsed") Transition READ,
      @StepRef(note = "voter's instance lost: stop voting") Transition AWAIT_INSTANCE,
      @Terminal(note = "close requested") Transition END) {
    if (fired.isEmpty()) {
      return READ;
    }
    if (fired.get() == voter.ended) {
      // The others already count the lost instance as dead: stop voting until a new one is established
      observedNodes.clear();
      return stopVoting(node, AWAIT_INSTANCE);
    }
    return onClose(node, fired.get(), END);
  }

  @StepFunction(transit = "AFTER_READ", note = "Read ACTIVE nodes and marks, then Mark and Check")
  static CompletableFuture<Snapshot> READ(@In NodeRuntime node, @Exec Executor exec) {
    return node.store
        .readEphemeralNodeRecords()
        .thenComposeAsync(
            nodes -> node.store.readMarks().thenApply(marks -> new Snapshot(nodes, marks)), exec);
  }

  /** Mark and Check, on this voter's stall map. */
  @TransitFunction
  static Transition AFTER_READ(
      @In NodeRuntime node,
      @In EphemeralNodeInstance voter,
      @In EphemeralNodesObservationState observedNodes,
      @InRetOrException ReturnValueOrException<Snapshot> read,
      @Out(out = Output.OPTIONAL) OutPrm<EphemeralNodesObservationState.TickPlan> plan,
      @StepRef(note = "tick planned") Transition WRITE_MARKS,
      @StepRef(note = "read failed, or node lost") Transition WAIT) {
    if (read.exception().isEmpty() && !voter.ended.isDone()) {
      Snapshot snapshot = read.returnValue().orElseThrow();
      plan.setOutValue(observedNodes.process(node, voter, snapshot.nodes, snapshot.marks));
      return WRITE_MARKS;
    }
    read.exception().ifPresent(error -> node.warn("tick read failed", error));
    return WAIT;
  }

  @StepFunction(transit = "AFTER_WRITE_MARKS", note = "Upsert this voter's new marks")
  static CompletableFuture<Void> WRITE_MARKS(@In NodeRuntime node, @In EphemeralNodesObservationState.TickPlan plan) {
    return node.store.upsertMarks(plan.newMarks);
  }

  @TransitFunction
  static Transition AFTER_WRITE_MARKS(
      @In NodeRuntime node,
      @In EphemeralNodeInstance voter,
      @In EphemeralNodesObservationState.TickPlan plan,
      @InRetOrException ReturnValueOrException<Void> written,
      @StepRef(note = "written, candidates to expire") Transition EXPIRE,
      @StepRef(note = "write failed, or nothing to expire") Transition DELETE) {
    if (written.exception().isEmpty()) {
      return mayExpire(node, voter, plan) ? EXPIRE : DELETE;
    }
    node.warn("writing marks failed", written.exception().get());
    return DELETE;
  }

  /** Mark expired: one conditional transition, for the next candidate. */
  @StepFunction(
      transit = "AFTER_EXPIRE",
      note = "Conditional ACTIVE -> EXPIRED with the expiry hook, for one candidate")
  static CompletableFuture<Boolean> EXPIRE(
      @In NodeRuntime node,
      @In EphemeralNodesObservationState.TickPlan plan,
      @Out OutPrm<String> expiring) {
    ExpireRequest request = plan.toExpire.remove();
    expiring.setOutValue(request.node().nodeId());
    return node.expire(request);
  }

  @TransitFunction
  static Transition AFTER_EXPIRE(
      @In NodeRuntime node,
      @In EphemeralNodeInstance voter,
      @In EphemeralNodesObservationState observedNodes,
      @In EphemeralNodesObservationState.TickPlan plan,
      @In String expiring,
      @InRetOrException ReturnValueOrException<Boolean> expired,
      @StepRef(note = "next candidate") Transition EXPIRE,
      @StepRef(note = "no candidate left, or stopped voting") Transition DELETE) {
    if (expired.returnValue().orElse(false)) {
      observedNodes.expired(expiring);
      NodeRuntime.LOGGER.info("Ephemra: expired node " + expiring);
    }
    // Not expired by this voter: another voter expired it, it heartbeated, the quorum isn't met, or it failed
    expired.exception().ifPresent(error -> node.warn("expire of " + expiring + " failed", error));
    return mayExpire(node, voter, plan) ? EXPIRE : DELETE;
  }

  /** Delete: tombstones past {@code tombstoneGrace} with their marks and the delete hook, then stale marks. */
  @StepFunction(transit = "AFTER_DELETE", note = "Delete old tombstones with the delete hook, and stale marks")
  static CompletableFuture<Void> DELETE(
      @In NodeRuntime node, @In EphemeralNodesObservationState.TickPlan plan, @Exec Executor exec) {
    CompletableFuture<Integer> deleted =
        node.deleteExpired(plan.wallNow.minus(node.config.tombstoneGrace()), node.config.deleteBatchSize());
    if (plan.hasStaleMarks) {
      return deleted.thenComposeAsync(count -> node.store.deleteStaleMarks(), exec).thenApply(count -> null);
    } else {
      return deleted.thenApply(count -> null);
    }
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

  /** Whether EXPIRE should run: candidates are left, and this node still votes as {@code voter}. */
  private static boolean mayExpire(
      NodeRuntime node, EphemeralNodeInstance voter, EphemeralNodesObservationState.TickPlan plan) {
    boolean stillVoting = !voter.ended.isDone() && !node.closing();
    if (stillVoting) {
      return !plan.toExpire.isEmpty();
    } else {
      // A node whose instance is lost stops voting immediately
      plan.toExpire.clear();
      return false;
    }
  }

  private static Transition stopVoting(NodeRuntime node, Transition next) {
    node.votingNow(false);
    return next;
  }

  /** Close requested: the sweep ends. */
  private static Transition onClose(NodeRuntime node, CompletableFuture<?> fired, Transition end) {
    // Besides the futures a step waits for, only the close signal is registered on the bus
    if (fired != node.closeSignal) {
      throw new IllegalStateException("unexpected future on the event bus: " + fired);
    }
    return stopVoting(node, end);
  }

  /** One read of the {@code ACTIVE} nodes and all marks. */
  static final class Snapshot {
    final List<EphemeralNodeRecord> nodes;
    final List<NodeMark> marks;

    Snapshot(List<EphemeralNodeRecord> nodes, List<NodeMark> marks) {
      this.nodes = nodes;
      this.marks = marks;
    }
  }
}
