package com.flower.ephemra.flow;

import com.flower.anno.event.DisableDefaultEventProfiles;
import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.Init;
import com.flower.anno.flow.State;
import com.flower.anno.functions.StepFunction;
import com.flower.anno.functions.TransitFunction;
import com.flower.anno.params.common.EventBus;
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
import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.NodeMark;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.eventbus.FlowEventBus;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;

/**
 * A voting node's expiry sweep: runs the Mark / Check / Delete tick every {@code T}, voting as the node's current
 * instance while one is established. See docs/design.md#expiry-sweep.
 *
 * <p>Started by the node's {@link HeartbeatFlow} as a child Flow. Public only so that Flower can run it; not part
 * of Ephemra's API.
 *
 * <p>WAIT is an event bus wait for the tick interval that also wakes when the current instance is lost, or on
 * close. The sweep then stops voting, clears its stall map, and waits for the next instance.
 *
 * <p>A tick works on its marks and deletes in the order of the node's {@link SweepQueue}, so slow targets can't
 * starve the others (EPH-31).
 */
@FlowType(
    firstStep = "AWAIT_INSTANCE",
    note = "Voting node's expiry sweep: Mark, Check, Delete every T")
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
  /** READ's query. */
  @State(init = Init.INITIALIZED)
  CompletableFuture<EphemeralNodesSnapshot> reading = new CompletableFuture<>();
  /** The node WRITE_MARK is marking, and its write. */
  @State(init = Init.INITIALIZED) String marking = "";
  @State(init = Init.INITIALIZED) CompletableFuture<Boolean> markWrite = new CompletableFuture<>();
  /** The candidate DELETE is deleting, and its delete. */
  @State(init = Init.INITIALIZED) String deleting = "";
  @State(init = Init.INITIALIZED) CompletableFuture<Boolean> nodeDelete = new CompletableFuture<>();

  /**
   * The write or delete of a step that didn't issue it: its voter stopped voting after the transition to the step
   * was chosen. Never on the event bus.
   */
  private static final CompletableFuture<Boolean> NOT_ISSUED = CompletableFuture.completedFuture(false);

  public ExpirySweepFlow(NodeRuntime node) {
    this.node = node;
  }

  /**
   * Waits until the node establishes an instance, or close. Both are signalled, so the wait has no timeout, and each
   * future is registered once: registering one again after it fired, but before it was delivered, would queue it
   * twice, and its second delivery would reach a wait that doesn't expect it (EPH-28).
   */
  @StepFunction(transit = "AFTER_AWAIT_INSTANCE", note = "Wait until the node is established")
  @SuppressWarnings("FutureReturnValueIgnored") // A future of the fired future: the bus's own result type
  static CompletableFuture<CompletableFuture<?>> AWAIT_INSTANCE(
      @In NodeRuntime node,
      @EventBus FlowEventBus bus,
      @Out OutPrm<CompletableFuture<EphemeralNodeInstance>> awaited) {
    CompletableFuture<EphemeralNodeInstance> established = node.establishedInstance();
    awaited.setOutValue(established);
    bus.register(established);
    bus.register(node.closeSignal);
    return bus.next();
  }

  @TransitFunction
  static Transition AFTER_AWAIT_INSTANCE(
      @In NodeRuntime node,
      @In EphemeralNodesObservationState observedNodes,
      @In CompletableFuture<EphemeralNodeInstance> awaited,
      @InRet CompletableFuture<?> fired,
      @EventBus FlowEventBus bus,
      @Out(out = Output.OPTIONAL) OutPrm<EphemeralNodeInstance> voter,
      @StepRef(note = "instance established: start voting") Transition WAIT,
      @Terminal(note = "close requested") Transition END) {
    if (fired == awaited) {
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
    bus.unregister(awaited);
    return onClose(node, fired, END);
  }

  /** Waits {@code T} before the next tick; the voter's instance being lost, or close, end the wait early. */
  @StepFunction(transit = "AFTER_WAIT", note = "Wait T; wake early if the node is lost, or on close")
  static CompletableFuture<Optional<CompletableFuture<?>>> WAIT(
      @In NodeRuntime node, @EventBus FlowEventBus bus) {
    node.sweepTick(node.sweepTicks.tickEnded(node.nanoTime(), node.observing()));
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
    return onLostOrClose(node, observedNodes, voter, fired.get(), AWAIT_INSTANCE, END);
  }

  /** Reads nodes and marks, waiting at most {@code sweepTimeout}; the voter's instance being lost, or close, end it. */
  @StepFunction(
      transit = "AFTER_READ",
      note = "Read nodes and all marks in one query, at most sweepTimeout; then Mark and Check")
  static CompletableFuture<Optional<CompletableFuture<?>>> READ(
      @In NodeRuntime node,
      @In EphemeralNodeInstance voter,
      @EventBus FlowEventBus bus,
      @Out OutPrm<CompletableFuture<EphemeralNodesSnapshot>> reading) {
    node.sweepTicks.tickStarted(voter.nodeId, node.observedNanoTime());
    CompletableFuture<EphemeralNodesSnapshot> read =
        node.sweepReads.issue("tick read", node.store::readEphemeralNodesSnapshot);
    reading.setOutValue(read);
    bus.register(read);
    return bus.next(node.config.sweepTimeout());
  }

  /** Mark and Check, on this voter's stall map. */
  @TransitFunction
  static Transition AFTER_READ(
      @In NodeRuntime node,
      @In EphemeralNodeInstance voter,
      @In EphemeralNodesObservationState observedNodes,
      @In CompletableFuture<EphemeralNodesSnapshot> reading,
      @InRet Optional<CompletableFuture<?>> fired,
      @EventBus FlowEventBus bus,
      @Out(out = Output.OPTIONAL) OutPrm<EphemeralNodesObservationState.TickPlan> plan,
      @StepRef(note = "a mark first") Transition WRITE_MARK,
      @StepRef(note = "a delete first") Transition DELETE,
      @StepRef(note = "nothing to do; read failed, withheld or timed out; or past the loss deadline")
          Transition WAIT,
      @StepRef(note = "voter's instance lost: stop voting") Transition AWAIT_INSTANCE,
      @Terminal(note = "close requested") Transition END) {
    if (fired.isPresent() && fired.get() == reading) {
      Throwable error = NodeRuntime.failure(reading);
      if (error == null) {
        node.sweepTicks.snapshotRead(node.nanoTime(), votesAs(node, voter));
        node.seenConfigs(reading.getNow(null).records());
      } else {
        node.sweepTicks.readFailed(node.observedNanoTime(), !(error instanceof WithheldException));
      }
      if (error == null && votesAs(node, voter)) {
        EphemeralNodesSnapshot snapshot = reading.getNow(null);
        EphemeralNodesObservationState.TickPlan planned =
            observedNodes.process(node, voter, snapshot.records(), snapshot.marks());
        node.sweepQueue.order(planned);
        plan.setOutValue(planned);
        return next(node, voter, planned, WRITE_MARK, DELETE, WAIT);
      }
      if (error != null) {
        node.warn("tick read failed", error);
      }
      return WAIT;
    }
    if (fired.isEmpty()) {
      // The next read must wait for this one to settle, even after we abandon the wait.
      NodeRuntime.abandon(bus, node.sweepReads, reading);
      node.sweepTicks.readFailed(node.observedNanoTime(), true);
      node.warn("tick read didn't complete within " + node.config.sweepTimeout(), null);
      return WAIT;
    }
    NodeRuntime.abandon(bus, node.sweepReads, reading);
    return onLostOrClose(node, observedNodes, voter, fired.get(), AWAIT_INSTANCE, END);
  }

  /** Writes one of this voter's new marks, if it still votes, waiting at most {@code sweepTimeout}. */
  @StepFunction(
      transit = "AFTER_WRITE_MARK",
      note = "Upsert one of this voter's new marks, if it still votes; at most sweepTimeout")
  static CompletableFuture<Optional<CompletableFuture<?>>> WRITE_MARK(
      @In NodeRuntime node,
      @In EphemeralNodeInstance voter,
      @In EphemeralNodesObservationState.TickPlan plan,
      @EventBus FlowEventBus bus,
      @Out OutPrm<String> marking,
      @Out OutPrm<CompletableFuture<Boolean>> markWrite) {
    if (!stillVoting(node, voter, plan)) {
      marking.setOutValue("");
      markWrite.setOutValue(NOT_ISSUED);
      return CompletableFuture.completedFuture(Optional.of(NOT_ISSUED));
    }
    NodeMark mark = plan.newMarks.remove();
    marking.setOutValue(mark.markedNodeId());
    CompletableFuture<Boolean> write =
        node.sweepQueue.issue(
            node.sweepWrites, mark.markedNodeId(), "marking " + mark.markedNodeId(), () -> node.store.upsertMark(mark));
    markWrite.setOutValue(write);
    bus.register(write);
    return bus.next(node.config.sweepTimeout());
  }

  @TransitFunction
  static Transition AFTER_WRITE_MARK(
      @In NodeRuntime node,
      @In EphemeralNodeInstance voter,
      @In EphemeralNodesObservationState observedNodes,
      @In EphemeralNodesObservationState.TickPlan plan,
      @In String marking,
      @In CompletableFuture<Boolean> markWrite,
      @InRet Optional<CompletableFuture<?>> fired,
      @EventBus FlowEventBus bus,
      @StepRef(note = "a mark next") Transition WRITE_MARK,
      @StepRef(note = "a delete next") Transition DELETE,
      @StepRef(note = "nothing left, withheld, or past the loss deadline") Transition WAIT,
      @StepRef(note = "voter's instance lost: stop voting") Transition AWAIT_INSTANCE,
      @Terminal(note = "close requested") Transition END) {
    if (markWrite == NOT_ISSUED) {
      // No longer voting: WAIT wakes at once if the instance is lost, or on close
      return WAIT;
    }
    if (fired.isPresent() && fired.get() == markWrite) {
      // Not written: a conflict, or the node is gone; or it failed. Either way the tick goes on: the next tick
      // writes the mark again, and DELETE counts the marks in the database
      Throwable error = NodeRuntime.failure(markWrite);
      if (error != null) {
        node.sweepTicks.markFailed();
        node.warn("marking " + marking + " failed", error);
      } else {
        boolean written = markWrite.getNow(false);
        node.sweepTicks.marked(written);
        if (written) {
          node.membershipChange(
              voter, marking, observedNodes.ownerOf(marking), EphemraObserver.MembershipChange.Kind.MARKED);
        }
      }
      if (error instanceof RejectedExecutionException) {
        // Too many abandoned operations are still running: the next tick goes on
        return WAIT;
      }
      return next(node, voter, plan, WRITE_MARK, DELETE, WAIT);
    }
    if (fired.isEmpty()) {
      // A write that hangs is abandoned, and the tick goes on: the next tick writes the mark again, once this one
      // settled. The node's delete waits for that too: it would likely wait on the same lock
      NodeRuntime.abandon(bus, node.sweepWrites, markWrite);
      plan.toDelete.removeIf(request -> request.node().nodeId().equals(marking));
      node.sweepTicks.markFailed();
      node.warn("marking " + marking + " didn't complete within " + node.config.sweepTimeout(), null);
      return next(node, voter, plan, WRITE_MARK, DELETE, WAIT);
    }
    NodeRuntime.abandon(bus, node.sweepWrites, markWrite);
    return onLostOrClose(node, observedNodes, voter, fired.get(), AWAIT_INSTANCE, END);
  }

  /**
   * Deletes one candidate, with the delete hook, if this voter still votes and the candidate is still at its version
   * with a quorum of marks; waits at most {@code sweepTimeout}.
   */
  @StepFunction(
      transit = "AFTER_DELETE",
      note = "Delete one candidate with the delete hook, if still voting, and the candidate still at its version "
          + "with a quorum of marks; at most sweepTimeout")
  static CompletableFuture<Optional<CompletableFuture<?>>> DELETE(
      @In NodeRuntime node,
      @In EphemeralNodeInstance voter,
      @In EphemeralNodesObservationState.TickPlan plan,
      @EventBus FlowEventBus bus,
      @Out OutPrm<String> deleting,
      @Out OutPrm<CompletableFuture<Boolean>> nodeDelete) {
    if (!stillVoting(node, voter, plan)) {
      deleting.setOutValue("");
      nodeDelete.setOutValue(NOT_ISSUED);
      return CompletableFuture.completedFuture(Optional.of(NOT_ISSUED));
    }
    DeleteRequest request = plan.toDelete.remove();
    deleting.setOutValue(request.node().nodeId());
    String nodeId = request.node().nodeId();
    CompletableFuture<Boolean> delete =
        node.sweepQueue.issue(node.sweepWrites, nodeId, "delete of " + nodeId, () -> node.delete(request));
    nodeDelete.setOutValue(delete);
    bus.register(delete);
    return bus.next(node.config.sweepTimeout());
  }

  @TransitFunction
  static Transition AFTER_DELETE(
      @In NodeRuntime node,
      @In EphemeralNodeInstance voter,
      @In EphemeralNodesObservationState observedNodes,
      @In EphemeralNodesObservationState.TickPlan plan,
      @In String deleting,
      @In CompletableFuture<Boolean> nodeDelete,
      @InRet Optional<CompletableFuture<?>> fired,
      @EventBus FlowEventBus bus,
      @StepRef(note = "a mark next") Transition WRITE_MARK,
      @StepRef(note = "a delete next") Transition DELETE,
      @StepRef(note = "nothing left, withheld, or past the loss deadline") Transition WAIT,
      @StepRef(note = "voter's instance lost: stop voting") Transition AWAIT_INSTANCE,
      @Terminal(note = "close requested") Transition END) {
    if (nodeDelete == NOT_ISSUED) {
      return WAIT;
    }
    if (fired.isPresent() && fired.get() == nodeDelete) {
      Throwable error = NodeRuntime.failure(nodeDelete);
      if (error == null) {
        node.sweepTicks.deleted(nodeDelete.getNow(false));
      } else {
        node.sweepTicks.deleteFailed();
      }
      if (error == null && nodeDelete.getNow(false)) {
        node.membershipChange(
            voter, deleting, observedNodes.ownerOf(deleting), EphemraObserver.MembershipChange.Kind.DELETED_BY_ME);
        observedNodes.deleted(deleting);
        NodeRuntime.LOGGER.info("Ephemra: deleted node " + deleting);
      }
      // Not deleted by this voter: another voter deleted it, it heartbeated, the quorum isn't met, or it failed
      if (error != null) {
        node.warn("delete of " + deleting + " failed", error);
      }
      if (error instanceof RejectedExecutionException) {
        return WAIT;
      }
      return next(node, voter, plan, WRITE_MARK, DELETE, WAIT);
    }
    if (fired.isEmpty()) {
      // A delete that hangs is abandoned, and the tick goes on. Its hook is bounded by sweepTimeout too, so its
      // transaction rolls back rather than holding the connection and the node's lock
      NodeRuntime.abandon(bus, node.sweepWrites, nodeDelete);
      node.sweepTicks.deleteFailed();
      node.warn("delete of " + deleting + " didn't complete within " + node.config.sweepTimeout(), null);
      return next(node, voter, plan, WRITE_MARK, DELETE, WAIT);
    }
    NodeRuntime.abandon(bus, node.sweepWrites, nodeDelete);
    return onLostOrClose(node, observedNodes, voter, fired.get(), AWAIT_INSTANCE, END);
  }

  /**
   * The tick's next step, while it still votes: a mark or a delete, whichever target is sooner in the {@link
   * SweepQueue}, a node's mark before its delete.
   */
  private static Transition next(
      NodeRuntime node,
      EphemeralNodeInstance voter,
      EphemeralNodesObservationState.TickPlan plan,
      Transition writeMark,
      Transition delete,
      Transition waitForNextTick) {
    if (stillVoting(node, voter, plan)) {
      if (plan.markNext()) {
        return writeMark;
      } else if (!plan.toDelete.isEmpty()) {
        return delete;
      } else {
        return waitForNextTick;
      }
    } else {
      return waitForNextTick;
    }
  }

  /**
   * Whether this node votes as {@code voter}: the instance isn't lost, the node isn't closing, and the instance is
   * within its loss deadline. The deadline decides, not the loss: the node's {@link HeartbeatFlow} may give the
   * instance up a moment later. Checked when choosing the tick's next step, and again by WRITE_MARK and DELETE right
   * before they issue their query, since a step can run well after its transition was chosen, e.g. after a freeze.
   * A query already issued may still complete after the loss.
   */
  private static boolean votesAs(NodeRuntime node, EphemeralNodeInstance voter) {
    return !voter.ended.isDone() && !node.closing() && node.remainingNanos(voter) > 0;
  }

  /** Whether this node still votes as {@code voter}; if not, the rest of the tick's plan is dropped. */
  private static boolean stillVoting(
      NodeRuntime node, EphemeralNodeInstance voter, EphemeralNodesObservationState.TickPlan plan) {
    boolean stillVoting = votesAs(node, voter);
    if (!stillVoting) {
      // A node whose instance is lost stops voting immediately
      plan.clear();
    }
    return stillVoting;
  }

  /** Stops voting: to wait for a new instance, or to end. A tick that was running is reported, not completed. */
  private static Transition stopVoting(NodeRuntime node, Transition next) {
    node.sweepTick(node.sweepTicks.tickAborted(node.observing()));
    node.votingNow(false);
    return next;
  }

  /** The voter's instance was lost, or close was requested: handled the same in every wait. */
  private static Transition onLostOrClose(
      NodeRuntime node,
      EphemeralNodesObservationState observedNodes,
      EphemeralNodeInstance voter,
      CompletableFuture<?> fired,
      Transition awaitInstance,
      Transition end) {
    if (fired == voter.ended) {
      // The others already count the lost instance as dead: stop voting until a new one is established
      observedNodes.clear();
      return stopVoting(node, awaitInstance);
    } else {
      return onClose(node, fired, end);
    }
  }

  /** Close requested: the sweep ends. */
  private static Transition onClose(NodeRuntime node, CompletableFuture<?> fired, Transition end) {
    // Besides the futures a step waits for, only the close signal is registered on the bus
    if (fired != node.closeSignal) {
      throw new IllegalStateException("unexpected future on the event bus: " + fired);
    }
    return stopVoting(node, end);
  }
}
