package com.flower.ephemra.flow;

import com.flower.ephemra.Ephemra;
import com.flower.ephemra.NodeKind;
import com.flower.ephemra.store.ActiveNode;
import com.flower.ephemra.store.ExpireRequest;
import com.flower.ephemra.store.NodeMark;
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
import com.flower.anno.params.step.FlowFactory;
import com.flower.anno.params.transit.InRet;
import com.flower.anno.params.transit.InRetOrException;
import com.flower.anno.params.transit.StepRef;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.FlowFactoryPrm;
import com.flower.conf.OutPrm;
import com.flower.conf.ReturnValueOrException;
import com.flower.conf.Transition;
import com.flower.eventbus.FlowEventBus;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * One holder's expiry sweep: registers its holder node, then runs the Mark / Check / Mark expired / Delete
 * tick every {@code T} for as long as the holder node lives. See docs/design.md#holder-tick.
 *
 * <pre>
 * REGISTER -> WAIT -> READ -> WRITE_MARKS -> EXPIRE (once per candidate) -> DELETE -> WAIT -> ...
 *                \-> REGISTER (holder node lost)
 *                \-> END (closed)
 * </pre>
 *
 * <p>Public only so that {@link com.flower.ephemra.Ephemra} can run it; not part of Ephemra's API.
 *
 * <p>The holder node is heartbeated by a child {@link HeartbeatFlow}. WAIT is an event bus wait for the tick
 * interval that also wakes when that Flow ends (the holder node is lost) or on close.
 */
@FlowType(
    firstStep = "REGISTER",
    note = "Expiry sweep: Mark, Check, Mark expired, Delete every T")
public class ExpirySweepFlow {
  enum Wake {
    TICK,
    HOLDER_LOST,
    CLOSE
  }

  enum ExpireResult {
    /** Nothing left to expire this tick, or this holder stopped voting. */
    NONE,
    WON,
    NOT_WON
  }

  @State final Environment env;
  @State final Observations observations = new Observations();
  /** The current registration. */
  @State(init = Init.INITIALIZED) OwnNode holderNode = new OwnNode("", NodeKind.HOLDER);
  @State(init = Init.INITIALIZED) Observations.TickPlan plan = Observations.TickPlan.empty();
  /** The request EXPIRE sent last, for diagnostics. */
  @State(init = Init.INITIALIZED) String expiring = "";

  public ExpirySweepFlow(Environment env) {
    this.env = env;
  }

  /** Starts a heartbeat Flow for a new holder node, and waits until the node is inserted. */
  @StepFunction(
      transit = "AFTER_REGISTER",
      note = "Start a heartbeat Flow for a new holder node; wait until it's inserted")
  static CompletableFuture<String> REGISTER(
      @In Environment env,
      @EventBus FlowEventBus bus,
      @FlowFactory(note = "holder node heartbeats") FlowFactoryPrm<HeartbeatFlow> heartbeats,
      @Out OutPrm<OwnNode> holderNode) {
    bus.register(env.closeSignal);
    OwnNode node = new OwnNode(UUID.randomUUID().toString(), NodeKind.HOLDER);
    holderNode.setOutValue(node);
    env.track(heartbeats.runChildFlow(new HeartbeatFlow(env, node)).getFuture());
    return node.created;
  }

  @TransitFunction
  static Transition AFTER_REGISTER(
      @In Environment env,
      @In OwnNode holderNode,
      @In Observations observations,
      @InRetOrException ReturnValueOrException<String> created,
      @EventBus FlowEventBus bus,
      @StepRef(note = "registered") Transition WAIT,
      @StepRef(note = "failed: retry after T") Transition REGISTER,
      @Terminal(note = "first registration failed, or closed") Transition END) {
    if (created.exception().isPresent()) {
      Throwable error = created.exception().get();
      if (!env.status.started.isDone()) {
        env.status.started.completeExceptionally(error);
        return END;
      }
      env.warn("holder registration failed", error);
      return env.closing() ? END : REGISTER.setDelay(env.config.tickInterval());
    }
    if (env.closing()) {
      return END;
    }
    bus.register(holderNode.ended);
    observations.clear();
    env.status.registered(holderNode.nodeId);
    env.status.started.complete(null);
    return WAIT;
  }

  /** Waits {@code T}, waking early if the holder node is lost or on close. */
  @StepFunction(transit = "AFTER_WAIT", note = "Wait T; wake early if the holder node is lost, or on close")
  static CompletableFuture<Wake> WAIT(
      @In Environment env, @In OwnNode holderNode, @EventBus FlowEventBus bus) {
    return bus.next(env.config.tickInterval())
        .thenApply(
            fired ->
                fired.isEmpty()
                    ? Wake.TICK
                    : fired.get() == holderNode.ended ? Wake.HOLDER_LOST : Wake.CLOSE);
  }

  @TransitFunction
  static Transition AFTER_WAIT(
      @In Environment env,
      @In OwnNode holderNode,
      @In Observations observations,
      @InRet Wake wake,
      @StepRef(note = "T passed") Transition READ,
      @StepRef(note = "holder node lost") Transition REGISTER,
      @Terminal(note = "closed") Transition END) {
    if (wake == Wake.CLOSE || env.closing()) {
      env.status.unregistered();
      return END;
    }
    if (wake == Wake.HOLDER_LOST) {
      // The others already count this holder as dead: stop voting until registered again
      env.status.unregistered();
      observations.clear();
      return REGISTER;
    }
    return READ;
  }

  @StepFunction(transit = "AFTER_READ", note = "Read ACTIVE nodes and marks, then Mark and Check")
  static CompletableFuture<Snapshot> READ(@In Environment env, @Exec Executor exec) {
    return env.store
        .readActiveNodes()
        .thenComposeAsync(
            nodes -> env.store.readMarks().thenApply(marks -> new Snapshot(nodes, marks)), exec);
  }

  /** Mark and Check, on this holder's stall map. */
  @TransitFunction
  static Transition AFTER_READ(
      @In Environment env,
      @In OwnNode holderNode,
      @In Observations observations,
      @InRetOrException ReturnValueOrException<Snapshot> read,
      @Out(out = Output.OPTIONAL) OutPrm<Observations.TickPlan> plan,
      @StepRef(note = "tick planned") Transition WRITE_MARKS,
      @StepRef(note = "read failed, or holder node lost") Transition WAIT) {
    if (read.exception().isPresent()) {
      env.warn("tick read failed", read.exception().get());
      return WAIT;
    }
    Snapshot snapshot = read.returnValue().orElseThrow();
    if (holderNode.ended.isDone()) {
      return WAIT;
    }
    plan.setOutValue(observations.process(env, snapshot.nodes, snapshot.marks));
    return WRITE_MARKS;
  }

  @StepFunction(transit = "AFTER_WRITE_MARKS", note = "Upsert this holder's new marks")
  static CompletableFuture<Void> WRITE_MARKS(@In Environment env, @In Observations.TickPlan plan) {
    return env.store.upsertMarks(plan.newMarks);
  }

  @TransitFunction
  static Transition AFTER_WRITE_MARKS(
      @In Environment env,
      @InRetOrException ReturnValueOrException<Void> written,
      @StepRef(note = "written") Transition EXPIRE,
      @StepRef(note = "write failed") Transition DELETE) {
    if (written.exception().isPresent()) {
      env.warn("writing marks failed", written.exception().get());
      return DELETE;
    }
    return EXPIRE;
  }

  /** Mark expired: one conditional transition per candidate, looping back until none are left. */
  @StepFunction(
      transit = "AFTER_EXPIRE",
      note = "Conditional ACTIVE -> EXPIRED with the expiry hook, for one candidate")
  static CompletableFuture<ExpireResult> EXPIRE(
      @In Environment env,
      @In OwnNode holderNode,
      @In Observations.TickPlan plan,
      @Out(out = Output.OPTIONAL) OutPrm<String> expiring) {
    ExpireRequest request = plan.toExpire.poll();
    // A holder whose holder node is lost stops voting immediately
    if (request == null || holderNode.ended.isDone() || env.closing()) {
      plan.toExpire.clear();
      return CompletableFuture.completedFuture(ExpireResult.NONE);
    }
    expiring.setOutValue(request.node().nodeId());
    return env.expire(request).thenApply(won -> won ? ExpireResult.WON : ExpireResult.NOT_WON);
  }

  @TransitFunction
  static Transition AFTER_EXPIRE(
      @In Environment env,
      @In Observations observations,
      @In String expiring,
      @InRetOrException ReturnValueOrException<ExpireResult> result,
      @StepRef(note = "next candidate") Transition EXPIRE,
      @StepRef(note = "none left") Transition DELETE) {
    if (result.exception().isPresent()) {
      env.warn("expire of " + expiring + " failed", result.exception().get());
      return EXPIRE;
    }
    ExpireResult value = result.returnValue().orElse(ExpireResult.NONE);
    if (value == ExpireResult.NONE) {
      return DELETE;
    }
    if (value == ExpireResult.WON) {
      observations.expired(expiring);
      Environment.LOGGER.info("Ephemra holder " + env.entityId + ": expired node " + expiring);
    }
    return EXPIRE;
  }

  /** Delete: tombstones past {@code tombstoneGrace} with their marks, then stale marks. */
  @StepFunction(transit = "AFTER_DELETE", note = "Delete old tombstones, and stale marks")
  static CompletableFuture<Void> DELETE(
      @In Environment env, @In Observations.TickPlan plan, @Exec Executor exec) {
    CompletableFuture<Integer> deleted =
        env.store.deleteExpired(
            plan.wallNow.minus(env.config.tombstoneGrace()), env.config.deleteBatchSize());
    if (!plan.hasStaleMarks) {
      return deleted.thenApply(count -> null);
    }
    return deleted.thenComposeAsync(count -> env.store.deleteStaleMarks(), exec).thenApply(count -> null);
  }

  @TransitFunction
  static Transition AFTER_DELETE(
      @In Environment env,
      @InRetOrException ReturnValueOrException<Void> deleted,
      @StepRef(note = "done") Transition WAIT) {
    if (deleted.exception().isPresent()) {
      env.warn("delete failed", deleted.exception().get());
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
