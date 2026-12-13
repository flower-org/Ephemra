package com.flower.ephemra.flow;

import com.flower.ephemra.Anomaly;
import com.flower.ephemra.Ephemra;
import com.flower.ephemra.NodeKind;
import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.Init;
import com.flower.anno.flow.State;
import com.flower.anno.functions.StepFunction;
import com.flower.anno.functions.TransitFunction;
import com.flower.anno.params.common.EventBus;
import com.flower.anno.params.common.In;
import com.flower.anno.params.common.Out;
import com.flower.anno.params.transit.InRet;
import com.flower.anno.params.transit.InRetOrException;
import com.flower.anno.params.transit.StepRef;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.OutPrm;
import com.flower.conf.ReturnValueOrException;
import com.flower.conf.Transition;
import com.flower.eventbus.FlowEventBus;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Owner side of one ephemeral node: inserts it, heartbeats it every {@code H}, and gives it up once no heartbeat
 * has succeeded for {@code N - safetyMargin} (the local loss deadline), or once a heartbeat finds it expired.
 * See docs/design.md#owner-create-and-heartbeat.
 *
 * <p>Public only so that {@link com.flower.ephemra.Ephemra} can run it; not part of Ephemra's API.
 *
 * <p>Waits go through the event bus, together with {@link Environment#closeSignal}: a pause ends early on
 * close, and an in-flight heartbeat is abandoned when the deadline passes, so a hung query can't delay giving
 * up the node.
 *
 * <pre>
 * INSERT -> PAUSE -> HEARTBEAT -> PAUSE -> HEARTBEAT -> ...
 *                       \-> END (deadline, expired or closed)
 * </pre>
 */
@FlowType(
    firstStep = "INSERT",
    note = "Owner side of one ephemeral node: heartbeats and the local loss deadline")
public class NodeKeeperFlow {
  enum Wake {
    /** The wait timed out. */
    TIMEOUT,
    /** The local loss deadline has passed. */
    DEADLINE,
    /** The in-flight heartbeat completed. */
    HEARTBEAT,
    /** {@link Ephemra#close()} was called. */
    CLOSE
  }

  /** A heartbeat in flight, and when it was sent. */
  static final class Heartbeat {
    static final Heartbeat NONE = new Heartbeat(CompletableFuture.completedFuture(false), 0);

    final CompletableFuture<Boolean> future;
    final long sentNanos;

    Heartbeat(CompletableFuture<Boolean> future, long sentNanos) {
      this.future = future;
      this.sentNanos = sentNanos;
    }
  }

  @State final Environment env;
  @State final OwnNode node;
  @State(init = Init.INITIALIZED) Heartbeat inFlight = Heartbeat.NONE;

  public NodeKeeperFlow(Environment env, OwnNode node) {
    this.env = env;
    this.node = node;
  }

  @StepFunction(transit = "AFTER_INSERT", note = "Insert the node as ACTIVE")
  static CompletableFuture<Void> INSERT(@In Environment env, @In OwnNode node, @EventBus FlowEventBus bus) {
    bus.register(env.closeSignal);
    node.lastSuccessSentNanos = env.nanoTime();
    return env.store.insertNode(node.nodeId, env.entityId, node.kind, env.clock.instant());
  }

  @TransitFunction
  static Transition AFTER_INSERT(
      @In Environment env,
      @In OwnNode node,
      @InRetOrException ReturnValueOrException<Void> inserted,
      @StepRef(note = "inserted") Transition PAUSE,
      @Terminal(note = "insert failed") Transition END) {
    if (inserted.exception().isPresent()) {
      node.created.completeExceptionally(inserted.exception().get());
      node.ended.complete(OwnNode.Outcome.NOT_CREATED);
      return END;
    }
    env.ownNodes.put(node.nodeId, node);
    node.created.complete(node.nodeId);
    return PAUSE;
  }

  /** Waits {@code H} before the next heartbeat, but never past the local loss deadline. */
  @StepFunction(transit = "AFTER_PAUSE", note = "Wait min(H, time to deadline); wake on close")
  static CompletableFuture<Wake> PAUSE(@In Environment env, @In OwnNode node, @EventBus FlowEventBus bus) {
    long remaining = env.remainingNanos(node);
    if (remaining <= 0) {
      return CompletableFuture.completedFuture(Wake.DEADLINE);
    }
    Duration pause = Environment.nanos(Math.min(env.config.heartbeatInterval().toNanos(), remaining));
    // Only the close signal is registered here: each heartbeat is delivered by HEARTBEAT's own wait
    return bus.next(pause).thenApply(fired -> fired.isPresent() ? Wake.CLOSE : Wake.TIMEOUT);
  }

  @TransitFunction
  static Transition AFTER_PAUSE(
      @In Environment env,
      @In OwnNode node,
      @InRet Wake wake,
      @StepRef(note = "paused") Transition HEARTBEAT,
      @Terminal(note = "deadline passed, or closed") Transition END) {
    switch (wake) {
      case TIMEOUT:
        return HEARTBEAT;
      case CLOSE:
        stop(env, node, OwnNode.Outcome.CLOSED);
        return END;
      default:
        lose(env, node, OwnNode.Outcome.LOST_DEADLINE, "local loss deadline passed");
        return END;
    }
  }

  /** Sends a heartbeat and waits for it, for close, or for the local loss deadline, whichever comes first. */
  @StepFunction(
      transit = "AFTER_HEARTBEAT",
      note = "Heartbeat; wait for it, the deadline or close, whichever comes first")
  static CompletableFuture<Wake> HEARTBEAT(
      @In Environment env,
      @In OwnNode node,
      @EventBus FlowEventBus bus,
      @Out OutPrm<Heartbeat> inFlight) {
    long remaining = env.remainingNanos(node);
    if (remaining <= 0) {
      inFlight.setOutValue(Heartbeat.NONE);
      return CompletableFuture.completedFuture(Wake.DEADLINE);
    }
    long sentNanos = env.nanoTime();
    CompletableFuture<Boolean> future = env.store.heartbeat(node.nodeId, env.clock.instant());
    inFlight.setOutValue(new Heartbeat(future, sentNanos));
    bus.register(future);
    return bus.next(Environment.nanos(remaining))
        .thenApply(
            fired ->
                fired.isEmpty() ? Wake.DEADLINE : fired.get() == future ? Wake.HEARTBEAT : Wake.CLOSE);
  }

  @TransitFunction
  static Transition AFTER_HEARTBEAT(
      @In Environment env,
      @In OwnNode node,
      @In Heartbeat inFlight,
      @InRet Wake wake,
      @StepRef(note = "heartbeat succeeded or failed") Transition PAUSE,
      @Terminal(note = "deadline passed, node expired, or closed") Transition END) {
    switch (wake) {
      case CLOSE:
        stop(env, node, OwnNode.Outcome.CLOSED);
        return END;
      case HEARTBEAT:
        break;
      default:
        lose(env, node, OwnNode.Outcome.LOST_DEADLINE, "local loss deadline passed");
        return END;
    }

    boolean updated;
    try {
      updated = inFlight.future.join();
    } catch (CompletionException | java.util.concurrent.CancellationException e) {
      env.warn("heartbeat of " + node.nodeId + " failed", e.getCause() != null ? e.getCause() : e);
      return PAUSE;
    }
    if (updated) {
      node.lastSuccessSentNanos = Math.max(node.lastSuccessSentNanos, inFlight.sentNanos);
      return PAUSE;
    }
    if (env.remainingNanos(node) > 0) {
      env.report(
          new Anomaly(
              Anomaly.Type.EXPIRED_WHILE_HEALTHY,
              node.nodeId,
              null,
              "node was expired or deleted before its local loss deadline"));
    }
    lose(env, node, OwnNode.Outcome.LOST_EXPIRED, "heartbeat matched no ACTIVE node");
    return END;
  }

  private static void lose(Environment env, OwnNode node, OwnNode.Outcome outcome, String reason) {
    if (env.closing()) {
      stop(env, node, OwnNode.Outcome.CLOSED);
      return;
    }
    Environment.LOGGER.warning("Ephemra holder " + env.entityId + ": lost " + node + " (" + reason + ")");
    stop(env, node, outcome);
    if (node.kind == NodeKind.NODE) {
      env.sessionLost(node.nodeId);
    }
  }

  private static void stop(Environment env, OwnNode node, OwnNode.Outcome outcome) {
    env.ownNodes.remove(node.nodeId);
    node.ended.complete(outcome);
  }
}
