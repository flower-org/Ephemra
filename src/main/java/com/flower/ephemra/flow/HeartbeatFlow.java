package com.flower.ephemra.flow;

import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.Init;
import com.flower.anno.flow.State;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.functions.StepFunction;
import com.flower.anno.functions.TransitFunction;
import com.flower.anno.params.common.EventBus;
import com.flower.anno.params.common.Exec;
import com.flower.anno.params.common.In;
import com.flower.anno.params.common.InOut;
import com.flower.anno.params.common.Out;
import com.flower.anno.params.common.Output;
import com.flower.anno.params.step.FlowFactory;
import com.flower.anno.params.transit.InRet;
import com.flower.anno.params.transit.StepRef;
import com.flower.anno.params.transit.Terminal;
import com.flower.conf.FlowFactoryPrm;
import com.flower.conf.InOutPrm;
import com.flower.conf.OutPrm;
import com.flower.conf.Transition;
import com.flower.ephemra.Anomaly;
import com.flower.ephemra.LossReason;
import com.flower.eventbus.FlowEventBus;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeoutException;

/**
 * Keeps one ephemeral node alive until it's closed: a daemon. See docs/design.md#keeping-a-node-alive.
 *
 * <p>Establishes an incarnation with a new id and heartbeats it every {@code H}. On any loss (the local loss deadline
 * passed, or a heartbeat found it expired) it tells the listener, waits for its wrap-up, and starts anew with a new
 * incarnation. Failed attempts to establish one are retried with backoff. Only a close command ends the Flow. A
 * voting node also runs an {@link ExpirySweepFlow}, started as a child Flow.
 *
 * <p>Public only so that {@link com.flower.ephemra.Ephemra} can run it; not part of Ephemra's API.
 *
 * <p>All waits go through the event bus, together with the close signal, so they end early on close. An in-flight
 * query is abandoned when its deadline passes, so a hung connection can't delay giving up the node.
 */
@FlowType(
    firstStep = "START",
    note = "Daemon keeping one ephemeral node alive; any loss starts anew with a new node, until closed")
public class HeartbeatFlow {
  enum Wake {
    /** The wait timed out. */
    TIMEOUT,
    /** The local loss deadline has passed. */
    DEADLINE,
    /** The awaited future (a heartbeat, or the listener's wrap-up) completed. */
    DONE,
    /** A close signal fired. */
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

  /** The listener's wrap-up after a loss, and when Ephemra stops waiting for it. */
  static final class WrapUp {
    static final WrapUp NONE = new WrapUp(CompletableFuture.completedFuture(null), 0);

    final CompletableFuture<Void> future;
    final long deadlineNanos;

    WrapUp(CompletableFuture<Void> future, long deadlineNanos) {
      this.future = future;
      this.deadlineNanos = deadlineNanos;
    }
  }

  @State final NodeRuntime node;
  /** The current incarnation: established, or being established. */
  @State(init = Init.INITIALIZED) Incarnation incarnation = new Incarnation("");
  /** The current incarnation's insert. */
  @State(init = Init.INITIALIZED) CompletableFuture<Void> insert = CompletableFuture.completedFuture(null);
  @State(init = Init.INITIALIZED) Heartbeat inFlight = Heartbeat.NONE;
  @State(init = Init.INITIALIZED) WrapUp wrapUp = WrapUp.NONE;
  /** Consecutive failed attempts to establish a node. */
  @State(init = Init.INITIALIZED) Integer failures = 0;

  public HeartbeatFlow(NodeRuntime node) {
    this.node = node;
  }

  @SimpleStepFunction(note = "Voting nodes: start the expiry sweep")
  static Transition START(
      @In NodeRuntime node,
      @FlowFactory(note = "voting nodes") FlowFactoryPrm<ExpirySweepFlow> sweeps,
      @StepRef(note = "started") Transition ESTABLISH) {
    if (node.voting) {
      node.track(sweeps.runChildFlow(new ExpirySweepFlow(node)).getFuture());
    }
    return ESTABLISH;
  }

  /**
   * Inserts a new node, with a new id, and waits for it, for close, or for the loss timeout: an insert that hangs
   * longer counts as a failed attempt.
   */
  @StepFunction(
      transit = "AFTER_ESTABLISH",
      note = "Insert a new node, with a new id, as ACTIVE; wait at most N - safetyMargin")
  static CompletableFuture<Wake> ESTABLISH(
      @In NodeRuntime node,
      @EventBus FlowEventBus bus,
      @Exec Executor exec,
      @Out OutPrm<Incarnation> incarnation,
      @Out OutPrm<CompletableFuture<Void>> insert) {
    // No effect while registered; a fired close signal is consumed only on the way to END
    bus.register(node.closeSignal);
    Incarnation next = new Incarnation(UUID.randomUUID().toString());
    incarnation.setOutValue(next);
    if (node.closing()) {
      insert.setOutValue(CompletableFuture.completedFuture(null));
      return CompletableFuture.completedFuture(Wake.CLOSE);
    }
    next.lastSuccessSentNanos = node.nanoTime();
    CompletableFuture<Void> inserted =
        node.store
            .ensureEntity(node.ownerEntityId)
            .thenComposeAsync(
                v -> node.store.insertNode(next.nodeId, node.ownerEntityId, node.voting, node.clock.instant()),
                exec);
    insert.setOutValue(inserted);
    bus.register(inserted);
    return bus.next(NodeRuntime.nanos(node.lossTimeoutNanos()))
        .thenApply(
            fired -> {
              if (fired.isEmpty()) {
                return Wake.TIMEOUT;
              }
              return fired.get() == inserted ? Wake.DONE : Wake.CLOSE;
            });
  }

  @TransitFunction
  static Transition AFTER_ESTABLISH(
      @In NodeRuntime node,
      @In Incarnation incarnation,
      @In CompletableFuture<Void> insert,
      @InRet Wake wake,
      @EventBus FlowEventBus bus,
      @InOut InOutPrm<Integer> failures,
      @StepRef(note = "established") Transition PAUSE,
      @StepRef(note = "failed or timed out: node lost, retry") Transition BACKOFF,
      @Terminal(note = "closed") Transition END) {
    if (wake != Wake.DONE) {
      // Abandon the insert, so its late completion doesn't wake a later wait
      bus.unregister(insert);
    }
    if (wake == Wake.CLOSE || node.closing()) {
      // If the insert went through, the row is left for voting nodes to expire
      node.stopped();
      return END;
    }
    Throwable error = null;
    if (wake == Wake.TIMEOUT) {
      error = new TimeoutException("insert didn't complete within " + node.config.localLossTimeout());
    } else if (insert.isCompletedExceptionally()) {
      try {
        insert.join();
      } catch (CompletionException | CancellationException e) {
        error = e.getCause() != null ? e.getCause() : e;
      }
    }
    if (error != null) {
      failures.setOutValue(failures.getInValue() + 1);
      node.attemptFailed(error);
      return BACKOFF;
    }
    failures.setOutValue(0);
    node.established(incarnation);
    return PAUSE;
  }

  /** Waits before retrying to establish a node: {@code H}, doubling up to {@code N}. */
  @StepFunction(transit = "AFTER_BACKOFF", note = "Wait before retrying: H, doubling up to N")
  static CompletableFuture<Wake> BACKOFF(
      @In NodeRuntime node, @In Integer failures, @EventBus FlowEventBus bus) {
    return bus.next(node.config.retryDelay(failures)).thenApply(fired -> wakeOnClose(node, fired));
  }

  @TransitFunction
  static Transition AFTER_BACKOFF(
      @In NodeRuntime node,
      @InRet Wake wake,
      @StepRef(note = "retry") Transition ESTABLISH,
      @Terminal(note = "closed") Transition END) {
    if (node.closing()) {
      node.stopped();
      return END;
    }
    return ESTABLISH;
  }

  /** Waits {@code H} before the next heartbeat, but never past the local loss deadline. */
  @StepFunction(transit = "AFTER_PAUSE", note = "Wait min(H, time to deadline); wake on close")
  static CompletableFuture<Wake> PAUSE(
      @In NodeRuntime node, @In Incarnation incarnation, @EventBus FlowEventBus bus) {
    long remaining = node.remainingNanos(incarnation);
    if (remaining <= 0) {
      return CompletableFuture.completedFuture(Wake.DEADLINE);
    }
    Duration pause = NodeRuntime.nanos(Math.min(node.config.heartbeatInterval().toNanos(), remaining));
    return bus.next(pause).thenApply(fired -> wakeOnClose(node, fired));
  }

  @TransitFunction
  static Transition AFTER_PAUSE(
      @In NodeRuntime node,
      @In Incarnation incarnation,
      @InRet Wake wake,
      @Out(out = Output.OPTIONAL) OutPrm<WrapUp> wrapUp,
      @StepRef(note = "paused") Transition HEARTBEAT,
      @StepRef(note = "deadline passed, or closed: node lost") Transition WRAP_UP) {
    if (wake == Wake.TIMEOUT && !node.closing()) {
      return HEARTBEAT;
    }
    LossReason reason = node.closing() ? LossReason.CLOSED : LossReason.DEADLINE;
    wrapUp.setOutValue(lose(node, incarnation, reason));
    return WRAP_UP;
  }

  /** Sends a heartbeat and waits for it, for close, or for the local loss deadline, whichever comes first. */
  @StepFunction(
      transit = "AFTER_HEARTBEAT",
      note = "Heartbeat; wait for it, the deadline or close, whichever comes first")
  static CompletableFuture<Wake> HEARTBEAT(
      @In NodeRuntime node,
      @In Incarnation incarnation,
      @EventBus FlowEventBus bus,
      @Out OutPrm<Heartbeat> inFlight) {
    long remaining = node.remainingNanos(incarnation);
    if (remaining <= 0) {
      inFlight.setOutValue(Heartbeat.NONE);
      return CompletableFuture.completedFuture(Wake.DEADLINE);
    }
    long sentNanos = node.nanoTime();
    CompletableFuture<Boolean> future = node.store.heartbeat(incarnation.nodeId, node.clock.instant());
    inFlight.setOutValue(new Heartbeat(future, sentNanos));
    bus.register(future);
    return bus.next(NodeRuntime.nanos(remaining))
        .thenApply(
            fired -> {
              if (fired.isEmpty()) {
                return Wake.DEADLINE;
              }
              return fired.get() == future ? Wake.DONE : Wake.CLOSE;
            });
  }

  @TransitFunction
  static Transition AFTER_HEARTBEAT(
      @In NodeRuntime node,
      @In Incarnation incarnation,
      @In Heartbeat inFlight,
      @InRet Wake wake,
      @EventBus FlowEventBus bus,
      @Out(out = Output.OPTIONAL) OutPrm<WrapUp> wrapUp,
      @StepRef(note = "heartbeat succeeded or failed") Transition PAUSE,
      @StepRef(note = "deadline passed, node expired, or closed: node lost") Transition WRAP_UP) {
    if (wake != Wake.DONE || node.closing()) {
      // Abandon the heartbeat, so its late completion doesn't wake a later wait
      bus.unregister(inFlight.future);
      LossReason reason = node.closing() ? LossReason.CLOSED : LossReason.DEADLINE;
      wrapUp.setOutValue(lose(node, incarnation, reason));
      return WRAP_UP;
    }

    boolean updated;
    try {
      updated = inFlight.future.join();
    } catch (CompletionException | CancellationException e) {
      node.warn("heartbeat of " + incarnation.nodeId + " failed", e.getCause() != null ? e.getCause() : e);
      return PAUSE;
    }
    if (updated) {
      incarnation.lastSuccessSentNanos = Math.max(incarnation.lastSuccessSentNanos, inFlight.sentNanos);
      return PAUSE;
    }
    if (node.remainingNanos(incarnation) > 0) {
      node.report(
          new Anomaly(
              Anomaly.Type.EXPIRED_WHILE_HEALTHY,
              incarnation.nodeId,
              null,
              "node was expired or deleted before its local loss deadline"));
    }
    wrapUp.setOutValue(lose(node, incarnation, LossReason.EXPIRED));
    return WRAP_UP;
  }

  /** Waits for the listener's wrap-up after a loss, at most {@code wrapUpTimeout}. */
  @StepFunction(
      transit = "AFTER_WRAP_UP",
      note = "Wait for the listener's wrap-up of the lost node, at most wrapUpTimeout")
  static CompletableFuture<Wake> WRAP_UP(
      @In NodeRuntime node, @In WrapUp wrapUp, @EventBus FlowEventBus bus) {
    if (wrapUp.future.isDone()) {
      return CompletableFuture.completedFuture(Wake.DONE);
    }
    long remaining = wrapUp.deadlineNanos - node.nanoTime();
    if (remaining <= 0) {
      return CompletableFuture.completedFuture(Wake.TIMEOUT);
    }
    bus.register(wrapUp.future);
    return bus.next(NodeRuntime.nanos(remaining))
        .thenApply(
            fired -> {
              if (fired.isEmpty()) {
                return Wake.TIMEOUT;
              }
              return fired.get() == wrapUp.future ? Wake.DONE : Wake.CLOSE;
            });
  }

  @TransitFunction
  static Transition AFTER_WRAP_UP(
      @In NodeRuntime node,
      @In Incarnation incarnation,
      @In WrapUp wrapUp,
      @InRet Wake wake,
      @EventBus FlowEventBus bus,
      @StepRef(note = "close arrived: keep waiting") Transition WRAP_UP,
      @StepRef(note = "wrapped up: start anew") Transition ESTABLISH,
      @Terminal(note = "wrapped up, and closed") Transition END) {
    if (wake == Wake.CLOSE) {
      return WRAP_UP;
    }
    if (wake == Wake.TIMEOUT) {
      bus.unregister(wrapUp.future);
      node.warn(
          "listener didn't wrap up " + incarnation + " within " + node.config.wrapUpTimeout() + "; continuing",
          new TimeoutException());
    }
    if (node.closing()) {
      node.stopped();
      return END;
    }
    return ESTABLISH;
  }

  private static WrapUp lose(NodeRuntime node, Incarnation incarnation, LossReason reason) {
    CompletableFuture<Void> future = node.lost(incarnation, reason);
    return new WrapUp(future, node.nanoTime() + node.config.wrapUpTimeout().toNanos());
  }

  /** Besides an awaited future, only the close signal is registered: anything else that fires means close. */
  private static Wake wakeOnClose(NodeRuntime node, Optional<CompletableFuture<?>> fired) {
    return fired.isPresent() || node.closing() ? Wake.CLOSE : Wake.TIMEOUT;
  }
}
