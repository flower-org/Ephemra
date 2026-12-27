package com.flower.ephemra.flow;

import com.flower.anno.event.DisableDefaultEventProfiles;
import com.flower.anno.flow.FlowType;
import com.flower.anno.flow.Init;
import com.flower.anno.flow.State;
import com.flower.anno.functions.SimpleStepFunction;
import com.flower.anno.functions.StepFunction;
import com.flower.anno.functions.TransitFunction;
import com.flower.anno.params.common.EventBus;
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
import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.WrapUpTimeoutPolicy;
import com.flower.eventbus.FlowEventBus;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;

/**
 * Keeps one ephemeral node alive until it's closed: a daemon. See docs/design.md#keeping-a-node-alive.
 *
 * <p>Establishes an instance with a new id and heartbeats it every {@code H}. On any loss (the local loss deadline
 * passed, or a heartbeat found it deleted) it tells the listener, waits for its wrap-up, and starts anew with a new
 * instance. Failed attempts to establish one are retried with backoff. Only a close command ends the Flow. A
 * voting node also runs an {@link ExpirySweepFlow}, started as a child Flow.
 *
 * <p>Public only so that {@link com.flower.ephemra.Ephemra} can run it; not part of Ephemra's API.
 *
 * <p>Each waiting step registers what it waits for on the event bus, next to the node's close signal, and returns
 * {@code bus.next(timeout)} as is. Its transit then checks what fired: empty (the wait timed out), the step's own
 * future (whose result it reads), or the close signal, handled the same way everywhere. A future that's no longer
 * awaited is abandoned: unregistered, so its late completion can't end a later wait, and counted against
 * {@code maxAbandonedOperations} until it completes.
 */
@FlowType(
    firstStep = "START",
    note = "Daemon keeping one ephemeral node alive; any loss starts anew with a new node, until closed")
@DisableDefaultEventProfiles(all = true)
public class HeartbeatFlow {
  /**
   * A heartbeat in flight: when it was sent, when it was due, and the local loss deadline that stood when it was sent,
   * all on the node's monotonic clock; and, for an observer, when it completed.
   */
  record Heartbeat(
      CompletableFuture<Boolean> future, long sentNanos, long dueNanos, long deadlineNanos, Completion completion) {
    static final Heartbeat NONE =
        new Heartbeat(CompletableFuture.completedFuture(false), 0, 0, 0, Completion.UNOBSERVED);
  }

  /** The insert of an instance ESTABLISH didn't insert, because close was requested first. */
  private static final CompletableFuture<Void> NOT_INSERTED = CompletableFuture.completedFuture(null);

  @State final NodeRuntime node;
  /** The current instance: established, or being established. */
  @State(init = Init.INITIALIZED) EphemeralNodeInstance instance = new EphemeralNodeInstance("");
  /** The current instance's insert. */
  @State(init = Init.INITIALIZED) CompletableFuture<Void> insert = CompletableFuture.completedFuture(null);
  @State(init = Init.INITIALIZED) Heartbeat inFlight = Heartbeat.NONE;
  /** When the next heartbeat is due: the end of PAUSE's wait, or, retrying an abandoned one, at once. */
  @State(init = Init.INITIALIZED) Long heartbeatDue = 0L;
  /** Why the current instance is lost; set by the transits that route to EPHEMERAL_NODE_LOST. */
  @State(init = Init.INITIALIZED) LossReason lossReason = LossReason.CLOSED;
  /** The listener's wrap-up of the lost instance. */
  @State(init = Init.INITIALIZED) CompletableFuture<Void> wrapUp = CompletableFuture.completedFuture(null);
  /** Consecutive failed attempts to establish an instance. */
  @State(init = Init.INITIALIZED) Integer failures = 0;
  /** The current instance's consecutive failed or withheld heartbeats: PAUSE retries sooner (EPH-24). */
  @State(init = Init.INITIALIZED) Integer heartbeatFailures = 0;

  public HeartbeatFlow(NodeRuntime node) {
    this.node = node;
  }

  @SimpleStepFunction(note = "Voting nodes: start the expiry sweep")
  static Transition START(
      @In NodeRuntime node,
      @FlowFactory(note = "voting nodes") FlowFactoryPrm<ExpirySweepFlow> sweeps,
      @StepRef(note = "started") Transition ESTABLISH) {
    if (node.voting) {
      node.trackSweep(sweeps.runChildFlow(new ExpirySweepFlow(node)).getFuture());
    }
    return ESTABLISH;
  }

  // ---------------------------------------------------------------- ESTABLISH

  /**
   * Inserts a new instance, in one transaction with the insert hook, and waits for it at most
   * {@code N - safetyMargin}.
   */
  @StepFunction(
      transit = "AFTER_ESTABLISH",
      note = "Insert a new instance, with a new id, and run the insert hook, in one transaction; "
          + "wait at most N - safetyMargin")
  static CompletableFuture<Optional<CompletableFuture<?>>> ESTABLISH(
      @In NodeRuntime node,
      @EventBus FlowEventBus bus,
      @Out OutPrm<EphemeralNodeInstance> instance,
      @Out OutPrm<CompletableFuture<Void>> insert) {
    EphemeralNodeInstance next = new EphemeralNodeInstance(UUID.randomUUID().toString(), node.completion());
    instance.setOutValue(next);
    if (!node.closing()) {
      next.start(node.nanoTime());
      CompletableFuture<Void> inserting =
          node.heartbeatWork.issue(
              "insert of " + next.nodeId, node.timed(() -> node.insert(next.nodeId), next.insertCompletion));
      insert.setOutValue(inserting);
      bus.register(inserting);
      // No effect while registered; a fired close signal is consumed only on the way to END
      bus.register(node.closeSignal);
      return bus.next(NodeRuntime.nanos(node.lossTimeoutNanos()));
    } else {
      // Closed after a wrap-up: don't establish a new instance
      insert.setOutValue(NOT_INSERTED);
      return CompletableFuture.completedFuture(Optional.of(node.closeSignal));
    }
  }

  @TransitFunction
  static Transition AFTER_ESTABLISH(
      @In NodeRuntime node,
      @In EphemeralNodeInstance instance,
      @In CompletableFuture<Void> insert,
      @InRet Optional<CompletableFuture<?>> fired,
      @EventBus FlowEventBus bus,
      // Not set on close
      @InOut(out = Output.OPTIONAL) InOutPrm<Integer> failures,
      @Out(out = Output.OPTIONAL) OutPrm<Integer> heartbeatFailures,
      @StepRef(note = "inserted, within the loss deadline: established") Transition PAUSE,
      @StepRef(note = "insert failed, withheld, timed out, or handled past the deadline: instance lost, retry")
          Transition BACKOFF,
      @Terminal(note = "close requested") Transition END) {
    if (fired.isPresent() && fired.get() == insert) {
      Throwable error = NodeRuntime.failure(insert);
      // The deadline decides, not the wait's timeout: the result may be handled late, e.g. after a freeze
      if (error == null && node.remainingNanos(instance) > 0) {
        failures.setOutValue(0);
        heartbeatFailures.setOutValue(0);
        if (node.established(instance)) {
          node.establishAttempt(instance, EphemraObserver.EstablishAttempt.Outcome.ESTABLISHED, null);
          return PAUSE;
        } else {
          // The node was closed, or failed, meanwhile: the instance is never exposed, and its row is left for
          // voters to delete
          node.establishAttempt(instance, EphemraObserver.EstablishAttempt.Outcome.CLOSED, null);
          return stop(node, END);
        }
      }
      EphemraObserver.EstablishAttempt.Outcome outcome;
      if (error == null) {
        // Voting nodes may already have deleted the row; if not, they will
        error =
            new TimeoutException(
                "insert was handled after the loss deadline, " + node.config.localLossTimeout() + " after it was sent");
        outcome = EphemraObserver.EstablishAttempt.Outcome.PROCESSED_LATE;
      } else if (error instanceof WithheldException) {
        outcome = EphemraObserver.EstablishAttempt.Outcome.WITHHELD;
      } else {
        outcome = EphemraObserver.EstablishAttempt.Outcome.FAILED;
      }
      node.establishAttempt(instance, outcome, error);
      return retry(node, failures, error, BACKOFF);
    }
    if (fired.isEmpty()) {
      // The insert may still go through; voting nodes would then delete the row
      NodeRuntime.abandon(bus, node.heartbeatWork, insert);
      TimeoutException timeout =
          new TimeoutException("insert didn't complete within " + node.config.localLossTimeout());
      node.establishAttempt(instance, EphemraObserver.EstablishAttempt.Outcome.TIMED_OUT, timeout);
      return retry(node, failures, timeout, BACKOFF);
    }
    NodeRuntime.abandon(bus, node.heartbeatWork, insert);
    if (insert != NOT_INSERTED) {
      // Closed while inserting. If ESTABLISH ran already closing, e.g. after a wrap-up, there was no attempt
      node.establishAttempt(instance, EphemraObserver.EstablishAttempt.Outcome.CLOSED, null);
    }
    return onCloseWithoutInstance(node, fired.get(), END);
  }

  /** Waits before retrying to establish an instance: {@code H}, doubling up to {@code N}. */
  @StepFunction(transit = "AFTER_BACKOFF", note = "Wait before retrying: H, doubling up to N")
  static CompletableFuture<Optional<CompletableFuture<?>>> BACKOFF(
      @In NodeRuntime node, @In Integer failures, @EventBus FlowEventBus bus) {
    return bus.next(node.config.retryDelay(failures));
  }

  @TransitFunction
  static Transition AFTER_BACKOFF(
      @In NodeRuntime node,
      @InRet Optional<CompletableFuture<?>> fired,
      @StepRef(note = "retry delay elapsed") Transition ESTABLISH,
      @Terminal(note = "close requested") Transition END) {
    if (fired.isEmpty()) {
      return ESTABLISH;
    }
    return onCloseWithoutInstance(node, fired.get(), END);
  }

  // ---------------------------------------------------------------- PAUSE and HEARTBEAT

  /**
   * Waits until the next heartbeat is due: {@code H} after the last successful one, or the insert, was sent, and not
   * after it completed, so a slow heartbeat doesn't shorten the next one's time to the deadline; at once if that's
   * passed already, e.g. after a stall, and only once: there's no catching up. After a failed or withheld heartbeat,
   * a shorter jittered retry delay from now (EPH-24; see {@link NodeRuntime#heartbeatRetryNanos}). Never past the
   * local loss deadline.
   */
  @StepFunction(
      transit = "AFTER_PAUSE",
      note = "Wait until H after the last successful send, or a shorter jittered retry delay after a failed "
          + "heartbeat; never past the deadline; wake on close")
  static CompletableFuture<Optional<CompletableFuture<?>>> PAUSE(
      @In NodeRuntime node,
      @In EphemeralNodeInstance instance,
      @In Integer heartbeatFailures,
      @EventBus FlowEventBus bus,
      @Out OutPrm<Long> heartbeatDue) {
    long now = node.nanoTime();
    long remaining = node.remainingNanos(instance, now);
    // When it's due, kept apart from the wait: one already due is sent at once, and its lateness still reported
    long due =
        heartbeatFailures == 0
            ? instance.lastSuccessSentNanos() + node.config.heartbeatInterval().toNanos()
            : now + node.heartbeatRetryNanos(heartbeatFailures, remaining);
    long wait = Math.max(0, Math.min(due - now, remaining));
    heartbeatDue.setOutValue(Math.min(due, now + wait));
    return bus.next(NodeRuntime.nanos(wait));
  }

  @TransitFunction
  static Transition AFTER_PAUSE(
      @In NodeRuntime node,
      @In EphemeralNodeInstance instance,
      @InRet Optional<CompletableFuture<?>> fired,
      @Out(out = Output.OPTIONAL) OutPrm<LossReason> lossReason,
      @StepRef(note = "heartbeat interval elapsed") Transition HEARTBEAT,
      @StepRef(note = "loss deadline passed, or close requested: instance lost") Transition EPHEMERAL_NODE_LOST) {
    if (fired.isEmpty()) {
      if (node.remainingNanos(instance) > 0) {
        return HEARTBEAT;
      } else {
        // The pause ends at the heartbeat interval, or at the loss deadline if that's sooner
        lossReason.setOutValue(LossReason.ABANDON);
        return EPHEMERAL_NODE_LOST;
      }
    }
    return onCloseWithInstance(node, fired.get(), lossReason, EPHEMERAL_NODE_LOST);
  }

  /**
   * Sends a heartbeat and waits for it at most {@code H}, and never past the local loss deadline: an attempt that
   * hangs, e.g. on a stuck connection, is retried rather than allowed to use up the whole deadline.
   */
  @StepFunction(
      transit = "AFTER_HEARTBEAT",
      note = "Heartbeat; wait for it at most H, never past the deadline; or close")
  static CompletableFuture<Optional<CompletableFuture<?>>> HEARTBEAT(
      @In NodeRuntime node,
      @In EphemeralNodeInstance instance,
      @In Long heartbeatDue,
      @EventBus FlowEventBus bus,
      @Out OutPrm<Heartbeat> inFlight) {
    // One sample both decides whether to send, and is the send time
    long now = node.nanoTime();
    long remaining = node.remainingNanos(instance, now);
    if (remaining > 0) {
      long sentNanos = now;
      Completion completion = node.completion();
      CompletableFuture<Boolean> heartbeat =
          node.heartbeatWork.issue(
              "heartbeat of " + instance.nodeId,
              node.timed(() -> node.store.heartbeat(instance.nodeId, node.clock.instant()), completion));
      inFlight.setOutValue(new Heartbeat(heartbeat, sentNanos, heartbeatDue, sentNanos + remaining, completion));
      bus.register(heartbeat);
      return bus.next(NodeRuntime.nanos(Math.min(node.config.heartbeatInterval().toNanos(), remaining)));
    } else {
      // The deadline passed before this step ran, e.g. after a freeze: a heartbeat sent now mustn't extend the
      // instance. Nothing is sent, and the wait counts as timed out
      inFlight.setOutValue(Heartbeat.NONE);
      return CompletableFuture.completedFuture(Optional.empty());
    }
  }

  @TransitFunction
  static Transition AFTER_HEARTBEAT(
      @In NodeRuntime node,
      @In EphemeralNodeInstance instance,
      @In Heartbeat inFlight,
      @InRet Optional<CompletableFuture<?>> fired,
      @EventBus FlowEventBus bus,
      @Out(out = Output.OPTIONAL) OutPrm<LossReason> lossReason,
      @InOut(out = Output.OPTIONAL) InOutPrm<Integer> heartbeatFailures,
      @Out(out = Output.OPTIONAL) OutPrm<Long> heartbeatDue,
      @StepRef(note = "heartbeat updated the node: pause H; failed or withheld: retry sooner") Transition PAUSE,
      @StepRef(note = "attempt didn't complete within H, before the deadline: retry") Transition HEARTBEAT,
      @StepRef(note = "loss deadline passed, node deleted, or close requested: instance lost")
          Transition EPHEMERAL_NODE_LOST) {
    if (fired.isPresent() && fired.get() == inFlight.future()) {
      Throwable error = NodeRuntime.failure(inFlight.future());
      if (error == null && inFlight.future().getNow(false)) {
        // The heartbeat updated the row: the deadline counts from when it was sent, unless the deadline it renews
        // has already passed, e.g. when this is handled late, after a freeze. Expiry is final
        if (node.renew(instance, inFlight.sentNanos())) {
          node.heartbeatDecided(instance, inFlight, EphemraObserver.Heartbeat.Decision.SUCCEEDED, null);
          heartbeatFailures.setOutValue(0);
          return PAUSE;
        } else {
          node.heartbeatDecided(
              instance, inFlight, EphemraObserver.Heartbeat.Decision.SUCCEEDED_PROCESSED_LATE, null);
          lossReason.setOutValue(LossReason.ABANDON);
          return EPHEMERAL_NODE_LOST;
        }
      }
      if (error == null) {
        // The heartbeat matched no row with this instance's id: voting nodes deleted it, or someone else did
        node.heartbeatDecided(instance, inFlight, EphemraObserver.Heartbeat.Decision.NOT_FOUND, null);
        if (node.remainingNanos(instance) > 0) {
          node.report(
              new Anomaly(
                  Anomaly.Type.EXPIRED_WHILE_HEALTHY,
                  instance.nodeId,
                  null,
                  "heartbeat matched no row before the local loss deadline"));
        }
        lossReason.setOutValue(LossReason.RECORD_NOT_FOUND);
        return EPHEMERAL_NODE_LOST;
      }
      // The heartbeat failed, or was withheld. Not lost yet: the local loss deadline decides. A fast failure,
      // e.g. a refused connection, is retried well before H, so a short outage needn't cost the instance (EPH-24)
      if (error instanceof WithheldException withheld) {
        // Never sent: not an attempt
        node.heartbeatWithheld(instance, withheld.outstanding);
      } else {
        node.heartbeatDecided(instance, inFlight, EphemraObserver.Heartbeat.Decision.FAILED, error);
      }
      heartbeatFailures.setOutValue(heartbeatFailures.getInValue() + 1);
      node.warn("heartbeat of " + instance.nodeId + " failed; retrying", error);
      return PAUSE;
    }
    if (fired.isEmpty()) {
      // The attempt didn't complete in time: abandon it, so its late completion can't end a later wait. None was
      // sent if the deadline had passed before HEARTBEAT ran: then there's no attempt to report
      NodeRuntime.abandon(bus, node.heartbeatWork, inFlight.future());
      node.heartbeatDecided(instance, inFlight, EphemraObserver.Heartbeat.Decision.ABANDONED, null);
      long now = node.nanoTime();
      if (node.remainingNanos(instance, now) > 0) {
        // The retry is due at once
        heartbeatDue.setOutValue(now);
        // Only this attempt timed out: retry, likely on another connection
        node.warn(
            "heartbeat of " + instance.nodeId + " didn't complete within " + node.config.heartbeatInterval()
                + "; retrying",
            null);
        return HEARTBEAT;
      } else {
        // The local loss deadline passed before a heartbeat completed
        lossReason.setOutValue(LossReason.ABANDON);
        return EPHEMERAL_NODE_LOST;
      }
    }
    NodeRuntime.abandon(bus, node.heartbeatWork, inFlight.future());
    node.heartbeatDecided(instance, inFlight, EphemraObserver.Heartbeat.Decision.CLOSED, null);
    return onCloseWithInstance(node, fired.get(), lossReason, EPHEMERAL_NODE_LOST);
  }

  // ---------------------------------------------------------------- EPHEMERAL_NODE_LOST

  /**
   * The current instance is lost: tells the listener and runs the loss hook, and waits for both to wrap up. Past
   * {@code wrapUpTimeout}, {@code wrapUpTimeoutPolicy} decides. Close doesn't interrupt a wrap-up; ESTABLISH ends the
   * Flow afterwards.
   */
  @StepFunction(
      transit = "AFTER_EPHEMERAL_NODE_LOST",
      note = "Instance lost: tell the listener, run the loss hook; wait for both, at most wrapUpTimeout")
  static CompletableFuture<Optional<CompletableFuture<?>>> EPHEMERAL_NODE_LOST(
      @In NodeRuntime node,
      @In EphemeralNodeInstance instance,
      @In LossReason lossReason,
      @EventBus FlowEventBus bus,
      @Out OutPrm<CompletableFuture<Void>> wrapUp) {
    CompletableFuture<Void> wrappingUp = node.lost(instance, lossReason);
    wrapUp.setOutValue(wrappingUp);
    bus.unregister(node.closeSignal);
    // A wrap-up that's already done is delivered right away
    bus.register(wrappingUp);
    return bus.next(node.config.wrapUpTimeout());
  }

  @TransitFunction
  static Transition AFTER_EPHEMERAL_NODE_LOST(
      @In NodeRuntime node,
      @In EphemeralNodeInstance instance,
      @In CompletableFuture<Void> wrapUp,
      @InRet Optional<CompletableFuture<?>> fired,
      @EventBus FlowEventBus bus,
      @StepRef(note = "wrapped up, or timed out with CONTINUE: start anew, or end if close requested")
          Transition ESTABLISH,
      @StepRef(note = "timed out with KEEP_WAITING: keep waiting") Transition AWAIT_WRAP_UP) {
    return afterWrapUpWait(node, instance, wrapUp, fired, bus, ESTABLISH, AWAIT_WRAP_UP);
  }

  /** Keeps waiting for a wrap-up past {@code wrapUpTimeout}, with {@link WrapUpTimeoutPolicy#KEEP_WAITING}. */
  @StepFunction(transit = "AFTER_AWAIT_WRAP_UP", note = "Keep waiting for the wrap-up; warn every wrapUpTimeout")
  static CompletableFuture<Optional<CompletableFuture<?>>> AWAIT_WRAP_UP(
      @In NodeRuntime node, @EventBus FlowEventBus bus) {
    return bus.next(node.config.wrapUpTimeout());
  }

  @TransitFunction
  static Transition AFTER_AWAIT_WRAP_UP(
      @In NodeRuntime node,
      @In EphemeralNodeInstance instance,
      @In CompletableFuture<Void> wrapUp,
      @InRet Optional<CompletableFuture<?>> fired,
      @EventBus FlowEventBus bus,
      @StepRef(note = "wrapped up: start anew, or end if close requested") Transition ESTABLISH,
      @StepRef(note = "still not wrapped up: keep waiting") Transition AWAIT_WRAP_UP) {
    return afterWrapUpWait(node, instance, wrapUp, fired, bus, ESTABLISH, AWAIT_WRAP_UP);
  }

  /** The wrap-up completed: start anew. Timed out: keep waiting, or continue, as the policy says. */
  private static Transition afterWrapUpWait(
      NodeRuntime node,
      EphemeralNodeInstance instance,
      CompletableFuture<Void> wrapUp,
      Optional<CompletableFuture<?>> fired,
      FlowEventBus bus,
      Transition establish,
      Transition awaitWrapUp) {
    if (fired.isPresent() && fired.get() == wrapUp) {
      return establish;
    }
    if (fired.isEmpty()) {
      if (node.config.wrapUpTimeoutPolicy() == WrapUpTimeoutPolicy.KEEP_WAITING) {
        node.warn(
            "wrap-up of " + instance + " (listener, loss hook) hasn't completed within "
                + node.config.wrapUpTimeout()
                + "; a new instance waits for it",
            null);
        return awaitWrapUp;
      } else {
        // The wrap-up may still be running while the new instance's logic starts
        bus.unregister(wrapUp);
        node.continuedPastWrapUp(instance);
        node.warn(
            "wrap-up of " + instance + " (listener, loss hook) didn't complete within "
                + node.config.wrapUpTimeout()
                + "; continuing with a new instance, which may overlap it",
            null);
        return establish;
      }
    }
    throw new IllegalStateException("unexpected future on the event bus: " + fired.get());
  }

  // ---------------------------------------------------------------- common events

  /** Close requested while no instance is established: the Flow ends. */
  private static Transition onCloseWithoutInstance(NodeRuntime node, CompletableFuture<?> fired, Transition end) {
    requireCloseSignal(node, fired);
    return stop(node, end);
  }

  /** Close requested while an instance is established: it's lost, and the Flow ends after the wrap-up. */
  private static Transition onCloseWithInstance(
      NodeRuntime node, CompletableFuture<?> fired, OutPrm<LossReason> lossReason, Transition wrapUp) {
    requireCloseSignal(node, fired);
    lossReason.setOutValue(LossReason.CLOSED);
    return wrapUp;
  }

  /** Besides the futures a step waits for, only the close signal is registered on the bus. */
  private static void requireCloseSignal(NodeRuntime node, CompletableFuture<?> fired) {
    if (fired != node.closeSignal) {
      throw new IllegalStateException("unexpected future on the event bus: " + fired);
    }
  }

  // ---------------------------------------------------------------- helpers

  private static Transition stop(NodeRuntime node, Transition end) {
    node.stopped();
    return end;
  }

  private static Transition retry(
      NodeRuntime node, InOutPrm<Integer> failures, Throwable error, Transition backoff) {
    failures.setOutValue(failures.getInValue() + 1);
    node.attemptFailed(error);
    return backoff;
  }
}
