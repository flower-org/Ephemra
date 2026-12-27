package com.flower.ephemra.flow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.ephemra.EphemeralNodeListener;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.EphemraObserver.AbandonedHeartbeatCompleted.Matched;
import com.flower.ephemra.LossReason;
import com.flower.ephemra.StoreDeleteHook;
import com.flower.ephemra.StoreInsertHook;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/**
 * An operation's completion is timed when it completes, not when the node handles it: a pause in between doesn't
 * change what's reported.
 */
public class CompletionTimingTest {
  private static final long SECOND = Duration.ofSeconds(1).toNanos();

  private final AtomicLong now = new AtomicLong();
  private final List<Object> events = new CopyOnWriteArrayList<>();
  private final NodeRuntime node = node(new Recording());

  private NodeRuntime node(EphemraObserver observer) {
    return NodeRuntime.create(
        "A",
        false,
        EphemraConfig.DEFAULTS,
        new EphemeralNodesObservationStateTest.UnusedStore(),
        StoreInsertHook.none(),
        StoreDeleteHook.none(),
        null,
        Clock.fixed(Instant.EPOCH, ZoneOffset.UTC),
        now::get,
        () -> 0.5,
        new EphemeralNodeListener() {
          @Override
          public void onEstablished(String nodeId) {}

          @Override
          public CompletableFuture<Void> onLost(String nodeId, LossReason reason) {
            return CompletableFuture.completedFuture(null);
          }

          @Override
          public void onFailed(Throwable error) {}
        },
        anomaly -> {},
        observer);
  }

  /** Sent at 1 s, against a 4 s deadline. */
  private HeartbeatFlow.Heartbeat sent(CompletableFuture<Boolean> operation, Completion completion) {
    now.set(SECOND);
    return new HeartbeatFlow.Heartbeat(
        node.timed(() -> operation, completion).get(), SECOND, SECOND, 4 * SECOND, completion);
  }

  @Test
  void theCompletionIsRecordedBeforeTheFutureCompletesWithTheSameResult() {
    CompletableFuture<Boolean> operation = new CompletableFuture<>();
    Completion completion = node.completion();
    CompletableFuture<Boolean> timed = node.timed(() -> operation, completion).get();
    AtomicLong seen = new AtomicLong(-1);
    CompletableFuture<Boolean> unused = timed.whenComplete((result, error) -> seen.set(completion.nanosOr(-1)));

    now.set(2 * SECOND);
    operation.complete(true);
    now.set(9 * SECOND);

    assertEquals(2 * SECOND, seen.get());
    assertTrue(timed.join());

    IllegalStateException failure = new IllegalStateException("db");
    CompletableFuture<Boolean> failing = new CompletableFuture<>();
    CompletableFuture<Boolean> timedFailure = node.timed(() -> failing, node.completion()).get();
    failing.completeExceptionally(failure);
    assertSame(failure, NodeRuntime.failure(timedFailure));
  }

  @Test
  void withoutAnObserverNothingIsWrappedOrRecorded() {
    NodeRuntime unobserved = node(EphemraObserver.NONE);
    assertSame(Completion.UNOBSERVED, unobserved.completion());
    CompletableFuture<Boolean> operation = new CompletableFuture<>();
    Supplier<CompletableFuture<Boolean>> work = () -> operation;
    assertSame(work, unobserved.timed(work, unobserved.completion()));
  }

  /** Completed at 2 s, handled at 5 s, after the deadline: its latency is 1 s, not 4 s. */
  @Test
  void aHeartbeatHandledLateReportsWhenItCompleted() {
    CompletableFuture<Boolean> operation = new CompletableFuture<>();
    HeartbeatFlow.Heartbeat heartbeat = sent(operation, node.completion());
    now.set(2 * SECOND);
    operation.complete(true);

    now.set(5 * SECOND);
    node.heartbeatDecided(
        new EphemeralNodeInstance("i"),
        heartbeat,
        EphemraObserver.Heartbeat.Decision.SUCCEEDED_PROCESSED_LATE,
        null);

    EphemraObserver.Heartbeat event = (EphemraObserver.Heartbeat) events.get(0);
    assertEquals(Duration.ofSeconds(1), event.latency());
    assertEquals(Duration.ofSeconds(3), event.validityAtSend());
    assertEquals(Duration.ofSeconds(-1), event.validityAtDecision());
  }

  /**
   * Completed at 2 s, before the 4 s deadline, but abandoned at 5 s, after a pause: it didn't complete after the
   * deadline, 1 s after it was sent.
   */
  @Test
  void anAbandonedHeartbeatThatCompletedBeforeAPauseCompletedBeforeTheDeadline() {
    CompletableFuture<Boolean> operation = new CompletableFuture<>();
    HeartbeatFlow.Heartbeat heartbeat = sent(operation, node.completion());
    now.set(2 * SECOND);
    operation.complete(true);

    now.set(5 * SECOND);
    node.heartbeatDecided(
        new EphemeralNodeInstance("i"), heartbeat, EphemraObserver.Heartbeat.Decision.ABANDONED, null);

    EphemraObserver.AbandonedHeartbeatCompleted completed = (EphemraObserver.AbandonedHeartbeatCompleted) events.get(1);
    assertTrue(completed.succeeded());
    assertEquals(EphemraObserver.AbandonedHeartbeatCompleted.Matched.MATCHED, completed.matched());
    assertFalse(completed.completedAfterDeadline());
    assertEquals(Duration.ofSeconds(1), completed.sinceSent());
  }

  /** Abandoned at 2 s, completing at 5 s, after the 4 s deadline. */
  @Test
  void anAbandonedHeartbeatThatCompletesAfterTheDeadlineSaysSo() {
    CompletableFuture<Boolean> operation = new CompletableFuture<>();
    HeartbeatFlow.Heartbeat heartbeat = sent(operation, node.completion());
    now.set(2 * SECOND);
    node.heartbeatDecided(
        new EphemeralNodeInstance("i"), heartbeat, EphemraObserver.Heartbeat.Decision.ABANDONED, null);
    assertEquals(Duration.ofSeconds(1), ((EphemraObserver.Heartbeat) events.get(0)).latency(), "to the decision");

    now.set(5 * SECOND);
    operation.complete(false);

    EphemraObserver.AbandonedHeartbeatCompleted completed = (EphemraObserver.AbandonedHeartbeatCompleted) events.get(1);
    assertTrue(completed.completedAfterDeadline());
    assertEquals(EphemraObserver.AbandonedHeartbeatCompleted.Matched.UNMATCHED, completed.matched());
    assertEquals(Duration.ofSeconds(4), completed.sinceSent());
  }

  /**
   * Abandoned at 2 s, its operation completing at 3 s, before the 4 s deadline, or at 5 s, after it: whether it
   * updated the node's row, matched no row, or failed. {@code succeeded} still says only whether it ran.
   */
  @Test
  void anAbandonedHeartbeatSaysWhetherItMatchedTheNodesRow() {
    for (long completesAt : new long[] {3 * SECOND, 5 * SECOND}) {
      boolean after = completesAt > 4 * SECOND;
      assertAbandoned(completesAt, op -> op.complete(true), true, Matched.MATCHED, after);
      assertAbandoned(completesAt, op -> op.complete(false), true, Matched.UNMATCHED, after);
      assertAbandoned(
          completesAt, op -> op.completeExceptionally(new IllegalStateException("db")), false, Matched.UNAVAILABLE,
          after);
    }
  }

  private void assertAbandoned(
      long completesAt,
      java.util.function.Consumer<CompletableFuture<Boolean>> completing,
      boolean succeeded,
      Matched matched,
      boolean afterDeadline) {
    events.clear();
    CompletableFuture<Boolean> operation = new CompletableFuture<>();
    HeartbeatFlow.Heartbeat heartbeat = sent(operation, node.completion());
    now.set(2 * SECOND);
    node.heartbeatDecided(
        new EphemeralNodeInstance("i"), heartbeat, EphemraObserver.Heartbeat.Decision.ABANDONED, null);
    now.set(completesAt);
    completing.accept(operation);

    EphemraObserver.AbandonedHeartbeatCompleted completed = (EphemraObserver.AbandonedHeartbeatCompleted) events.get(1);
    String what = matched + " at " + completesAt;
    assertEquals(succeeded, completed.succeeded(), what);
    assertEquals(matched, completed.matched(), what);
    assertEquals(afterDeadline, completed.completedAfterDeadline(), what);
    assertEquals(succeeded ? null : "db", completed.failure() == null ? null : completed.failure().getMessage(), what);
  }

  /** Made without its {@code matched}, as before it was reported: unavailable. */
  @Test
  void anAbandonedHeartbeatEventMadeAsBeforeHasNoMatch() {
    assertEquals(
        Matched.UNAVAILABLE,
        new EphemraObserver.AbandonedHeartbeatCompleted("n", true, false, Duration.ZERO, null).matched());
  }

  /** An insert sent at 0 s, completed at 1 s, and handled at 6 s: its latency is 1 s. */
  @Test
  void anInsertHandledLateReportsWhenItCompleted() {
    EphemeralNodeInstance instance = new EphemeralNodeInstance("i", node.completion());
    instance.start(0);
    CompletableFuture<Void> insert = new CompletableFuture<>();
    CompletableFuture<Void> unused = node.timed(() -> insert, instance.insertCompletion).get();
    now.set(SECOND);
    insert.complete(null);

    now.set(6 * SECOND);
    node.establishAttempt(instance, EphemraObserver.EstablishAttempt.Outcome.PROCESSED_LATE, null);

    assertEquals(
        new EphemraObserver.EstablishAttempt(
            "i", EphemraObserver.EstablishAttempt.Outcome.PROCESSED_LATE, Duration.ofSeconds(1), null),
        events.get(0));
  }

  private final class Recording implements EphemraObserver {
    @Override
    public void onEstablishAttempt(EstablishAttempt event) {
      events.add(event);
    }

    @Override
    public void onHeartbeat(Heartbeat event) {
      events.add(event);
    }

    @Override
    public void onAbandonedHeartbeatCompleted(AbandonedHeartbeatCompleted event) {
      events.add(event);
    }
  }
}
