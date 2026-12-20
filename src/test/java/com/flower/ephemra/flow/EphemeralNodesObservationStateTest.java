package com.flower.ephemra.flow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.ephemra.EphemeralNodeListener;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.InsertedNode;
import com.flower.ephemra.LostNode;
import com.flower.ephemra.StoreDeleteHook;
import com.flower.ephemra.StoreInsertHook;
import com.flower.ephemra.StoreLossHook;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.NodeMark;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Mark and Check on a voter's stall map, with a monotonic clock the test controls. */
public class EphemeralNodesObservationStateTest {
  private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

  private final AtomicLong nanos = new AtomicLong(Duration.ofHours(1).toNanos());
  /** N = 10 s, T = 2 s, minQuorum = 1. */
  private NodeRuntime env = runtime(EphemraConfig.DEFAULTS);
  private final EphemeralNodesObservationState state = new EphemeralNodesObservationState();
  private final EphemeralNodeInstance voter = new EphemeralNodeInstance("a");
  /** Voting nodes a (this voter), b and c, and a non-voting node d, none heartbeating. */
  private final List<EphemeralNodeRecord> records =
      List.of(
          new EphemeralNodeRecord("a", "A", true, 0, T0, EphemraConfig.DEFAULTS),
          new EphemeralNodeRecord("b", "B", true, 0, T0, EphemraConfig.DEFAULTS),
          new EphemeralNodeRecord("c", "C", true, 0, T0, EphemraConfig.DEFAULTS),
          new EphemeralNodeRecord("d", "D", false, 0, T0, EphemraConfig.DEFAULTS));

  @Test
  void aJumpOfTheMonotonicClockDoesntMakeOthersStalled() {
    read();
    advance(Duration.ofSeconds(2));
    read();
    // The clock jumps 20 s ahead between two reads that are a tick apart in real time
    advance(Duration.ofSeconds(22));
    EphemeralNodesObservationState.TickPlan plan = read();

    assertTrue(plan.newMarks.isEmpty(), plan.newMarks.toString());
    assertTrue(plan.toDelete.isEmpty());
    assertEquals(Set.of("a", "b", "c"), env.lastLiveVoters(), "b and c still count as live voters");
  }

  @Test
  void aNodeIsStalledAfterNAndEnoughReads() {
    read();
    // Reads every T = 2 s: after N = 10 s, the 5th read since the first sees the same versions
    for (int i = 1; i < 5; i++) {
      advance(Duration.ofSeconds(2));
      assertTrue(read().newMarks.isEmpty());
    }
    advance(Duration.ofSeconds(2));
    EphemeralNodesObservationState.TickPlan plan = read();

    assertEquals(
        Set.of("b", "c", "d"), plan.newMarks.stream().map(NodeMark::markedNodeId).collect(Collectors.toSet()));
    assertEquals(Set.of("a"), env.lastLiveVoters());
  }

  @Test
  void moreTimeDoesntReplaceReads() {
    read();
    // Ticks slowed down to one every 5 s: N has passed after two reads, but stalls need N / T = 5 of them
    for (int i = 1; i < 5; i++) {
      advance(Duration.ofSeconds(5));
      assertTrue(read().newMarks.isEmpty(), "read " + i);
    }
    advance(Duration.ofSeconds(5));
    assertEquals(3, read().newMarks.size());
  }

  @Test
  void stallsNeedCeilingOfNOverTReads() {
    // N / T = 10 / 3 isn't whole: 4 further reads are needed, not 3
    env =
        runtime(
            EphemraConfig.DEFAULTS.toBuilder()
                .tickInterval(Duration.ofSeconds(3))
                .safetyMargin(Duration.ofSeconds(4))
                .build());
    read();
    // Two reads 3 s apart, then the clock jumps 1 s ahead just before the third: it measures 10 s
    advance(Duration.ofSeconds(3));
    read();
    advance(Duration.ofSeconds(3));
    read();
    advance(Duration.ofSeconds(4));
    EphemeralNodesObservationState.TickPlan plan = read();
    assertTrue(plan.newMarks.isEmpty(), plan.newMarks.toString());
    assertEquals(Set.of("a", "b", "c"), env.lastLiveVoters());

    advance(Duration.ofSeconds(3));
    plan = read();
    assertEquals(
        Set.of("b", "c", "d"), plan.newMarks.stream().map(NodeMark::markedNodeId).collect(Collectors.toSet()));
    assertEquals(Set.of("a"), env.lastLiveVoters());
  }

  private NodeRuntime runtime(EphemraConfig config) {
    return NodeRuntime.create(
        "A",
        true,
        config,
        new UnusedStore(),
        StoreInsertHook.none(),
        StoreDeleteHook.none(),
        null,
        Clock.fixed(T0, ZoneOffset.UTC),
        nanos::get,
        new EphemeralNodeListener() {},
        anomaly -> {});
  }

  private EphemeralNodesObservationState.TickPlan read() {
    return state.process(env, voter, records, List.of());
  }

  private void advance(Duration duration) {
    nanos.addAndGet(duration.toNanos());
  }

  /** Mark and Check don't touch the store. */
  private static final class UnusedStore implements EphemraStore<Object> {
    @Override
    public CompletableFuture<Void> insertNode(InsertedNode node, Instant now, StoreInsertHook<Object> hook) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<EphemeralNodesSnapshot> readEphemeralNodesSnapshot() {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Boolean> upsertMark(NodeMark mark) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Boolean> delete(DeleteRequest request, StoreDeleteHook<Object> hook) {
      throw new UnsupportedOperationException();
    }

    @Override
    public CompletableFuture<Void> runLossHook(LostNode node, StoreLossHook<Object> hook) {
      throw new UnsupportedOperationException();
    }
  }
}
