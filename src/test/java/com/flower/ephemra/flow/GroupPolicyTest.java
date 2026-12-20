package com.flower.ephemra.flow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.ephemra.Anomaly;
import com.flower.ephemra.EphemeralNodeListener;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.NodePolicy;
import com.flower.ephemra.StoreDeleteHook;
import com.flower.ephemra.StoreInsertHook;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.NodeMark;
import com.flower.ephemra.store.StoredPolicy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * EPH-30: a voter judges each node by the group policy stored with it, never deleting an instance before the instance's
 * own validity has passed, and never one whose policy it doesn't know.
 */
public class GroupPolicyTest {
  private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
  private static final Duration TICK = EphemraConfig.DEFAULTS.tickInterval();
  /** Review 4's owner: N = 30 s and a 3 s margin, so valid for 27 s after a heartbeat. */
  private static final NodePolicy LONG = new NodePolicy(Duration.ofSeconds(30), Duration.ofSeconds(3), 1, "");
  /** {@code ceil((27 s + 2 s) * 1000 / 999)}. */
  private static final long LONG_THRESHOLD = 29_029_029_030L;

  private final AtomicLong nanos = new AtomicLong(Duration.ofHours(1).toNanos());
  private final List<Anomaly> anomalies = new ArrayList<>();
  private final EphemeralNodesObservationState state = new EphemeralNodesObservationState();
  private final EphemeralNodeInstance voter = new EphemeralNodeInstance("a");
  private NodeRuntime env = runtime(EphemraConfig.DEFAULTS);
  private List<EphemeralNodeRecord> records = List.of();
  private List<NodeMark> marks = List.of();

  @Test
  void theThresholdIsTheLeastThatCoversTheTargetsValidity() {
    EphemraConfig config = EphemraConfig.DEFAULTS;
    assertEquals(LONG_THRESHOLD, EphemeralNodesObservationState.thresholdNanos(config, StoredPolicy.known(LONG)));
    // X - T - ceil(X / 1000) >= L holds at X, and not a nanosecond earlier
    long l = LONG.lossTimeout().toNanos();
    long t = TICK.toNanos();
    assertTrue(LONG_THRESHOLD - t - ceilDiv(LONG_THRESHOLD, 1000) >= l);
    assertTrue(LONG_THRESHOLD - 1 - t - ceilDiv(LONG_THRESHOLD - 1, 1000) < l);
  }

  /** With one policy everywhere, X = N, as before EPH-30. */
  @Test
  void aNodeWithTheVotersOwnPolicyIsJudgedAsBefore() {
    EphemraConfig fast =
        EphemraConfig.builder()
            .heartbeatInterval(Duration.ofSeconds(1))
            .expiryThreshold(Duration.ofSeconds(5))
            .tickInterval(Duration.ofMillis(500))
            .safetyMargin(Duration.ofSeconds(1))
            .build();
    for (EphemraConfig config : List.of(EphemraConfig.DEFAULTS, fast)) {
      assertEquals(
          config.expiryThreshold().toNanos(),
          EphemeralNodesObservationState.thresholdNanos(config, StoredPolicy.known(config.policy())));
    }
  }

  /** Review 4's reproduction: voters with a 10 s expiry deleted an owner valid for 27 s at 14.5 s. */
  @Test
  void aNodeIsntMarkedBeforeXHasPassed() {
    records = List.of(self(), node("t", false, 0, LONG));
    read();
    // 15 further reads, but the 15th is a nanosecond short of X
    for (int i = 1; i <= 14; i++) {
      advance(TICK);
      assertNothingPlanned(read(), "read " + i);
    }
    advanceNanos(LONG_THRESHOLD - 14 * TICK.toNanos() - 1);
    assertNothingPlanned(read(), "read 15");

    advanceNanos(1);
    EphemeralNodesObservationState.TickPlan plan = read();
    assertEquals(List.of("t"), marked(plan));
    assertEquals(List.of("t"), deleted(plan));
  }

  @Test
  void aNodeIsntMarkedBeforeCeilXOverTReads() {
    records = List.of(self(), node("t", false, 0, LONG));
    read();
    for (int i = 1; i <= 13; i++) {
      advance(TICK);
      assertNothingPlanned(read(), "read " + i);
    }
    // The clock jumps: X has passed after 14 further reads, but 15 are needed
    advance(Duration.ofSeconds(4));
    assertNothingPlanned(read(), "read 14");

    advance(TICK);
    assertEquals(List.of("t"), marked(read()));
  }

  @Test
  void aHeartbeatJustBeforeXRestartsTheObservation() {
    records = List.of(self(), node("t", false, 0, LONG));
    read();
    for (int i = 1; i <= 14; i++) {
      advance(TICK);
      read();
    }
    // A heartbeat lands at 28 s, a read before X
    records = List.of(self(), node("t", false, 1, LONG));
    for (int i = 0; i <= 14; i++) {
      assertNothingPlanned(read(), "read " + i + " after the heartbeat");
      advance(TICK);
    }
    // 15 reads and 30 s after the heartbeat
    assertEquals(List.of("t"), marked(read()));
  }

  @Test
  void extremeDurationsNeverStallANode() {
    NodePolicy overflowsDuration =
        new NodePolicy(Duration.ofSeconds(Long.MAX_VALUE), Duration.ofSeconds(1), 1, "");
    NodePolicy overflowsNanos = new NodePolicy(Duration.ofDays(400 * 365), Duration.ofSeconds(1), 1, "");
    for (NodePolicy policy : List.of(overflowsDuration, overflowsNanos)) {
      assertEquals(
          Long.MAX_VALUE,
          EphemeralNodesObservationState.thresholdNanos(EphemraConfig.DEFAULTS, StoredPolicy.known(policy)),
          policy.toString());
    }
    records = List.of(self(), node("t1", false, 0, overflowsDuration), node("t2", false, 0, overflowsNanos));
    read();
    for (int i = 0; i < 20; i++) {
      advance(Duration.ofDays(365 * 10));
      assertNothingPlanned(read(), "read " + i);
    }
  }

  @Test
  void aNodeWithAnUnknownPolicyIsNeverMarkedOrDeletedAndReportedOnce() {
    records =
        List.of(
            self(),
            node("missing", false, 0, StoredPolicy.missing()),
            node("malformed", false, 0, StoredPolicy.malformed("minQuorum isn't an int: 1.9")),
            node("unsupported", false, 0, StoredPolicy.unsupported("policy format 2")));
    // Not even with a quorum of marks
    marks =
        records.stream()
            .skip(1)
            .map(r -> new NodeMark(r.nodeId(), "a", 0, 10_000, T0))
            .toList();
    read();
    for (int i = 0; i < 100; i++) {
      advance(TICK);
      assertNothingPlanned(read(), "read " + i);
    }
    assertEquals(
        Set.of("missing", "malformed", "unsupported"),
        anomalies.stream()
            .filter(a -> a.type() == Anomaly.Type.UNKNOWN_POLICY)
            .map(Anomaly::nodeId)
            .collect(Collectors.toSet()));
    assertEquals(3, anomalies.size(), anomalies.toString());
  }

  /** It can't stall, so it can't drop out of the live set: the quorum stays a majority with it. */
  @Test
  void aVoterWithAnUnknownPolicyCantReduceTheQuorum() {
    records =
        List.of(
            self(),
            node("b", true, 0, StoredPolicy.missing()),
            node("t", false, 0, StoredPolicy.known(EphemraConfig.DEFAULTS.policy())));
    read();
    for (int i = 0; i < 100; i++) {
      advance(TICK);
      EphemeralNodesObservationState.TickPlan plan = read();
      assertTrue(plan.toDelete.isEmpty(), "read " + i + ": a's mark alone isn't 2 of {a, b}");
    }
    assertEquals(Set.of("a", "b"), env.lastLiveVoters());

    // Its marks count
    marks = List.of(new NodeMark("t", "b", 0, 10_000, T0), new NodeMark("t", "a", 0, 10_000, T0));
    advance(TICK);
    DeleteRequest request = Objects.requireNonNull(read().toDelete.peek());
    assertEquals("t", request.node().nodeId());
    assertEquals(2, request.quorum());
  }

  @Test
  void theQuorumIsAtLeastTheTargetsMinQuorum() {
    NodePolicy two = new NodePolicy(Duration.ofSeconds(10), Duration.ofSeconds(3), 2, "");
    records = List.of(self(), node("two", false, 0, two), node("one", false, 0, EphemraConfig.DEFAULTS.policy()));
    EphemeralNodesObservationState.TickPlan plan = readUntilMarked(2);
    assertEquals(List.of("one"), deleted(plan), "a voter alone isn't 2");
  }

  /** It still marks it, as evidence for voters that do accept the version. */
  @Test
  void aVoterDoesntDeleteANodeWhoseDeleteHookVersionItDoesntAccept() {
    records = List.of(self(), node("t", false, 0, policy("claims-v2")));
    read();
    assertEquals(1, anomalies.size(), anomalies.toString());
    Anomaly mismatch = anomalies.get(0);
    assertEquals(Anomaly.Type.POLICY_MISMATCH, mismatch.type());
    assertTrue(mismatch.detail().contains("won't delete it"), mismatch.detail());

    EphemeralNodesObservationState.TickPlan plan = readUntilMarked(1);
    assertEquals(List.of(), deleted(plan));
    assertEquals(1, anomalies.size(), "reported once: " + anomalies);
  }

  @Test
  void aVoterDeletesItsOwnAndTheAcceptedDeleteHookVersionsOnly() {
    env =
        runtime(
            EphemraConfig.DEFAULTS.toBuilder()
                .deleteHookVersion("claims-v2")
                .acceptsDeleteHookVersions(Set.of("claims-v1"))
                .build());
    records =
        List.of(
            self(),
            node("v1", false, 0, policy("claims-v1")),
            node("v2", false, 0, policy("claims-v2")),
            node("v3", false, 0, policy("claims-v3")),
            node("unversioned", false, 0, policy("")));
    EphemeralNodesObservationState.TickPlan plan = readUntilMarked(4);
    assertEquals(Set.of("v1", "v2"), Set.copyOf(deleted(plan)));
    // The hook is told which contract each one requires
    assertEquals(
        Set.of("v1=claims-v1", "v2=claims-v2"),
        plan.toDelete.stream()
            .map(DeleteRequest::deletedNode)
            .map(n -> n.nodeId() + "=" + n.deleteHookVersion())
            .collect(Collectors.toSet()));
  }

  @Test
  void aVoterOfTheEarlierVersionDoesntDeleteTheLaterOne() {
    env = runtime(EphemraConfig.DEFAULTS.toBuilder().deleteHookVersion("claims-v1").build());
    records =
        List.of(self(), node("v1", false, 0, policy("claims-v1")), node("v2", false, 0, policy("claims-v2")));
    assertEquals(List.of("v1"), deleted(readUntilMarked(2)));
  }

  /** The default hook cleans nothing up: it can't claim a versioned cleanup contract. */
  @Test
  void aVotingNodeWithoutADeleteHookCantClaimAVersion() {
    EphemraConfig v2 = EphemraConfig.DEFAULTS.toBuilder().deleteHookVersion("claims-v2").build();
    EphemraConfig acceptsV1 = EphemraConfig.DEFAULTS.toBuilder().acceptsDeleteHookVersions(Set.of("claims-v1")).build();
    for (EphemraConfig config : List.of(v2, acceptsV1)) {
      assertThrows(
          IllegalArgumentException.class, () -> runtime(config, true, StoreDeleteHook.none()), config.toString());
      runtime(config, true, (tx, node) -> CompletableFuture.completedFuture(null));
      runtime(config, false, StoreDeleteHook.none());
    }
    // Accepting unversioned nodes claims nothing
    runtime(
        EphemraConfig.DEFAULTS.toBuilder().acceptsDeleteHookVersions(Set.of("")).build(),
        true,
        StoreDeleteHook.none());
  }

  private static NodePolicy policy(String deleteHookVersion) {
    return new NodePolicy(Duration.ofSeconds(10), Duration.ofSeconds(3), 1, deleteHookVersion);
  }

  private EphemeralNodeRecord self() {
    return node("a", true, 0, env.config.policy());
  }

  private static EphemeralNodeRecord node(String id, boolean voting, long version, NodePolicy policy) {
    return node(id, voting, version, StoredPolicy.known(policy));
  }

  private static EphemeralNodeRecord node(String id, boolean voting, long version, StoredPolicy policy) {
    return new EphemeralNodeRecord(id, id.toUpperCase(), voting, version, T0, null, policy);
  }

  /** Reads every tick until {@code count} nodes are marked, at most a minute. */
  private EphemeralNodesObservationState.TickPlan readUntilMarked(int count) {
    for (int i = 0; i < 30; i++) {
      EphemeralNodesObservationState.TickPlan plan = read();
      if (!plan.newMarks.isEmpty()) {
        assertEquals(count, plan.newMarks.size(), marked(plan).toString());
        return plan;
      }
      advance(TICK);
    }
    throw new AssertionError("nothing marked");
  }

  private EphemeralNodesObservationState.TickPlan read() {
    return state.process(env, voter, records, marks);
  }

  private static void assertNothingPlanned(EphemeralNodesObservationState.TickPlan plan, String message) {
    assertTrue(
        plan.stalled.isEmpty() && plan.newMarks.isEmpty() && plan.toDelete.isEmpty(),
        message + ": stalled " + plan.stalled);
  }

  private static List<String> marked(EphemeralNodesObservationState.TickPlan plan) {
    return plan.newMarks.stream().map(NodeMark::markedNodeId).toList();
  }

  private static List<String> deleted(EphemeralNodesObservationState.TickPlan plan) {
    return plan.toDelete.stream().map(r -> r.node().nodeId()).toList();
  }

  private void advance(Duration duration) {
    advanceNanos(duration.toNanos());
  }

  private void advanceNanos(long value) {
    nanos.addAndGet(value);
  }

  private static long ceilDiv(long a, long b) {
    return -Math.floorDiv(-a, b);
  }

  private NodeRuntime runtime(EphemraConfig config) {
    return runtime(config, true, (tx, node) -> CompletableFuture.completedFuture(null));
  }

  private NodeRuntime runtime(EphemraConfig config, boolean voting, StoreDeleteHook<Object> deleteHook) {
    return NodeRuntime.create(
        "A",
        voting,
        config,
        new EphemeralNodesObservationStateTest.UnusedStore(),
        StoreInsertHook.none(),
        deleteHook,
        null,
        Clock.fixed(T0, ZoneOffset.UTC),
        nanos::get,
        new EphemeralNodeListener() {},
        anomalies::add);
  }
}
