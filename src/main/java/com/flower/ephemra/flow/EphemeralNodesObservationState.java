package com.flower.ephemra.flow;

import com.flower.ephemra.Anomaly;
import com.flower.ephemra.EphemraConfig;
import com.flower.ephemra.EphemraObserver;
import com.flower.ephemra.NodePolicy;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.NodeMark;
import com.flower.ephemra.store.StoredPolicy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nullable;

/**
 * One voting node's view of the other nodes: the stall map of docs/design.md#1-mark, and the anomalies already
 * reported. Owned by {@link ExpirySweepFlow}, whose Steps run one at a time, so it needs no locking.
 */
final class EphemeralNodesObservationState {
  /** What a tick decided, from one read of nodes and marks. */
  static final class TickPlan {
    static TickPlan empty() {
      return new TickPlan(new ArrayDeque<>(), new ArrayDeque<>(), List.of());
    }

    /** This voter's new marks; consumed by WRITE_MARK. */
    final Deque<NodeMark> newMarks;
    /** Nodes that pass the quorum and timestamp checks in this voter's view; consumed by DELETE. */
    final Deque<DeleteRequest> toDelete;
    /** The nodes stalled in this voter's view, in snapshot order: the sweep's targets. */
    final List<String> stalled;
    /** The targets' places in the {@link SweepQueue}, once it ordered this plan. */
    private Map<String, Long> places = Map.of();

    TickPlan(Deque<NodeMark> newMarks, Deque<DeleteRequest> toDelete, List<String> stalled) {
      this.newMarks = newMarks;
      this.toDelete = toDelete;
      this.stalled = stalled;
    }

    void order(Map<String, Long> places) {
      this.places = places;
    }

    /**
     * Whether the next item is a mark rather than a delete: the one whose node is sooner in the queue. A node's
     * mark comes before its delete, which may count it; so do all marks before all deletes in an unordered plan.
     */
    boolean markNext() {
      NodeMark mark = newMarks.peek();
      DeleteRequest delete = toDelete.peek();
      if (mark == null || delete == null) {
        return mark != null;
      }
      return places.getOrDefault(mark.markedNodeId(), 0L) <= places.getOrDefault(delete.node().nodeId(), 0L);
    }

    /** Drops the rest of the plan. */
    void clear() {
      newMarks.clear();
      toDelete.clear();
    }
  }

  /** A node's version, when this voter first saw it, and how many of its reads have seen it since. */
  private static final class ObservedEphemeralNodeState {
    final String ownerEntityId;
    final long version;
    final long sinceNanos;
    /** {@code X}: see {@link #thresholdNanos}. */
    final long thresholdNanos;
    /** {@code ceil(X / T)}. */
    final long minReads;
    long reads = 1;

    ObservedEphemeralNodeState(
        String ownerEntityId, long version, long sinceNanos, long thresholdNanos, long tickNanos) {
      this.ownerEntityId = ownerEntityId;
      this.version = version;
      this.sinceNanos = sinceNanos;
      this.thresholdNanos = thresholdNanos;
      this.minReads = 1 + (thresholdNanos - 1) / tickNanos;
    }

    /**
     * Stalled: the version stayed the same for {@code X} on this voter's monotonic clock, and through at least
     * {@code ceil(X / T)} further reads. Reads are a tick apart in real time, so a jump of the clock can't fake a
     * stall on its own.
     */
    boolean stalled(long now) {
      return now - sinceNanos >= thresholdNanos && reads - 1 >= minReads;
    }
  }

  /**
   * {@code X}: how long a voter must see a node's version unchanged before it counts as stalled, so that the node
   * has given its instance up by then: {@code max(N, ceil((L + T) * 1000 / 999))}, with the voter's {@code N} and
   * {@code T}, and the node's loss timeout {@code L}. With {@code ceil(X / T)} reads, one of which may come early
   * after a clock jump, and up to {@code X / 1000} drift, the real observation is at least {@code L}. See
   * docs/design.md#group-policy. {@link Long#MAX_VALUE}, never, if the node's policy isn't known, or {@code X} doesn't
   * fit in a long: rounding never makes it shorter.
   */
  static long thresholdNanos(EphemraConfig voter, StoredPolicy target) {
    NodePolicy policy = target.policy();
    if (policy == null) {
      return Long.MAX_VALUE;
    }
    try {
      Duration a = policy.lossTimeout().plus(voter.tickInterval());
      // a * 1000 / 999 = a + a / 999, rounded up
      Duration drift = a.dividedBy(999);
      if (drift.multipliedBy(999).compareTo(a) < 0) {
        drift = drift.plusNanos(1);
      }
      Duration x = a.plus(drift);
      return (x.compareTo(voter.expiryThreshold()) > 0 ? x : voter.expiryThreshold()).toNanos();
    } catch (ArithmeticException e) {
      return Long.MAX_VALUE;
    }
  }

  private final Map<String, ObservedEphemeralNodeState> observed = new HashMap<>();
  /** Anomalies already reported, per node, so they aren't repeated on every tick. */
  private final Map<String, Set<String>> reported = new HashMap<>();

  void clear() {
    observed.clear();
    reported.clear();
  }

  void deleted(String nodeId) {
    observed.remove(nodeId);
  }

  /** The owner entity of a node in this voter's view; empty if it isn't. */
  String ownerOf(String nodeId) {
    ObservedEphemeralNodeState seen = observed.get(nodeId);
    return seen == null ? "" : seen.ownerEntityId;
  }

  /** Mark and Check: updates the stall map, reports anomalies, and plans the tick's writes. */
  TickPlan process(
      NodeRuntime env, EphemeralNodeInstance voter, List<EphemeralNodeRecord> nodes, List<NodeMark> marks) {
    long now = env.nanoTime();
    Instant wallNow = env.clock.instant();
    String self = voter.nodeId;

    Map<String, EphemeralNodeRecord> recordsById = new LinkedHashMap<>();
    for (EphemeralNodeRecord node : nodes) {
      recordsById.put(node.nodeId(), node);
    }
    if (env.observing()) {
      for (Map.Entry<String, ObservedEphemeralNodeState> gone : observed.entrySet()) {
        if (!recordsById.containsKey(gone.getKey())) {
          env.membershipChange(
              voter, gone.getKey(), gone.getValue().ownerEntityId, EphemraObserver.MembershipChange.Kind.DISAPPEARED);
        }
      }
    }
    observed.keySet().retainAll(recordsById.keySet());
    reported.keySet().retainAll(recordsById.keySet());

    Map<String, List<NodeMark>> marksByNode = new HashMap<>();
    for (NodeMark mark : marks) {
      marksByNode.computeIfAbsent(mark.markedNodeId(), k -> new ArrayList<>()).add(mark);
    }
    for (EphemeralNodeRecord node : nodes) {
      if (node.nodeId().equals(self)) {
        continue;
      }
      ObservedEphemeralNodeState seen = observed.get(node.nodeId());
      if (seen == null) {
        env.membershipChange(
            voter, node.nodeId(), node.ownerEntityId(), EphemraObserver.MembershipChange.Kind.APPEARED);
      }
      if (seen == null || seen.version != node.heartbeatVersion()) {
        observed.put(
            node.nodeId(),
            new ObservedEphemeralNodeState(
                node.ownerEntityId(),
                node.heartbeatVersion(),
                now,
                thresholdNanos(env.config, node.policy()),
                env.config.tickInterval().toNanos()));
      } else {
        seen.reads++;
      }
      checkPolicy(env, node);
      if (isFuture(env, node.lastHeartbeatAt(), wallNow)) {
        report(
            env,
            new Anomaly(
                Anomaly.Type.FUTURE_TIMESTAMP,
                node.nodeId(),
                node.nodeId(),
                "last_heartbeat_at " + node.lastHeartbeatAt() + " is ahead of " + wallNow),
            node.nodeId());
      }
    }
    for (NodeMark mark : marks) {
      if (recordsById.containsKey(mark.markedNodeId()) && isFuture(env, mark.markedAt(), wallNow)) {
        report(
            env,
            new Anomaly(
                Anomaly.Type.FUTURE_TIMESTAMP,
                mark.markedNodeId(),
                mark.markerNodeId(),
                "marked_at " + mark.markedAt() + " is ahead of " + wallNow),
            mark.markerNodeId());
      }
    }
    checkSelf(env, voter, recordsById, marksByNode);

    if (env.observing()) {
      observedStalls(env, nodes.size(), now);
    }

    Set<String> liveVoters = liveVoters(self, nodes, now);
    env.liveVoters(liveVoters);

    // 1. Mark
    Deque<NodeMark> newMarks = new ArrayDeque<>();
    List<EphemeralNodeRecord> stalled = new ArrayList<>();
    for (EphemeralNodeRecord node : nodes) {
      ObservedEphemeralNodeState seen = observed.get(node.nodeId());
      if (seen == null || !seen.stalled(now)) {
        continue;
      }
      long stallNanos = now - seen.sinceNanos;
      stalled.add(node);
      List<NodeMark> nodeMarks = marksByNode.computeIfAbsent(node.nodeId(), k -> new ArrayList<>());
      boolean alreadyMarked =
          nodeMarks.stream()
              .anyMatch(
                  m -> m.markerNodeId().equals(self) && m.observedVersion() == node.heartbeatVersion());
      if (!alreadyMarked) {
        NodeMark mark =
            new NodeMark(node.nodeId(), self, node.heartbeatVersion(), stallNanos / 1_000_000, wallNow);
        nodeMarks.removeIf(m -> m.markerNodeId().equals(self));
        nodeMarks.add(mark);
        newMarks.add(mark);
      }
    }

    // 2. Check
    Deque<DeleteRequest> toDelete = new ArrayDeque<>();
    for (EphemeralNodeRecord node : stalled) {
      DeleteRequest request =
          check(env, self, node, marksByNode.getOrDefault(node.nodeId(), List.of()), liveVoters);
      if (request != null) {
        toDelete.add(request);
      }
    }
    return new TickPlan(newMarks, toDelete, stalled.stream().map(EphemeralNodeRecord::nodeId).toList());
  }

  /**
   * Returns the delete request if a quorum of live voters marked {@code node} at its current version, else null.
   * Timestamps are checked too, but only reported: wall clocks never decide whether a node is deleted.
   */
  @Nullable
  private DeleteRequest check(
      NodeRuntime env,
      String self,
      EphemeralNodeRecord node,
      List<NodeMark> nodeMarks,
      Set<String> liveVoters) {
    NodePolicy policy = node.policy().policy();
    // Only a node with a known policy can stall, but the voter must also accept its delete hook version: it marks
    // the node regardless, as evidence for voters that do
    if (policy == null || !env.config.acceptsDeleteHookVersion(policy.deleteHookVersion())) {
      return null;
    }
    // A node doesn't vote on itself
    List<String> live = new ArrayList<>(liveVoters);
    live.remove(node.nodeId());
    int quorum = Math.max(Math.max(env.config.minQuorum(), policy.minQuorum()), live.size() / 2 + 1);
    if (quorum > live.size()) {
      return null;
    }

    int matching = 0;
    for (NodeMark mark : nodeMarks) {
      if (mark.observedVersion() != node.heartbeatVersion() || !live.contains(mark.markerNodeId())) {
        continue;
      }
      matching++;
      // The marker saw the node stall for elapsedMs after a heartbeat stamped lastHeartbeatAt. A mismatch means a
      // skewed wall clock, or a marker measuring wrong: reported, but it doesn't block, as wall clocks may disagree
      Instant earliestPlausible = node.lastHeartbeatAt().plusMillis(mark.elapsedMs());
      if (mark.markedAt().plus(env.config.timestampTolerance()).isBefore(earliestPlausible)) {
        report(
            env,
            new Anomaly(
                Anomaly.Type.MARK_TIME_MISMATCH,
                node.nodeId(),
                mark.markerNodeId(),
                "marked_at "
                    + mark.markedAt()
                    + " is before last_heartbeat_at "
                    + node.lastHeartbeatAt()
                    + " + elapsed "
                    + mark.elapsedMs()
                    + " ms"),
            mark.markerNodeId());
      }
    }
    if (matching >= quorum) {
      return new DeleteRequest(node, live, quorum, self);
    } else {
      return null;
    }
  }

  /** "Someone marked me expired, but I'm OK": marks at the voter's own current version while it heartbeats fine. */
  private void checkSelf(
      NodeRuntime env,
      EphemeralNodeInstance voter,
      Map<String, EphemeralNodeRecord> recordsById,
      Map<String, List<NodeMark>> marksByNode) {
    EphemeralNodeRecord self = recordsById.get(voter.nodeId);
    if (self == null || voter.ended.isDone() || env.remainingNanos(voter) <= 0) {
      return;
    }
    for (NodeMark mark : marksByNode.getOrDefault(voter.nodeId, List.of())) {
      if (mark.observedVersion() == self.heartbeatVersion()) {
        report(
            env,
            new Anomaly(
                Anomaly.Type.MARKED_WHILE_HEALTHY,
                voter.nodeId,
                mark.markerNodeId(),
                "marked at version " + mark.observedVersion() + " while heartbeating"),
            mark.markerNodeId() + "/v" + mark.observedVersion());
      }
    }
  }

  /**
   * Reports the tick's early stall figures: the nodes whose version looked unchanged for longer than {@code H + T},
   * the most a healthy node's can, and the longest any did. See {@link EphemraObserver.SweepTick}.
   */
  private void observedStalls(NodeRuntime env, int liveNodes, long now) {
    long healthy = env.config.heartbeatInterval().plus(env.config.tickInterval()).toNanos();
    int stalled = 0;
    long longest = 0;
    for (ObservedEphemeralNodeState seen : observed.values()) {
      long unchanged = now - seen.sinceNanos;
      if (unchanged > healthy) {
        stalled++;
      }
      longest = Math.max(longest, unchanged);
    }
    env.sweepTicks.observed(liveNodes, stalled, longest);
  }

  /** This voter plus every other voting node that isn't stalled in this voter's view. */
  private Set<String> liveVoters(String self, List<EphemeralNodeRecord> nodes, long now) {
    Set<String> live = new TreeSet<>();
    live.add(self);
    for (EphemeralNodeRecord node : nodes) {
      if (!node.voting()) {
        continue;
      }
      // A voter with an unknown policy never stalls, so it always counts: it can't shrink the quorum
      ObservedEphemeralNodeState seen = observed.get(node.nodeId());
      if (seen != null && !seen.stalled(now)) {
        live.add(node.nodeId());
      }
    }
    return live;
  }

  /**
   * Reports, once per node, a policy this voter doesn't know, so it never deletes the node; or one that differs from
   * its own, which it judges the node by.
   */
  private void checkPolicy(NodeRuntime env, EphemeralNodeRecord node) {
    NodePolicy policy = node.policy().policy();
    if (policy == null) {
      report(
          env,
          new Anomaly(
              Anomaly.Type.UNKNOWN_POLICY,
              node.nodeId(),
              node.nodeId(),
              node.policy().status()
                  + ": "
                  + node.policy().detail()
                  + "; this voter won't mark or delete it"
                  + (node.voting() ? ", and counts it as a live voter" : "")),
          "policy");
      return;
    }
    NodePolicy own = env.config.policy();
    if (policy.equals(own)) {
      return;
    }
    String detail =
        "policy "
            + policy
            + " differs from this voter's "
            + own
            + "; it's stalled after "
            + NodeRuntime.nanos(thresholdNanos(env.config, node.policy()));
    if (!env.config.acceptsDeleteHookVersion(policy.deleteHookVersion())) {
      detail +=
          "; this voter doesn't accept delete hook version '" + policy.deleteHookVersion() + "', so won't delete it";
    }
    report(env, new Anomaly(Anomaly.Type.POLICY_MISMATCH, node.nodeId(), node.nodeId(), detail), "policy");
  }

  private static boolean isFuture(NodeRuntime env, Instant timestamp, Instant wallNow) {
    return timestamp.isAfter(wallNow.plus(env.config.timestampTolerance()));
  }

  /** Reports an anomaly once per node and {@code dedupeKey}, until the node disappears or this is cleared. */
  private void report(NodeRuntime env, Anomaly anomaly, String dedupeKey) {
    Set<String> keys = reported.computeIfAbsent(anomaly.nodeId(), k -> new HashSet<>());
    if (keys.add(anomaly.type() + "/" + dedupeKey)) {
      env.report(anomaly);
    }
  }
}
