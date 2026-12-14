package com.flower.ephemra.flow;

import com.flower.ephemra.Anomaly;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.ExpireRequest;
import com.flower.ephemra.store.NodeMark;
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
      return new TickPlan(List.of(), new ArrayDeque<>(), false, Instant.EPOCH);
    }

    final List<NodeMark> newMarks;
    /** Nodes that pass the quorum and timestamp checks in this voter's view; consumed by EXPIRE. */
    final Deque<ExpireRequest> toExpire;
    final boolean hasStaleMarks;
    final Instant wallNow;

    TickPlan(List<NodeMark> newMarks, Deque<ExpireRequest> toExpire, boolean hasStaleMarks, Instant wallNow) {
      this.newMarks = newMarks;
      this.toExpire = toExpire;
      this.hasStaleMarks = hasStaleMarks;
      this.wallNow = wallNow;
    }
  }

  /** A node's version, and when this voter first saw it. */
  private static final class ObservedEphemeralNodeState {
    final long version;
    final long sinceNanos;

    ObservedEphemeralNodeState(long version, long sinceNanos) {
      this.version = version;
      this.sinceNanos = sinceNanos;
    }
  }

  private final Map<String, ObservedEphemeralNodeState> observed = new HashMap<>();
  /** Anomalies already reported, per node, so they aren't repeated on every tick. */
  private final Map<String, Set<String>> reported = new HashMap<>();

  void clear() {
    observed.clear();
    reported.clear();
  }

  void expired(String nodeId) {
    observed.remove(nodeId);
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
    observed.keySet().retainAll(recordsById.keySet());
    reported.keySet().retainAll(recordsById.keySet());

    Map<String, List<NodeMark>> marksByNode = new HashMap<>();
    boolean hasStaleMarks = false;
    for (NodeMark mark : marks) {
      marksByNode.computeIfAbsent(mark.markedNodeId(), k -> new ArrayList<>()).add(mark);
      EphemeralNodeRecord node = recordsById.get(mark.markedNodeId());
      if (node != null && node.heartbeatVersion() != mark.observedVersion()) {
        hasStaleMarks = true;
      }
    }
    // Marks on nodes that aren't ACTIVE: either tombstones, removed by Delete, or orphans
    if (!marksByNode.keySet().stream().allMatch(recordsById::containsKey)) {
      hasStaleMarks = true;
    }

    for (EphemeralNodeRecord node : nodes) {
      if (node.nodeId().equals(self)) {
        continue;
      }
      ObservedEphemeralNodeState seen = observed.get(node.nodeId());
      if (seen == null || seen.version != node.heartbeatVersion()) {
        observed.put(node.nodeId(), new ObservedEphemeralNodeState(node.heartbeatVersion(), now));
      }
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

    Set<String> liveVoters = liveVoters(self, nodes, now, env.expiryNanos());
    env.liveVoters(liveVoters);

    // 1. Mark
    List<NodeMark> newMarks = new ArrayList<>();
    List<EphemeralNodeRecord> stalled = new ArrayList<>();
    for (EphemeralNodeRecord node : nodes) {
      ObservedEphemeralNodeState seen = observed.get(node.nodeId());
      if (seen == null) {
        continue;
      }
      long stallNanos = now - seen.sinceNanos;
      if (stallNanos < env.expiryNanos()) {
        continue;
      }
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
    Deque<ExpireRequest> toExpire = new ArrayDeque<>();
    for (EphemeralNodeRecord node : stalled) {
      ExpireRequest request =
          check(env, self, node, marksByNode.getOrDefault(node.nodeId(), List.of()), liveVoters, wallNow);
      if (request != null) {
        toExpire.add(request);
      }
    }
    return new TickPlan(newMarks, toExpire, hasStaleMarks, wallNow);
  }

  /** Returns the expire request if {@code node} passes the quorum and timestamp checks, else null. */
  @Nullable
  private ExpireRequest check(
      NodeRuntime env,
      String self,
      EphemeralNodeRecord node,
      List<NodeMark> nodeMarks,
      Set<String> liveVoters,
      Instant wallNow) {
    // A node doesn't vote on itself
    List<String> live = new ArrayList<>(liveVoters);
    live.remove(node.nodeId());
    int quorum = Math.max(env.config.minQuorum(), live.size() / 2 + 1);
    if (quorum > live.size()) {
      return null;
    }

    boolean blocked = isFuture(env, node.lastHeartbeatAt(), wallNow);
    int matching = 0;
    for (NodeMark mark : nodeMarks) {
      if (mark.observedVersion() != node.heartbeatVersion() || !live.contains(mark.markerNodeId())) {
        continue;
      }
      matching++;
      if (isFuture(env, mark.markedAt(), wallNow)) {
        blocked = true;
      }
      // The marker saw the node stall for elapsedMs after a heartbeat stamped lastHeartbeatAt
      Instant earliestPlausible = node.lastHeartbeatAt().plusMillis(mark.elapsedMs());
      if (mark.markedAt().plus(env.config.timestampTolerance()).isBefore(earliestPlausible)) {
        blocked = true;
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
    if (blocked || matching < quorum) {
      return null;
    }
    return new ExpireRequest(node, live, quorum, self, wallNow);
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

  /** This voter plus every other voting node that changed within the last {@code N}. */
  private Set<String> liveVoters(String self, List<EphemeralNodeRecord> nodes, long now, long expiryNanos) {
    Set<String> live = new TreeSet<>();
    live.add(self);
    for (EphemeralNodeRecord node : nodes) {
      if (!node.voting()) {
        continue;
      }
      ObservedEphemeralNodeState seen = observed.get(node.nodeId());
      if (seen != null && now - seen.sinceNanos < expiryNanos) {
        live.add(node.nodeId());
      }
    }
    return live;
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
