package com.flower.ephemra.flow;

import com.flower.ephemra.Anomaly;
import com.flower.ephemra.NodeKind;
import com.flower.ephemra.store.ActiveNode;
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
 * One holder's view of other entities' nodes: the stall map of docs/design.md#1-mark, and the anomalies already
 * reported. Owned by {@link ExpirySweepFlow}, whose Steps run one at a time, so it needs no locking.
 */
final class Observations {
  /** What a tick decided, from one read of nodes and marks. */
  static final class TickPlan {
    static TickPlan empty() {
      return new TickPlan(List.of(), new ArrayDeque<>(), false, Instant.EPOCH);
    }

    final List<NodeMark> newMarks;
    /** Nodes that pass the quorum and timestamp checks in this holder's view; consumed by EXPIRE. */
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

  /** A node's version, and when this holder first saw it. */
  private static final class Observed {
    final long version;
    final long sinceNanos;

    Observed(long version, long sinceNanos) {
      this.version = version;
      this.sinceNanos = sinceNanos;
    }
  }

  private final Map<String, Observed> observed = new HashMap<>();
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
  TickPlan process(Environment env, List<ActiveNode> nodes, List<NodeMark> marks) {
    long now = env.nanoTime();
    Instant wallNow = env.clock.instant();
    String self = env.entityId;

    Map<String, ActiveNode> active = new LinkedHashMap<>();
    for (ActiveNode node : nodes) {
      active.put(node.nodeId(), node);
    }
    observed.keySet().retainAll(active.keySet());
    reported.keySet().retainAll(active.keySet());

    Map<String, List<NodeMark>> marksByNode = new HashMap<>();
    boolean hasStaleMarks = false;
    for (NodeMark mark : marks) {
      marksByNode.computeIfAbsent(mark.markedNodeId(), k -> new ArrayList<>()).add(mark);
      ActiveNode node = active.get(mark.markedNodeId());
      if (node != null && node.heartbeatVersion() != mark.observedVersion()) {
        hasStaleMarks = true;
      }
    }
    // Marks on nodes that aren't ACTIVE: either tombstones, removed by Delete, or orphans
    if (!marksByNode.keySet().stream().allMatch(active::containsKey)) {
      hasStaleMarks = true;
    }

    for (ActiveNode node : nodes) {
      if (node.ownerEntityId().equals(self)) {
        continue;
      }
      Observed seen = observed.get(node.nodeId());
      if (seen == null || seen.version != node.heartbeatVersion()) {
        observed.put(node.nodeId(), new Observed(node.heartbeatVersion(), now));
      }
      if (isFuture(env, node.lastHeartbeatAt(), wallNow)) {
        report(
            env,
            new Anomaly(
                Anomaly.Type.FUTURE_TIMESTAMP,
                node.nodeId(),
                node.ownerEntityId(),
                "last_heartbeat_at " + node.lastHeartbeatAt() + " is ahead of " + wallNow),
            node.ownerEntityId());
      }
    }
    for (NodeMark mark : marks) {
      if (active.containsKey(mark.markedNodeId()) && isFuture(env, mark.markedAt(), wallNow)) {
        report(
            env,
            new Anomaly(
                Anomaly.Type.FUTURE_TIMESTAMP,
                mark.markedNodeId(),
                mark.markerEntityId(),
                "marked_at " + mark.markedAt() + " is ahead of " + wallNow),
            mark.markerEntityId());
      }
    }
    checkOwnNodes(env, active, marksByNode);

    Set<String> liveHolders = liveHolders(env, nodes, now);
    env.status.liveHolders(liveHolders);

    // 1. Mark
    List<NodeMark> newMarks = new ArrayList<>();
    List<ActiveNode> stalled = new ArrayList<>();
    for (ActiveNode node : nodes) {
      Observed seen = observed.get(node.nodeId());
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
                  m -> m.markerEntityId().equals(self) && m.observedVersion() == node.heartbeatVersion());
      if (!alreadyMarked) {
        NodeMark mark =
            new NodeMark(node.nodeId(), self, node.heartbeatVersion(), stallNanos / 1_000_000, wallNow);
        nodeMarks.removeIf(m -> m.markerEntityId().equals(self));
        nodeMarks.add(mark);
        newMarks.add(mark);
      }
    }

    // 2. Check
    Deque<ExpireRequest> toExpire = new ArrayDeque<>();
    for (ActiveNode node : stalled) {
      ExpireRequest request =
          check(env, node, marksByNode.getOrDefault(node.nodeId(), List.of()), liveHolders, wallNow);
      if (request != null) {
        toExpire.add(request);
      }
    }
    return new TickPlan(newMarks, toExpire, hasStaleMarks, wallNow);
  }

  /** Returns the expire request if {@code node} passes the quorum and timestamp checks, else null. */
  @Nullable
  private ExpireRequest check(
      Environment env, ActiveNode node, List<NodeMark> nodeMarks, Set<String> liveHolders, Instant wallNow) {
    List<String> live = new ArrayList<>(liveHolders);
    live.remove(node.ownerEntityId());
    int quorum = Math.max(env.config.minQuorum(), live.size() / 2 + 1);
    if (quorum > live.size()) {
      return null;
    }

    boolean blocked = isFuture(env, node.lastHeartbeatAt(), wallNow);
    int matching = 0;
    for (NodeMark mark : nodeMarks) {
      if (mark.observedVersion() != node.heartbeatVersion() || !live.contains(mark.markerEntityId())) {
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
                mark.markerEntityId(),
                "marked_at "
                    + mark.markedAt()
                    + " is before last_heartbeat_at "
                    + node.lastHeartbeatAt()
                    + " + elapsed "
                    + mark.elapsedMs()
                    + " ms"),
            mark.markerEntityId());
      }
    }
    if (blocked || matching < quorum) {
      return null;
    }
    return new ExpireRequest(node, live, quorum, env.entityId, wallNow);
  }

  /** "Someone marked me expired, but I'm OK": marks at the current version of a node that heartbeats fine. */
  private void checkOwnNodes(
      Environment env, Map<String, ActiveNode> active, Map<String, List<NodeMark>> marksByNode) {
    for (OwnNode own : env.ownNodes.values()) {
      ActiveNode node = active.get(own.nodeId);
      if (node == null || own.ended.isDone() || env.remainingNanos(own) <= 0) {
        continue;
      }
      for (NodeMark mark : marksByNode.getOrDefault(own.nodeId, List.of())) {
        if (mark.observedVersion() == node.heartbeatVersion()) {
          report(
              env,
              new Anomaly(
                  Anomaly.Type.MARKED_WHILE_HEALTHY,
                  own.nodeId,
                  mark.markerEntityId(),
                  "marked at version " + mark.observedVersion() + " while heartbeating"),
              mark.markerEntityId() + "/v" + mark.observedVersion());
        }
      }
    }
  }

  /** This holder plus every other holder whose holder node changed within the last {@code N}. */
  private Set<String> liveHolders(Environment env, List<ActiveNode> nodes, long now) {
    Set<String> live = new TreeSet<>();
    live.add(env.entityId);
    for (ActiveNode node : nodes) {
      if (node.kind() != NodeKind.HOLDER) {
        continue;
      }
      Observed seen = observed.get(node.nodeId());
      if (seen != null && now - seen.sinceNanos < env.expiryNanos()) {
        live.add(node.ownerEntityId());
      }
    }
    return live;
  }

  private static boolean isFuture(Environment env, Instant timestamp, Instant wallNow) {
    return timestamp.isAfter(wallNow.plus(env.config.timestampTolerance()));
  }

  /** Reports an anomaly once per node and {@code dedupeKey}, until the node disappears or this is cleared. */
  private void report(Environment env, Anomaly anomaly, String dedupeKey) {
    Set<String> keys = reported.computeIfAbsent(anomaly.nodeId(), k -> new HashSet<>());
    if (keys.add(anomaly.type() + "/" + dedupeKey)) {
      env.report(anomaly);
    }
  }
}
