package com.flower.ephemra;

import com.flower.ephemra.store.ActiveNode;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.ExpireRequest;
import com.flower.ephemra.store.NodeMark;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * In-memory {@link EphemraStore} with the same conditional and transactional semantics as
 * {@link com.flower.ephemra.mysql.MySqlEphemraStore}. Thread-safe so several holders on different contexts can share it.
 */
final class InMemoryEphemraStore implements EphemraStore<InMemoryEphemraStore.Tx> {
  static final class NodeRow {
    final String nodeId;
    final String ownerEntityId;
    final NodeKind kind;
    long version;
    Instant lastHeartbeatAt;
    String status = "ACTIVE";
    Instant expiredAt;
    String expiredBy;

    NodeRow(String nodeId, String ownerEntityId, NodeKind kind, Instant lastHeartbeatAt) {
      this.nodeId = nodeId;
      this.ownerEntityId = ownerEntityId;
      this.kind = kind;
      this.lastHeartbeatAt = lastHeartbeatAt;
    }

    NodeRow copy() {
      NodeRow copy = new NodeRow(nodeId, ownerEntityId, kind, lastHeartbeatAt);
      copy.version = version;
      copy.status = status;
      copy.expiredAt = expiredAt;
      copy.expiredBy = expiredBy;
      return copy;
    }
  }

  /** What expiry hooks write through. */
  final class Tx {
    void setEntityStatus(String entityId, String status) {
      synchronized (InMemoryEphemraStore.this) {
        entityStatus.put(entityId, status);
      }
    }
  }

  private final Map<String, NodeRow> nodes = new LinkedHashMap<>();
  private final Map<String, NodeMark> marks = new LinkedHashMap<>();
  private final Map<String, String> entityStatus = new HashMap<>();

  // ---------------------------------------------------------------- EphemraStore

  @Override
  public synchronized CompletableFuture<Void> ensureEntity(String entityId) {
    entityStatus.putIfAbsent(entityId, null);
    return CompletableFuture.completedFuture(null);
  }

  @Override
  public synchronized CompletableFuture<Void> insertNode(
      String nodeId, String ownerEntityId, NodeKind kind, Instant now) {
    if (nodes.containsKey(nodeId)) {
      return CompletableFuture.failedFuture(new IllegalStateException("duplicate node " + nodeId));
    }
    nodes.put(nodeId, new NodeRow(nodeId, ownerEntityId, kind, now));
    return CompletableFuture.completedFuture(null);
  }

  @Override
  public synchronized CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
    NodeRow row = nodes.get(nodeId);
    if (row == null || !row.status.equals("ACTIVE")) {
      return CompletableFuture.completedFuture(false);
    }
    row.version++;
    row.lastHeartbeatAt = now;
    return CompletableFuture.completedFuture(true);
  }

  @Override
  public synchronized CompletableFuture<List<ActiveNode>> readActiveNodes() {
    List<ActiveNode> result = new ArrayList<>();
    for (NodeRow row : nodes.values()) {
      if (row.status.equals("ACTIVE")) {
        result.add(
            new ActiveNode(row.nodeId, row.ownerEntityId, row.kind, row.version, row.lastHeartbeatAt));
      }
    }
    return CompletableFuture.completedFuture(result);
  }

  @Override
  public synchronized CompletableFuture<List<NodeMark>> readMarks() {
    return CompletableFuture.completedFuture(new ArrayList<>(marks.values()));
  }

  @Override
  public synchronized CompletableFuture<Void> upsertMarks(List<NodeMark> newMarks) {
    for (NodeMark mark : newMarks) {
      marks.put(markKey(mark.markedNodeId(), mark.markerEntityId()), mark);
    }
    return CompletableFuture.completedFuture(null);
  }

  @Override
  public CompletableFuture<Boolean> expire(ExpireRequest request, ExpiryHook<Tx> hook) {
    NodeRow before;
    Map<String, String> entitiesBefore;
    synchronized (this) {
      ActiveNode node = request.node();
      NodeRow row = nodes.get(node.nodeId());
      if (row == null || !row.status.equals("ACTIVE") || row.version != node.heartbeatVersion()) {
        return CompletableFuture.completedFuture(false);
      }
      long count =
          marks.values().stream()
              .filter(
                  m ->
                      m.markedNodeId().equals(node.nodeId())
                          && m.observedVersion() == node.heartbeatVersion()
                          && request.liveHolders().contains(m.markerEntityId()))
              .count();
      if (count < request.quorum()) {
        return CompletableFuture.completedFuture(false);
      }
      before = row.copy();
      entitiesBefore = new HashMap<>(entityStatus);
      row.status = "EXPIRED";
      row.expiredAt = request.now();
      row.expiredBy = request.expiredBy();
    }
    CompletableFuture<Void> result;
    try {
      result = hook.onExpired(new Tx(), request.expiredNode());
    } catch (RuntimeException e) {
      rollback(before, entitiesBefore);
      return CompletableFuture.failedFuture(e);
    }
    return result.handle(
        (v, err) -> {
          if (err != null) {
            rollback(before, entitiesBefore);
            throw err instanceof java.util.concurrent.CompletionException
                ? (java.util.concurrent.CompletionException) err
                : new java.util.concurrent.CompletionException(err);
          }
          return true;
        });
  }

  @Override
  public synchronized CompletableFuture<Integer> deleteExpired(Instant expiredBefore, int limit) {
    List<NodeRow> expired =
        nodes.values().stream()
            .filter(r -> r.status.equals("EXPIRED") && r.expiredAt.isBefore(expiredBefore))
            .sorted(Comparator.comparing(r -> r.expiredAt))
            .limit(limit)
            .toList();
    for (NodeRow row : expired) {
      marks.values().removeIf(m -> m.markedNodeId().equals(row.nodeId));
      nodes.remove(row.nodeId);
    }
    return CompletableFuture.completedFuture(expired.size());
  }

  @Override
  public synchronized CompletableFuture<Integer> deleteStaleMarks() {
    int before = marks.size();
    marks
        .values()
        .removeIf(
            m -> {
              NodeRow row = nodes.get(m.markedNodeId());
              return row == null || (row.status.equals("ACTIVE") && row.version != m.observedVersion());
            });
    return CompletableFuture.completedFuture(before - marks.size());
  }

  // ---------------------------------------------------------------- test helpers

  synchronized NodeRow row(String nodeId) {
    return nodes.get(nodeId);
  }

  synchronized String status(String nodeId) {
    NodeRow row = nodes.get(nodeId);
    return row == null ? "DELETED" : row.status;
  }

  synchronized List<String> nodeIdsOwnedBy(String entityId) {
    return nodes.values().stream()
        .filter(r -> r.ownerEntityId.equals(entityId))
        .map(r -> r.nodeId)
        .toList();
  }

  synchronized String entityStatus(String entityId) {
    return entityStatus.get(entityId);
  }

  synchronized List<NodeMark> marks() {
    return new ArrayList<>(marks.values());
  }

  /** What a faulty or rogue holder might do: expire a node without a quorum. */
  synchronized void forceExpire(String nodeId, Instant now) {
    NodeRow row = nodes.get(nodeId);
    row.status = "EXPIRED";
    row.expiredAt = now;
    row.expiredBy = "rogue";
  }

  private synchronized void rollback(NodeRow before, Map<String, String> entitiesBefore) {
    nodes.put(before.nodeId, before);
    entityStatus.clear();
    entityStatus.putAll(entitiesBefore);
  }

  private static String markKey(String nodeId, String markerEntityId) {
    return nodeId + "\u0000" + markerEntityId;
  }
}
