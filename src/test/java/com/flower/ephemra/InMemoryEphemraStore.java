package com.flower.ephemra;

import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.ExpireRequest;
import com.flower.ephemra.store.NodeMark;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * In-memory {@link EphemraStore} with the same conditional and transactional semantics as
 * {@link com.flower.ephemra.mysql.MySqlEphemraStore}. Thread-safe so nodes on different Flower engines can share it.
 */
final class InMemoryEphemraStore implements EphemraStore<InMemoryEphemraStore.Tx> {
  static final class NodeRow {
    final String nodeId;
    final String ownerEntityId;
    final boolean voting;
    long version;
    Instant lastHeartbeatAt;
    String status = "ACTIVE";
    Instant expiredAt;
    String expiredBy;

    NodeRow(String nodeId, String ownerEntityId, boolean voting, Instant lastHeartbeatAt) {
      this.nodeId = nodeId;
      this.ownerEntityId = ownerEntityId;
      this.voting = voting;
      this.lastHeartbeatAt = lastHeartbeatAt;
    }

    NodeRow copy() {
      NodeRow copy = new NodeRow(nodeId, ownerEntityId, voting, lastHeartbeatAt);
      copy.version = version;
      copy.status = status;
      copy.expiredAt = expiredAt;
      copy.expiredBy = expiredBy;
      return copy;
    }
  }

  /** What hooks write through. */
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
  /** Nodes whose delete transaction is running, like rows locked by {@code SELECT ... FOR UPDATE}. */
  private final Set<String> deleting = new HashSet<>();

  // ---------------------------------------------------------------- EphemraStore

  @Override
  public synchronized CompletableFuture<Void> ensureEntity(String entityId) {
    entityStatus.putIfAbsent(entityId, null);
    return CompletableFuture.completedFuture(null);
  }

  @Override
  public synchronized CompletableFuture<Void> insertNode(
      String nodeId, String ownerEntityId, boolean voting, Instant now) {
    if (nodes.containsKey(nodeId)) {
      return CompletableFuture.failedFuture(new IllegalStateException("duplicate node " + nodeId));
    }
    nodes.put(nodeId, new NodeRow(nodeId, ownerEntityId, voting, now));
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
  public synchronized CompletableFuture<List<EphemeralNodeRecord>> readEphemeralNodeRecords() {
    List<EphemeralNodeRecord> result = new ArrayList<>();
    for (NodeRow row : nodes.values()) {
      if (row.status.equals("ACTIVE")) {
        result.add(
            new EphemeralNodeRecord(row.nodeId, row.ownerEntityId, row.voting, row.version, row.lastHeartbeatAt));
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
      marks.put(markKey(mark.markedNodeId(), mark.markerNodeId()), mark);
    }
    return CompletableFuture.completedFuture(null);
  }

  @Override
  public CompletableFuture<Boolean> expire(ExpireRequest request, ExpiryHook<Tx> hook) {
    NodeRow before;
    Map<String, String> entitiesBefore;
    synchronized (this) {
      EphemeralNodeRecord node = request.node();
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
                          && request.liveVoters().contains(m.markerNodeId()))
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
  public CompletableFuture<Integer> deleteExpired(Instant expiredBefore, int limit, DeleteHook<Tx> hook) {
    List<NodeRow> expired;
    Map<String, String> entitiesBefore;
    synchronized (this) {
      expired =
          nodes.values().stream()
              .filter(
                  r ->
                      r.status.equals("EXPIRED")
                          && r.expiredAt.isBefore(expiredBefore)
                          && !deleting.contains(r.nodeId))
              .sorted(Comparator.comparing(r -> r.expiredAt))
              .limit(limit)
              .toList();
      expired.forEach(row -> deleting.add(row.nodeId));
      entitiesBefore = new HashMap<>(entityStatus);
    }
    CompletableFuture<Void> hooks = CompletableFuture.completedFuture(null);
    for (NodeRow row : expired) {
      ExpiredNode node =
          new ExpiredNode(row.nodeId, row.ownerEntityId, row.voting, row.version, row.expiredAt, row.expiredBy);
      hooks = hooks.thenCompose(v -> hook.onDelete(new Tx(), node));
    }
    return hooks.handle(
        (v, err) -> {
          synchronized (this) {
            expired.forEach(row -> deleting.remove(row.nodeId));
            if (err == null) {
              for (NodeRow row : expired) {
                marks.values().removeIf(m -> m.markedNodeId().equals(row.nodeId));
                nodes.remove(row.nodeId);
              }
              return expired.size();
            } else {
              rollbackEntities(entitiesBefore);
              throw err instanceof CompletionException ? (CompletionException) err : new CompletionException(err);
            }
          }
        });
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

  @Override
  public CompletableFuture<Void> runLossHook(LostNode node, LossHook<Tx> hook) {
    Map<String, String> entitiesBefore;
    synchronized (this) {
      entitiesBefore = new HashMap<>(entityStatus);
    }
    CompletableFuture<Void> result;
    try {
      result = hook.onLost(new Tx(), node);
    } catch (RuntimeException e) {
      result = CompletableFuture.failedFuture(e);
    }
    return result.handle(
        (v, err) -> {
          if (err == null) {
            return null;
          } else {
            rollbackEntities(entitiesBefore);
            throw err instanceof CompletionException ? (CompletionException) err : new CompletionException(err);
          }
        });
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

  /** What a faulty or rogue voter might do: expire a node without a quorum. */
  synchronized void forceExpire(String nodeId, Instant now) {
    NodeRow row = nodes.get(nodeId);
    row.status = "EXPIRED";
    row.expiredAt = now;
    row.expiredBy = "rogue";
  }

  private synchronized void rollback(NodeRow before, Map<String, String> entitiesBefore) {
    nodes.put(before.nodeId, before);
    rollbackEntities(entitiesBefore);
  }

  private synchronized void rollbackEntities(Map<String, String> entitiesBefore) {
    entityStatus.clear();
    entityStatus.putAll(entitiesBefore);
  }

  private static String markKey(String nodeId, String markerNodeId) {
    return nodeId + "\u0000" + markerNodeId;
  }
}
