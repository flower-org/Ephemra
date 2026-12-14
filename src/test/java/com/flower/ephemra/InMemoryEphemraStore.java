package com.flower.ephemra;

import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.NodeMark;
import java.time.Instant;
import java.util.ArrayList;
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

    NodeRow(String nodeId, String ownerEntityId, boolean voting, Instant lastHeartbeatAt) {
      this.nodeId = nodeId;
      this.ownerEntityId = ownerEntityId;
      this.voting = voting;
      this.lastHeartbeatAt = lastHeartbeatAt;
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
  private final Map<String, Long> membershipVersion = new HashMap<>();
  /** Nodes whose delete transaction is running, like rows locked by {@code SELECT ... FOR UPDATE}. */
  private final Set<String> deleting = new HashSet<>();

  // ---------------------------------------------------------------- EphemraStore

  @Override
  public CompletableFuture<Void> insertNode(InsertedNode node, Instant now, InsertHook<Tx> hook) {
    Map<String, String> entitiesBefore;
    synchronized (this) {
      if (nodes.containsKey(node.nodeId())) {
        return CompletableFuture.failedFuture(new IllegalStateException("duplicate node " + node.nodeId()));
      }
      entitiesBefore = new HashMap<>(entityStatus);
    }
    CompletableFuture<Void> result;
    try {
      result = hook.onInsert(new Tx(), node);
    } catch (RuntimeException e) {
      result = CompletableFuture.failedFuture(e);
    }
    return result.handle(
        (v, err) -> {
          synchronized (this) {
            if (err == null) {
              entityStatus.putIfAbsent(node.ownerEntityId(), null);
              membershipVersion.merge(node.ownerEntityId(), 1L, Long::sum);
              nodes.put(node.nodeId(), new NodeRow(node.nodeId(), node.ownerEntityId(), node.voting(), now));
              return null;
            } else {
              rollbackEntities(entitiesBefore);
              throw err instanceof CompletionException ? (CompletionException) err : new CompletionException(err);
            }
          }
        });
  }

  /** Inserts a node without a hook. */
  CompletableFuture<Void> insertNode(String nodeId, String ownerEntityId, boolean voting, Instant now) {
    return insertNode(new InsertedNode(nodeId, ownerEntityId, voting), now, InsertHook.none());
  }

  @Override
  public synchronized CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
    NodeRow row = nodes.get(nodeId);
    if (row == null || deleting.contains(nodeId)) {
      return CompletableFuture.completedFuture(false);
    }
    row.version++;
    row.lastHeartbeatAt = now;
    return CompletableFuture.completedFuture(true);
  }

  @Override
  public synchronized CompletableFuture<EphemeralNodesSnapshot> readEphemeralNodesSnapshot() {
    List<EphemeralNodeRecord> records = new ArrayList<>();
    for (NodeRow row : nodes.values()) {
      records.add(new EphemeralNodeRecord(row.nodeId, row.ownerEntityId, row.voting, row.version, row.lastHeartbeatAt));
    }
    return CompletableFuture.completedFuture(new EphemeralNodesSnapshot(records, new ArrayList<>(marks.values())));
  }

  @Override
  public synchronized CompletableFuture<Boolean> upsertMark(NodeMark mark) {
    // Like the foreign keys: a mark exists only while both its nodes do
    if (nodes.containsKey(mark.markedNodeId()) && nodes.containsKey(mark.markerNodeId())) {
      marks.put(markKey(mark.markedNodeId(), mark.markerNodeId()), mark);
      return CompletableFuture.completedFuture(true);
    } else {
      return CompletableFuture.completedFuture(false);
    }
  }

  @Override
  public CompletableFuture<Boolean> delete(DeleteRequest request, DeleteHook<Tx> hook) {
    String nodeId = request.node().nodeId();
    Map<String, String> entitiesBefore;
    synchronized (this) {
      NodeRow row = nodes.get(nodeId);
      long version = request.node().heartbeatVersion();
      if (row == null || row.version != version || deleting.contains(nodeId)) {
        return CompletableFuture.completedFuture(false);
      }
      long count =
          marks.values().stream()
              .filter(
                  m ->
                      m.markedNodeId().equals(nodeId)
                          && m.observedVersion() == version
                          && request.liveVoters().contains(m.markerNodeId()))
              .count();
      if (count < request.quorum()) {
        return CompletableFuture.completedFuture(false);
      }
      deleting.add(nodeId);
      entitiesBefore = new HashMap<>(entityStatus);
    }
    CompletableFuture<Void> result;
    try {
      result = hook.onDelete(new Tx(), request.deletedNode());
    } catch (RuntimeException e) {
      result = CompletableFuture.failedFuture(e);
    }
    return result.handle(
        (v, err) -> {
          synchronized (this) {
            deleting.remove(nodeId);
            if (err == null) {
              membershipVersion.merge(request.node().ownerEntityId(), 1L, Long::sum);
              removeNode(nodeId);
              return true;
            } else {
              rollbackEntities(entitiesBefore);
              throw err instanceof CompletionException ? (CompletionException) err : new CompletionException(err);
            }
          }
        });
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
    return nodes.containsKey(nodeId) ? "ACTIVE" : "DELETED";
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

  synchronized long membershipVersion(String entityId) {
    return membershipVersion.getOrDefault(entityId, 0L);
  }

  synchronized List<NodeMark> marks() {
    return new ArrayList<>(marks.values());
  }

  /** What a faulty or rogue voter might do: delete a node without a quorum. */
  synchronized void forceDelete(String nodeId) {
    removeNode(nodeId);
  }

  /** Deletes the node with its marks: marks on it, and marks by it as a voter. */
  private synchronized void removeNode(String nodeId) {
    marks.values().removeIf(m -> m.markedNodeId().equals(nodeId) || m.markerNodeId().equals(nodeId));
    nodes.remove(nodeId);
  }

  private synchronized void rollbackEntities(Map<String, String> entitiesBefore) {
    entityStatus.clear();
    entityStatus.putAll(entitiesBefore);
  }

  private static String markKey(String nodeId, String markerNodeId) {
    return nodeId + "\u0000" + markerNodeId;
  }
}
