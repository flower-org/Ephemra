package com.flower.ephemra;

import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.NodeMark;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import javax.annotation.Nullable;

/**
 * In-memory {@link EphemraStore} with the same conditional and transactional semantics as
 * {@link com.flower.ephemra.mysql.MySqlEphemraStore}, except that commit failures are not modeled (see {@link Tx}).
 * Thread-safe so nodes on different Flower engines can share it.
 */
final class InMemoryEphemraStore implements EphemraStore<InMemoryEphemraStore.Tx> {
  static final class NodeRow {
    final String nodeId;
    final String ownerEntityId;
    final boolean voting;
    @Nullable final EphemraConfig config;
    long version;
    Instant lastHeartbeatAt;

    NodeRow(
        String nodeId, String ownerEntityId, boolean voting, @Nullable EphemraConfig config, Instant lastHeartbeatAt) {
      this.nodeId = nodeId;
      this.ownerEntityId = ownerEntityId;
      this.voting = voting;
      this.config = config;
      this.lastHeartbeatAt = lastHeartbeatAt;
    }
  }

  /**
   * What hooks write the application's state through. Like a database transaction, its writes take effect with the
   * node change if the hook succeeds, and not at all otherwise. The store keeps no application state itself, entities
   * included.
   *
   * <p>Commit failures are not modeled: staged writes run after the node change, one by one, with nothing to roll
   * back to. So they must not throw, e.g. plain map updates; a hook's checks that can fail belong in the hook itself,
   * before it returns. A simulation that needs commit failures needs transactional state instead.
   */
  static final class Tx {
    private final List<Runnable> writes = new ArrayList<>();

    /** Applies {@code write} when the transaction commits; it must not throw (see {@link Tx}). */
    synchronized void write(Runnable write) {
      writes.add(write);
    }

    private synchronized void commit() {
      writes.forEach(Runnable::run);
      writes.clear();
    }
  }

  private final Map<String, NodeRow> nodes = new LinkedHashMap<>();
  private final Map<String, NodeMark> marks = new LinkedHashMap<>();
  /** Nodes whose delete transaction is running, like rows locked by {@code SELECT ... FOR UPDATE}. */
  private final Set<String> deleting = new HashSet<>();

  // ---------------------------------------------------------------- EphemraStore

  @Override
  public CompletableFuture<Void> insertNode(InsertedNode node, Instant now, StoreInsertHook<Tx> hook) {
    synchronized (this) {
      if (nodes.containsKey(node.nodeId())) {
        return CompletableFuture.failedFuture(new IllegalStateException("duplicate node " + node.nodeId()));
      }
    }
    Tx tx = new Tx();
    CompletableFuture<Void> result;
    try {
      result = hook.onInsert(tx, node);
    } catch (RuntimeException e) {
      result = CompletableFuture.failedFuture(e);
    }
    return result.handle(
        (v, err) -> {
          synchronized (this) {
            if (err == null) {
              nodes.put(
                  node.nodeId(),
                  new NodeRow(node.nodeId(), node.ownerEntityId(), node.voting(), node.config(), now));
              tx.commit();
              return null;
            } else {
              throw err instanceof CompletionException ? (CompletionException) err : new CompletionException(err);
            }
          }
        });
  }

  /** Inserts a node with the default config, without a hook. */
  CompletableFuture<Void> insertNode(String nodeId, String ownerEntityId, boolean voting, Instant now) {
    return insertNode(nodeId, ownerEntityId, voting, EphemraConfig.DEFAULTS, now);
  }

  /** Inserts a node without a hook; {@code config} null stores none, as writers before EPH-12 did. */
  CompletableFuture<Void> insertNode(
      String nodeId, String ownerEntityId, boolean voting, @Nullable EphemraConfig config, Instant now) {
    synchronized (this) {
      if (config == null) {
        nodes.put(nodeId, new NodeRow(nodeId, ownerEntityId, voting, null, now));
        return CompletableFuture.completedFuture(null);
      }
    }
    return insertNode(new InsertedNode(nodeId, ownerEntityId, voting, config), now, StoreInsertHook.none());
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
      records.add(
          new EphemeralNodeRecord(
              row.nodeId, row.ownerEntityId, row.voting, row.version, row.lastHeartbeatAt, row.config));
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
  public CompletableFuture<Boolean> delete(DeleteRequest request, StoreDeleteHook<Tx> hook) {
    String nodeId = request.node().nodeId();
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
    }
    Tx tx = new Tx();
    CompletableFuture<Void> result;
    try {
      result = hook.onDelete(tx, request.deletedNode());
    } catch (RuntimeException e) {
      result = CompletableFuture.failedFuture(e);
    }
    return result.handle(
        (v, err) -> {
          synchronized (this) {
            deleting.remove(nodeId);
            if (err == null) {
              removeNode(nodeId);
              tx.commit();
              return true;
            } else {
              throw err instanceof CompletionException ? (CompletionException) err : new CompletionException(err);
            }
          }
        });
  }

  @Override
  public CompletableFuture<Void> runLossHook(LostNode node, StoreLossHook<Tx> hook) {
    Tx tx = new Tx();
    CompletableFuture<Void> result;
    try {
      result = hook.onLost(tx, node);
    } catch (RuntimeException e) {
      result = CompletableFuture.failedFuture(e);
    }
    return result.handle(
        (v, err) -> {
          if (err == null) {
            synchronized (this) {
              tx.commit();
            }
            return null;
          } else {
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

  private static String markKey(String nodeId, String markerNodeId) {
    return nodeId + "\u0000" + markerNodeId;
  }
}
