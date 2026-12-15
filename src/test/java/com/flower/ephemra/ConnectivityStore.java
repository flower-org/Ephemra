package com.flower.ephemra;

import com.flower.ephemra.store.DeleteRequest;
import com.flower.ephemra.store.EphemeralNodesSnapshot;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.NodeMark;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/** Wraps a store so one process's database connection can be cut, made to hang, slowed down, and restored. */
final class ConnectivityStore<TX> implements EphemraStore<TX> {
  private final EphemraStore<TX> delegate;
  volatile boolean connected = true;
  /** Queries never complete, like a hung connection. */
  volatile boolean hang;
  /** A bug: heartbeats, or snapshot reads, throw instead of returning a failed future. */
  volatile boolean heartbeatsThrow;
  volatile boolean readsThrow;
  /** Snapshot reads fail at once, e.g. on a permissions or query error, while other queries go through. */
  volatile boolean readsFail;
  /** How many of the next snapshot reads never complete, like a connection that got stuck. */
  final AtomicInteger readsToHang = new AtomicInteger();
  /** How many of the next mark writes fail. */
  final AtomicInteger marksToFail = new AtomicInteger();
  /** How many of the next heartbeats never complete, like a connection that got stuck. */
  final AtomicInteger heartbeatsToHang = new AtomicInteger();
  /** Heartbeats are held until {@link #releaseHeld()}, like a very slow connection. */
  volatile boolean holdHeartbeats;
  /**
   * Snapshot reads return this, read once by {@link #freezeReads()}, like reads from a Galera member that stopped
   * applying the others' writes. Writes still go to the store, as Galera certifies them cluster-wide.
   */
  @Nullable private volatile EphemeralNodesSnapshot frozenSnapshot;
  /** Inserts are held until {@link #releaseHeld()}, like a very slow connection. */
  volatile boolean holdInserts;
  private final List<Runnable> held = new ArrayList<>();
  /** Queries that never complete, until {@link #closeIdleConnections()}. */
  private final List<CompletableFuture<?>> hung = new ArrayList<>();
  /** Queries sent to the database, hung or not. */
  final AtomicInteger insertsSent = new AtomicInteger();
  final AtomicInteger heartbeatsSent = new AtomicInteger();
  final AtomicInteger readsSent = new AtomicInteger();
  final AtomicInteger deletesSent = new AtomicInteger();

  ConnectivityStore(EphemraStore<TX> delegate) {
    this.delegate = delegate;
  }

  private <T> CompletableFuture<T> unavailable() {
    if (hang) {
      return hung();
    }
    return CompletableFuture.failedFuture(new IllegalStateException("database unreachable"));
  }

  /** A query stuck on a dead connection: it completes only when the connection's idle timeout closes it. */
  private <T> CompletableFuture<T> hung() {
    CompletableFuture<T> query = new CompletableFuture<>();
    synchronized (hung) {
      hung.add(query);
    }
    return query;
  }

  /** The connections' idle timeout: closes the stuck connections, failing their queries. */
  void closeIdleConnections() {
    List<CompletableFuture<?>> queries;
    synchronized (hung) {
      queries = new ArrayList<>(hung);
      hung.clear();
    }
    queries.forEach(query -> query.completeExceptionally(new IllegalStateException("connection idle timeout")));
  }

  @Override
  public CompletableFuture<Void> insertNode(InsertedNode node, Instant now, StoreInsertHook<TX> hook) {
    insertsSent.incrementAndGet();
    if (holdInserts) {
      return held(() -> delegate.insertNode(node, now, hook));
    }
    return connected && !hang ? delegate.insertNode(node, now, hook) : unavailable();
  }

  @Override
  public CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
    if (heartbeatsThrow) {
      throw new IllegalStateException("store bug");
    }
    heartbeatsSent.incrementAndGet();
    if (heartbeatsToHang.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
      return hung();
    }
    if (holdHeartbeats) {
      return held(() -> delegate.heartbeat(nodeId, now));
    }
    return connected && !hang ? delegate.heartbeat(nodeId, now) : unavailable();
  }

  /** A query run only on {@link #releaseHeld()}, and completed late. */
  private <T> CompletableFuture<T> held(Supplier<CompletableFuture<T>> query) {
    CompletableFuture<T> late = new CompletableFuture<>();
    synchronized (held) {
      held.add(
          () -> {
            CompletableFuture<T> unused =
                query
                    .get()
                    .whenComplete(
                        (result, error) -> {
                          if (error != null) {
                            late.completeExceptionally(error);
                          } else {
                            late.complete(result);
                          }
                        });
          });
    }
    return late;
  }

  /** From now on, snapshot reads return the store's current snapshot, however the store changes. */
  void freezeReads() {
    frozenSnapshot = delegate.readEphemeralNodesSnapshot().join();
  }

  /** Snapshot reads see the store again, like a member that caught up. */
  void thawReads() {
    frozenSnapshot = null;
  }

  /** Runs and completes the held queries, late. */
  void releaseHeld() {
    List<Runnable> queries;
    synchronized (held) {
      queries = new ArrayList<>(held);
      held.clear();
    }
    queries.forEach(Runnable::run);
  }

  @Override
  public CompletableFuture<EphemeralNodesSnapshot> readEphemeralNodesSnapshot() {
    if (readsThrow) {
      throw new IllegalStateException("store bug");
    }
    readsSent.incrementAndGet();
    if (readsFail) {
      return CompletableFuture.failedFuture(new IllegalStateException("snapshot read failed"));
    }
    if (readsToHang.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
      return hung();
    }
    EphemeralNodesSnapshot frozen = frozenSnapshot;
    if (frozen != null && connected && !hang) {
      return CompletableFuture.completedFuture(frozen);
    }
    return connected && !hang ? delegate.readEphemeralNodesSnapshot() : unavailable();
  }

  @Override
  public CompletableFuture<Boolean> upsertMark(NodeMark mark) {
    if (marksToFail.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
      return CompletableFuture.failedFuture(new IllegalStateException("mark write failed"));
    }
    return connected && !hang ? delegate.upsertMark(mark) : unavailable();
  }

  @Override
  public CompletableFuture<Boolean> delete(DeleteRequest request, StoreDeleteHook<TX> hook) {
    deletesSent.incrementAndGet();
    return connected && !hang ? delegate.delete(request, hook) : unavailable();
  }

  @Override
  public CompletableFuture<Void> runLossHook(LostNode node, StoreLossHook<TX> hook) {
    return connected && !hang ? delegate.runLossHook(node, hook) : unavailable();
  }
}
