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

/** Wraps a store so one process's database connection can be cut, made to hang, slowed down, and restored. */
final class ConnectivityStore<TX> implements EphemraStore<TX> {
  private final EphemraStore<TX> delegate;
  volatile boolean connected = true;
  /** Queries never complete, like a hung connection. */
  volatile boolean hang;
  /** A bug: heartbeats, or snapshot reads, throw instead of returning a failed future. */
  volatile boolean heartbeatsThrow;
  volatile boolean readsThrow;
  /** How many of the next snapshot reads never complete, like a connection that got stuck. */
  final AtomicInteger readsToHang = new AtomicInteger();
  /** How many of the next mark writes fail. */
  final AtomicInteger marksToFail = new AtomicInteger();
  /** How many of the next heartbeats never complete, like a connection that got stuck. */
  final AtomicInteger heartbeatsToHang = new AtomicInteger();
  /** Heartbeats are held until {@link #releaseHeld()}, like a very slow connection. */
  volatile boolean holdHeartbeats;
  /** Inserts are held until {@link #releaseHeld()}, like a very slow connection. */
  volatile boolean holdInserts;
  private final List<Runnable> held = new ArrayList<>();

  ConnectivityStore(EphemraStore<TX> delegate) {
    this.delegate = delegate;
  }

  private <T> CompletableFuture<T> unavailable() {
    if (hang) {
      return new CompletableFuture<>();
    }
    return CompletableFuture.failedFuture(new IllegalStateException("database unreachable"));
  }

  @Override
  public CompletableFuture<Void> ensureEntity(String entityId) {
    return connected && !hang ? delegate.ensureEntity(entityId) : unavailable();
  }

  @Override
  public CompletableFuture<Void> insertNode(String nodeId, String ownerEntityId, boolean voting, Instant now) {
    if (holdInserts) {
      return held(() -> delegate.insertNode(nodeId, ownerEntityId, voting, now));
    }
    return connected && !hang ? delegate.insertNode(nodeId, ownerEntityId, voting, now) : unavailable();
  }

  @Override
  public CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
    if (heartbeatsThrow) {
      throw new IllegalStateException("store bug");
    }
    if (heartbeatsToHang.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
      return new CompletableFuture<>();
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
    if (readsToHang.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
      return new CompletableFuture<>();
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
  public CompletableFuture<Boolean> delete(DeleteRequest request, DeleteHook<TX> hook) {
    return connected && !hang ? delegate.delete(request, hook) : unavailable();
  }

  @Override
  public CompletableFuture<Void> runLossHook(LostNode node, LossHook<TX> hook) {
    return connected && !hang ? delegate.runLossHook(node, hook) : unavailable();
  }
}
