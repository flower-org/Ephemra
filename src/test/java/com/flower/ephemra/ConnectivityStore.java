package com.flower.ephemra;

import com.flower.ephemra.store.EphemeralNodeRecord;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.ExpireRequest;
import com.flower.ephemra.store.NodeMark;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Wraps a store so one process's database connection can be cut, made to hang, slowed down, and restored. */
final class ConnectivityStore<TX> implements EphemraStore<TX> {
  private final EphemraStore<TX> delegate;
  volatile boolean connected = true;
  /** Queries never complete, like a hung connection. */
  volatile boolean hang;
  /** Heartbeats are held until {@link #releaseHeartbeats()}, like a very slow connection. */
  volatile boolean holdHeartbeats;
  private final List<Runnable> heldHeartbeats = new ArrayList<>();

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
    return connected && !hang ? delegate.insertNode(nodeId, ownerEntityId, voting, now) : unavailable();
  }

  @Override
  public CompletableFuture<Boolean> heartbeat(String nodeId, Instant now) {
    if (holdHeartbeats) {
      CompletableFuture<Boolean> late = new CompletableFuture<>();
      synchronized (heldHeartbeats) {
        heldHeartbeats.add(
            () -> {
              CompletableFuture<Boolean> unused =
                  delegate
                      .heartbeat(nodeId, now)
                      .whenComplete(
                          (updated, error) -> {
                            if (error != null) {
                              late.completeExceptionally(error);
                            } else {
                              late.complete(updated);
                            }
                          });
            });
      }
      return late;
    }
    return connected && !hang ? delegate.heartbeat(nodeId, now) : unavailable();
  }

  /** Runs and completes the held heartbeats, late. */
  void releaseHeartbeats() {
    List<Runnable> held;
    synchronized (heldHeartbeats) {
      held = new ArrayList<>(heldHeartbeats);
      heldHeartbeats.clear();
    }
    held.forEach(Runnable::run);
  }

  @Override
  public CompletableFuture<List<EphemeralNodeRecord>> readEphemeralNodeRecords() {
    return connected && !hang ? delegate.readEphemeralNodeRecords() : unavailable();
  }

  @Override
  public CompletableFuture<List<NodeMark>> readMarks() {
    return connected && !hang ? delegate.readMarks() : unavailable();
  }

  @Override
  public CompletableFuture<Void> upsertMarks(List<NodeMark> marks) {
    return connected && !hang ? delegate.upsertMarks(marks) : unavailable();
  }

  @Override
  public CompletableFuture<Boolean> expire(ExpireRequest request, ExpiryHook<TX> hook) {
    return connected && !hang ? delegate.expire(request, hook) : unavailable();
  }

  @Override
  public CompletableFuture<Integer> deleteExpired(Instant expiredBefore, int limit, DeleteHook<TX> hook) {
    return connected && !hang ? delegate.deleteExpired(expiredBefore, limit, hook) : unavailable();
  }

  @Override
  public CompletableFuture<Integer> deleteStaleMarks() {
    return connected && !hang ? delegate.deleteStaleMarks() : unavailable();
  }

  @Override
  public CompletableFuture<Void> runLossHook(LostNode node, LossHook<TX> hook) {
    return connected && !hang ? delegate.runLossHook(node, hook) : unavailable();
  }
}
