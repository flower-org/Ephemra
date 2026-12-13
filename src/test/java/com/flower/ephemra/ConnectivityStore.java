package com.flower.ephemra;

import com.flower.ephemra.store.ActiveNode;
import com.flower.ephemra.store.EphemraStore;
import com.flower.ephemra.store.ExpireRequest;
import com.flower.ephemra.store.NodeMark;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Wraps a store so one process's database connection can be cut, made to hang, and restored. */
final class ConnectivityStore<TX> implements EphemraStore<TX> {
  private final EphemraStore<TX> delegate;
  volatile boolean connected = true;
  /** Queries never complete, like a hung connection. */
  volatile boolean hang;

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
    return connected && !hang ? delegate.heartbeat(nodeId, now) : unavailable();
  }

  @Override
  public CompletableFuture<List<ActiveNode>> readActiveNodes() {
    return connected && !hang ? delegate.readActiveNodes() : unavailable();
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
  public CompletableFuture<Integer> deleteExpired(Instant expiredBefore, int limit) {
    return connected && !hang ? delegate.deleteExpired(expiredBefore, limit) : unavailable();
  }

  @Override
  public CompletableFuture<Integer> deleteStaleMarks() {
    return connected && !hang ? delegate.deleteStaleMarks() : unavailable();
  }
}
