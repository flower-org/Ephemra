package com.flower.ephemra.flow;

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nullable;

/** A thread-safe view of a holder's state, published by {@link ExpirySweepFlow}. */
public final class HolderStatus {
  /** Completes once the first holder registration succeeds, or exceptionally if it fails. */
  final CompletableFuture<Void> started = new CompletableFuture<>();

  public CompletableFuture<Void> started() {
    return started;
  }

  @Nullable private volatile String holderNodeId;
  private volatile Set<String> lastLiveHolders = Set.of();

  /** Whether this holder currently marks and expires, i.e. holds a registered holder node. */
  public boolean isParticipating() {
    return holderNodeId != null;
  }

  @Nullable
  public String holderNodeId() {
    return holderNodeId;
  }

  /** Live holders as seen by the last completed tick, including this holder. */
  public Set<String> lastLiveHolders() {
    return lastLiveHolders;
  }

  void registered(String nodeId) {
    holderNodeId = nodeId;
  }

  void unregistered() {
    holderNodeId = null;
    lastLiveHolders = Set.of();
  }

  void liveHolders(Set<String> holders) {
    lastLiveHolders = Set.copyOf(holders);
  }
}
