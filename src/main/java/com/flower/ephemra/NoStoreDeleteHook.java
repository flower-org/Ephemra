package com.flower.ephemra;

import java.util.concurrent.CompletableFuture;

/** {@link StoreDeleteHook#none()}: one instance, so a voting node can tell it was left out. */
final class NoStoreDeleteHook implements StoreDeleteHook<Object> {
  static final NoStoreDeleteHook INSTANCE = new NoStoreDeleteHook();

  private NoStoreDeleteHook() {}

  @Override
  public CompletableFuture<Void> onDelete(Object tx, DeletedNode node) {
    return CompletableFuture.completedFuture(null);
  }
}
