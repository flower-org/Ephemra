package com.flower.ephemra.flow;

import com.flower.ephemra.AbandonedOperations;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A node's running loss hook transactions, at most {@code limit} at a time (EPH-34). A slot is reserved before a
 * transaction starts, and released only when it settles, so the bound holds whatever order the wrap-up's timeouts
 * fire in. Thread-safe: transactions settle on any thread.
 */
final class LossHookWork {
  private final int limit;
  private final AtomicInteger running = new AtomicInteger();
  private final AtomicLong abandoned = new AtomicLong();
  private final AtomicLong withheld = new AtomicLong();

  LossHookWork(int limit) {
    this.limit = limit;
  }

  /** Reserves a slot for a transaction; false, counted as withheld, if all {@code limit} are taken. */
  boolean tryReserve() {
    while (true) {
      int now = running.get();
      if (now >= limit) {
        withheld.incrementAndGet();
        return false;
      }
      if (running.compareAndSet(now, now + 1)) {
        return true;
      }
    }
  }

  /** The reserved transaction settled. */
  void release() {
    running.decrementAndGet();
  }

  /**
   * The wrap-up stopped waiting for {@code transaction}, if it's still running; only counted, the slot stays taken
   * until it settles.
   */
  void abandoned(CompletableFuture<?> transaction) {
    if (!transaction.isDone()) {
      abandoned.incrementAndGet();
    }
  }

  /** {@code outstanding}: transactions still running, abandoned or not. */
  AbandonedOperations snapshot() {
    return new AbandonedOperations(running.get(), abandoned.get(), withheld.get());
  }
}
