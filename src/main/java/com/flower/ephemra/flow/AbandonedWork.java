package com.flower.ephemra.flow;

import com.flower.ephemra.AbandonedOperations;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * One category of abandoned database operations: issues new ones only while fewer than the limit are outstanding.
 * Thread-safe: abandoned operations complete on any thread.
 */
final class AbandonedWork {
  private final int limit;
  private final AtomicInteger outstanding = new AtomicInteger();
  private final AtomicLong abandoned = new AtomicLong();
  private final AtomicLong withheld = new AtomicLong();

  AbandonedWork(int limit) {
    this.limit = limit;
  }

  /**
   * Issues the operation, unless {@code limit} abandoned operations are still outstanding; then returns a future
   * failed with a {@link WithheldException}, a {@link RejectedExecutionException}, without issuing it.
   */
  <T> CompletableFuture<T> issue(String what, Supplier<CompletableFuture<T>> operation) {
    int stillRunning = outstanding.get();
    if (stillRunning >= limit) {
      withheld.incrementAndGet();
      return CompletableFuture.failedFuture(
          new WithheldException(
              what + " not sent: " + stillRunning + " abandoned database operations still outstanding", stillRunning));
    }
    return operation.get();
  }

  /** {@code operation} is no longer awaited; it's outstanding until it completes. */
  void abandon(CompletableFuture<?> operation) {
    if (operation.isDone()) {
      return;
    }
    abandoned.incrementAndGet();
    outstanding.incrementAndGet();
    CompletableFuture<?> unused = operation.whenComplete((result, error) -> outstanding.decrementAndGet());
  }

  AbandonedOperations snapshot() {
    return new AbandonedOperations(outstanding.get(), abandoned.get(), withheld.get());
  }
}
