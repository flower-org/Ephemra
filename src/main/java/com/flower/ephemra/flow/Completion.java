package com.flower.ephemra.flow;

/**
 * When a database operation completed, on the node's monotonic clock: recorded before its future completes, so it's
 * known to whoever sees the future done, however late that is. Recorded only for an observer; see
 * {@link NodeRuntime#timed}.
 */
final class Completion {
  /** Never recorded: the node isn't observing, or nothing was issued. */
  static final Completion UNOBSERVED = new Completion();

  private volatile boolean completed;
  private volatile long completedNanos;

  void record(long nanos) {
    completedNanos = nanos;
    completed = true;
  }

  /** When the operation completed, or {@code otherwise} if that wasn't recorded. */
  long nanosOr(long otherwise) {
    return completed ? completedNanos : otherwise;
  }
}
