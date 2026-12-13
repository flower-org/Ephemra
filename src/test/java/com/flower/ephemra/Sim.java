package com.flower.ephemra;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Simulated time shared by several Flower engines. Each engine runs on its own {@link SimScheduler}, which can
 * be paused to model a crashed or frozen process: its tasks don't run until it's resumed, then run late.
 * Everything runs on the test thread, in due-time order, inside {@link #advance}.
 */
final class Sim {
  static final Instant EPOCH = Instant.parse("2026-01-01T00:00:00Z");
  private static final Comparator<Task> ORDER =
      Comparator.<Task>comparingLong(t -> t.dueNanos).thenComparingLong(t -> t.seq);

  private long nowNanos;
  private long nextSeq;
  private final List<SimScheduler> schedulers = new ArrayList<>();
  private final List<Throwable> taskFailures = new ArrayList<>();

  long nanoTime() {
    return nowNanos;
  }

  Instant realNow() {
    return EPOCH.plusNanos(nowNanos);
  }

  /** A wall clock running {@code skew} ahead of real time. */
  Clock clock(Duration skew) {
    return new Clock() {
      @Override
      public ZoneId getZone() {
        return ZoneOffset.UTC;
      }

      @Override
      public Clock withZone(ZoneId zone) {
        return this;
      }

      @Override
      public Instant instant() {
        return realNow().plus(skew);
      }
    };
  }

  SimScheduler newScheduler() {
    SimScheduler scheduler = new SimScheduler();
    schedulers.add(scheduler);
    return scheduler;
  }

  /** Runs everything that's due now, without advancing time. */
  void runReady() {
    advance(Duration.ZERO);
  }

  /** Advances time, running due tasks of non-paused schedulers in order. */
  void advance(Duration duration) {
    long target = nowNanos + duration.toNanos();
    while (true) {
      SimScheduler owner = null;
      Task next = null;
      for (SimScheduler scheduler : schedulers) {
        Task task = scheduler.paused ? null : scheduler.queue.peek();
        if (task != null && task.dueNanos <= target && (next == null || ORDER.compare(task, next) < 0)) {
          next = task;
          owner = scheduler;
        }
      }
      if (next == null) {
        break;
      }
      owner.queue.poll();
      nowNanos = Math.max(nowNanos, next.dueNanos);
      next.run();
    }
    nowNanos = target;
    if (!taskFailures.isEmpty()) {
      throw new AssertionError("a scheduled task failed", taskFailures.get(0));
    }
  }

  private final class Task implements ScheduledFuture<Object>, Runnable {
    final long dueNanos;
    final long seq;
    private final Callable<?> action;
    private final CompletableFuture<Object> result = new CompletableFuture<>();
    private final SimScheduler scheduler;

    Task(SimScheduler scheduler, long dueNanos, Callable<?> action) {
      this.scheduler = scheduler;
      this.dueNanos = dueNanos;
      this.seq = nextSeq++;
      this.action = action;
    }

    @Override
    public void run() {
      if (result.isDone()) {
        return;
      }
      try {
        result.complete(action.call());
      } catch (Throwable e) {
        result.completeExceptionally(e);
        taskFailures.add(e);
      }
    }

    @Override
    public long getDelay(TimeUnit unit) {
      return unit.convert(dueNanos - nowNanos, TimeUnit.NANOSECONDS);
    }

    @Override
    public int compareTo(Delayed other) {
      return Long.compare(getDelay(TimeUnit.NANOSECONDS), other.getDelay(TimeUnit.NANOSECONDS));
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      scheduler.queue.remove(this);
      return result.cancel(mayInterruptIfRunning);
    }

    @Override
    public boolean isCancelled() {
      return result.isCancelled();
    }

    @Override
    public boolean isDone() {
      return result.isDone();
    }

    @Override
    public Object get() throws InterruptedException, ExecutionException {
      return result.get();
    }

    @Override
    public Object get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException {
      return result.getNow(null);
    }
  }

  final class SimScheduler extends AbstractExecutorService implements ScheduledExecutorService {
    private final PriorityQueue<Task> queue = new PriorityQueue<>(ORDER);
    boolean paused;
    private boolean shutdown;

    int pendingTasks() {
      return queue.size();
    }

    private Task enqueue(long delayNanos, Callable<?> action) {
      Task task = new Task(this, nowNanos + Math.max(0, delayNanos), action);
      queue.add(task);
      return task;
    }

    @Override
    public void execute(Runnable command) {
      Task unused = enqueue(0, () -> {
        command.run();
        return null;
      });
    }

    @Override
    public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
      return enqueue(unit.toNanos(delay), () -> {
        command.run();
        return null;
      });
    }

    @Override
    @SuppressWarnings("unchecked")
    public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
      return (ScheduledFuture<V>) (ScheduledFuture<?>) enqueue(unit.toNanos(delay), callable);
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(
        Runnable command, long initialDelay, long period, TimeUnit unit) {
      throw new UnsupportedOperationException();
    }

    @Override
    public ScheduledFuture<?> scheduleWithFixedDelay(
        Runnable command, long initialDelay, long delay, TimeUnit unit) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void shutdown() {
      shutdown = true;
    }

    @Override
    public List<Runnable> shutdownNow() {
      shutdown = true;
      List<Runnable> dropped = new ArrayList<>(queue);
      queue.clear();
      return dropped;
    }

    @Override
    public boolean isShutdown() {
      return shutdown;
    }

    @Override
    public boolean isTerminated() {
      return shutdown && queue.isEmpty();
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) {
      return isTerminated();
    }
  }
}
