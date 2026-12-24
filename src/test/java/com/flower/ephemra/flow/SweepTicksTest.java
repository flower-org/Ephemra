package com.flower.ephemra.flow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.flower.ephemra.SweepHealth;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;

public class SweepTicksTest {
  /** EPH-20: a tick that completes while a health read is paused after sampling the clock. */
  @Test
  void healthReadPausedAfterSamplingNeverReportsANegativeAge() throws InterruptedException {
    AtomicLong clock = new AtomicLong(100);
    SweepTicks ticks = new SweepTicks("A", 0, Duration.ofSeconds(60).toNanos());
    Thread sweep =
        new Thread(
            () -> {
              long now = clock.addAndGet(100);
              ticks.tickStarted("v", now);
              ticks.snapshotRead(now, true);
              ticks.tickEnded(now, false);
            });

    SweepHealth health =
        ticks.snapshot(
            () -> {
              long sampled = clock.get();
              // Paused after sampling: the sweep records a later tick, or waits for the read's lock
              sweep.start();
              awaitDoneOrBlocked(sweep);
              return sampled;
            },
            true);
    sweep.join(TimeUnit.SECONDS.toMillis(10));
    assertFalse(sweep.isAlive(), "the sweep didn't record its tick");

    assertFalse(health.sinceLastSnapshot().isNegative(), "since last snapshot: " + health.sinceLastSnapshot());
    assertFalse(health.sinceLastCompletedTick().isNegative(), "since last tick: " + health.sinceLastCompletedTick());
    // The tick recorded after the read is seen by the next one
    SweepHealth next = ticks.snapshot(clock::get, true);
    assertEquals(Duration.ZERO, next.sinceLastCompletedTick());
  }

  private static void awaitDoneOrBlocked(Thread thread) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (thread.isAlive() && thread.getState() != Thread.State.BLOCKED) {
      if (System.nanoTime() - deadline > 0) {
        throw new AssertionError("The sweep neither recorded its tick nor waited for the lock: " + thread.getState());
      }
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
    }
  }
}
