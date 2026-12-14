package com.flower.ephemra.flow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** An instance's local validity: renewed by heartbeats, and final once expired. */
public class EphemeralNodeInstanceTest {
  private static final long S = 1_000_000_000L;
  /** N - safetyMargin with the defaults. */
  private static final long LOSS_TIMEOUT = 7 * S;

  private final EphemeralNodeInstance instance = new EphemeralNodeInstance("a");

  @Test
  void aHeartbeatRenewsTheDeadlineFromItsSendTime() {
    instance.start(0);
    assertEquals(4 * S, instance.remainingNanos(3 * S, LOSS_TIMEOUT));

    assertTrue(instance.renew(3 * S, 4 * S, LOSS_TIMEOUT));
    assertEquals(S, instance.remainingNanos(9 * S, LOSS_TIMEOUT));
    assertEquals(0, instance.remainingNanos(10 * S, LOSS_TIMEOUT));
  }

  @Test
  void aSuccessHandledPastTheDeadlineDoesntRenewIt() {
    instance.start(0);
    // Sent at 3 s, so it would move the deadline to 10 s, but it's handled at 8 s, past the deadline at 7 s
    assertFalse(instance.renew(3 * S, 8 * S, LOSS_TIMEOUT));
    assertEquals(0, instance.remainingNanos(8 * S, LOSS_TIMEOUT));
  }

  @Test
  void expiryIsFinal() {
    instance.start(0);
    // Someone sees the deadline passed at 7.5 s ...
    assertEquals(0, instance.remainingNanos(7_500_000_000L, LOSS_TIMEOUT));
    // ... so a renewal racing with it, whose time was sampled a moment earlier, doesn't make it valid again
    assertFalse(instance.renew(3 * S, 6_900_000_000L, LOSS_TIMEOUT));
    assertEquals(0, instance.remainingNanos(6_900_000_000L, LOSS_TIMEOUT));
  }
}
