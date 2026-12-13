package com.flower.ephemra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.engine.Flower;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The public facade on a real, multi-threaded Flower engine and real time, with the in-memory store. */
public class EphemraFlowerTest {
  private static final EphemraConfig FAST =
      EphemraConfig.builder()
          .heartbeatInterval(Duration.ofMillis(50))
          .expiryThreshold(Duration.ofSeconds(1))
          .tickInterval(Duration.ofMillis(50))
          .safetyMargin(Duration.ofMillis(300))
          .tombstoneGrace(Duration.ofMillis(300))
          .build();

  private Flower flower;

  @BeforeEach
  void setUp() {
    flower = new Flower(2);
    Ephemra.registerFlows(flower);
    flower.initialize();
  }

  @AfterEach
  void tearDown() {
    flower.shutdownScheduler();
  }

  @Test
  void closedHolderIsExpiredByTheOthers() throws Exception {
    InMemoryEphemraStore store = new InMemoryEphemraStore();
    List<ExpiredNode> expired = new CopyOnWriteArrayList<>();
    List<Ephemra> holders = new CopyOnWriteArrayList<>();
    for (String entityId : List.of("A", "B", "C")) {
      holders.add(
          Ephemra.withStore(flower, store, entityId)
              .config(FAST)
              .expiryHook(
                  (tx, node) -> {
                    expired.add(node);
                    return CompletableFuture.completedFuture(null);
                  })
              .start()
              .get(5, TimeUnit.SECONDS));
    }
    Ephemra c = holders.get(2);
    String cNode = c.createNode().get(5, TimeUnit.SECONDS);
    assertEquals("C", c.entityId());

    Thread.sleep(1500);
    assertEquals("ACTIVE", store.status(cNode));
    assertTrue(expired.isEmpty());

    c.close().get(5, TimeUnit.SECONDS);
    waitFor(() -> store.status(cNode).equals("DELETED"), Duration.ofSeconds(10));

    assertEquals(2, expired.size(), "C's application node and holder node, once each");
    assertTrue(expired.stream().allMatch(n -> n.ownerEntityId().equals("C")));
    for (String entityId : List.of("A", "B")) {
      assertFalse(store.nodeIdsOwnedBy(entityId).isEmpty());
      for (String nodeId : store.nodeIdsOwnedBy(entityId)) {
        assertEquals("ACTIVE", store.status(nodeId));
      }
    }
    for (Ephemra holder : holders) {
      holder.close().get(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void startFailsWhenTheHolderCantRegister() throws Exception {
    ConnectivityStore<InMemoryEphemraStore.Tx> down =
        new ConnectivityStore<>(new InMemoryEphemraStore());
    down.connected = false;
    CompletableFuture<Ephemra> started = Ephemra.withStore(flower, down, "A").config(FAST).start();
    waitFor(started::isDone, Duration.ofSeconds(5));
    assertTrue(started.isCompletedExceptionally());
  }

  public static void waitFor(BooleanSupplier condition, Duration timeout) throws InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) {
        throw new AssertionError("condition not met within " + timeout);
      }
      Thread.sleep(20);
    }
  }
}
