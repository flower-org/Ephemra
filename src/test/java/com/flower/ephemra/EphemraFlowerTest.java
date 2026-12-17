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
  void closedNodesAreDeletedByTheVoters() throws Exception {
    InMemoryEphemraStore store = new InMemoryEphemraStore();
    List<DeletedNode> deleted = new CopyOnWriteArrayList<>();
    List<EphemeralNode> voters = new CopyOnWriteArrayList<>();
    for (String entityId : List.of("A", "B", "C")) {
      EphemeralNode voter =
          Ephemra.node(flower, store, entityId)
              .voting(true)
              .config(FAST)
              .storeDeleteHook(
                  (tx, node) -> {
                    deleted.add(node);
                    return CompletableFuture.completedFuture(null);
                  })
              .start();
      voter.established().get(5, TimeUnit.SECONDS);
      voters.add(voter);
    }
    EphemeralNode cVoter = voters.get(2);
    String cVoterId = cVoter.currentNodeId();
    EphemeralNode cNode = Ephemra.node(flower, store, "C").config(FAST).start();
    String cNodeId = cNode.established().get(5, TimeUnit.SECONDS);
    assertEquals("C", cNode.ownerEntityId());
    assertFalse(cNode.voting());

    Thread.sleep(1500);
    assertEquals("ACTIVE", store.status(cNodeId));
    assertTrue(deleted.isEmpty());

    cNode.close().get(5, TimeUnit.SECONDS);
    cVoter.close().get(5, TimeUnit.SECONDS);
    waitFor(() -> store.status(cNodeId).equals("DELETED"), Duration.ofSeconds(10));
    waitFor(() -> store.status(cVoterId).equals("DELETED"), Duration.ofSeconds(10));

    assertEquals(2, deleted.size(), "each of C's nodes, once");
    assertTrue(deleted.stream().allMatch(n -> n.ownerEntityId().equals("C")));
    for (String entityId : List.of("A", "B")) {
      assertFalse(store.nodeIdsOwnedBy(entityId).isEmpty());
      for (String nodeId : store.nodeIdsOwnedBy(entityId)) {
        assertEquals("ACTIVE", store.status(nodeId));
      }
    }
    for (EphemeralNode voter : voters.subList(0, 2)) {
      voter.close().get(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void startKeepsRetryingUntilTheDatabaseIsReachable() throws Exception {
    ConnectivityStore<InMemoryEphemraStore.Tx> connection =
        new ConnectivityStore<>(new InMemoryEphemraStore());
    connection.connected = false;
    EphemeralNode node = Ephemra.node(flower, connection, "A").voting(true).config(FAST).start();
    Thread.sleep(500);
    assertFalse(node.established().isDone());

    connection.connected = true;
    node.established().get(5, TimeUnit.SECONDS);
    node.close().get(5, TimeUnit.SECONDS);
  }

  @Test
  void aVotingNodeClosedRightAfterStartClosesCleanly() throws Exception {
    EphemeralNode voter = Ephemra.node(flower, new InMemoryEphemraStore(), "V").voting(true).config(FAST).start();
    voter.close().get(5, TimeUnit.SECONDS);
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
