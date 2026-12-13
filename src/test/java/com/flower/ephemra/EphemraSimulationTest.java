package com.flower.ephemra;

import com.flower.ephemra.store.NodeMark;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.engine.Flower;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Protocol scenarios from docs/design.md#failure-scenarios: several holders, each on its own Flower engine,
 * sharing an in-memory store and simulated time.
 */
public class EphemraSimulationTest {
  private static final EphemraConfig CONFIG =
      EphemraConfig.builder()
          .heartbeatInterval(Duration.ofSeconds(1))
          .expiryThreshold(Duration.ofSeconds(5))
          .tickInterval(Duration.ofMillis(500))
          .safetyMargin(Duration.ofSeconds(1))
          .timestampTolerance(Duration.ofSeconds(30))
          .tombstoneGrace(Duration.ofSeconds(10))
          .build();

  private final Sim sim = new Sim();
  private final InMemoryEphemraStore store = new InMemoryEphemraStore();
  private final List<Anomaly> anomalies = new ArrayList<>();
  private final List<ExpiredNode> expired = new ArrayList<>();
  private final List<String> sessionLosses = new ArrayList<>();
  private final List<Flower> engines = new ArrayList<>();
  private ExpiryHook<InMemoryEphemraStore.Tx> hook =
      (tx, node) -> {
        expired.add(node);
        tx.setEntityStatus(node.ownerEntityId(), "OFFLINE");
        return CompletableFuture.completedFuture(null);
      };

  @AfterEach
  void tearDown() {
    engines.forEach(Flower::shutdownScheduler);
  }

  private final class TestHolder {
    final Ephemra ephemra;
    final Sim.SimScheduler scheduler;
    final ConnectivityStore<InMemoryEphemraStore.Tx> connection;

    TestHolder(String entityId, Duration clockSkew, EphemraConfig config) {
      scheduler = sim.newScheduler();
      Flower flower = new Flower(scheduler);
      engines.add(flower);
      Ephemra.registerFlows(flower);
      flower.initialize();
      connection = new ConnectivityStore<>(store);
      CompletableFuture<Ephemra> started =
          Ephemra.withStore(flower, connection, entityId)
              .config(config)
              .clock(sim.clock(clockSkew))
              .nanoTime(sim::nanoTime)
              .expiryHook((tx, node) -> hook.onExpired(tx, node))
              .onSessionLoss(nodeId -> sessionLosses.add(entityId + ":" + nodeId))
              .onAnomaly(anomalies::add)
              .start();
      sim.runReady();
      assertTrue(started.isDone() && !started.isCompletedExceptionally(), entityId + " didn't start");
      ephemra = started.join();
    }

    String createNode() {
      CompletableFuture<String> nodeId = ephemra.createNode();
      sim.runReady();
      assertTrue(nodeId.isDone() && !nodeId.isCompletedExceptionally());
      return nodeId.join();
    }

    String holderNodeId() {
      String id = ephemra.holderNodeId();
      assertNotNull(id);
      return id;
    }

    Set<String> lastLiveHolders() {
      return ephemra.lastLiveHolders();
    }

    /** Process death: nothing of this holder runs any more. */
    void crash() {
      scheduler.paused = true;
    }
  }

  private TestHolder holder(String entityId) {
    return new TestHolder(entityId, Duration.ZERO, CONFIG);
  }

  private void advanceSeconds(double seconds) {
    sim.advance(Duration.ofMillis((long) (seconds * 1000)));
  }

  private List<Anomaly> anomalies(Anomaly.Type type) {
    return anomalies.stream().filter(a -> a.type() == type).toList();
  }

  @Test
  void healthyHoldersKeepEverythingAlive() {
    TestHolder a = holder("A");
    TestHolder b = holder("B");
    TestHolder c = holder("C");
    List<String> nodes = List.of(a.createNode(), b.createNode(), c.createNode());

    advanceSeconds(60);

    for (String nodeId : nodes) {
      assertEquals("ACTIVE", store.status(nodeId));
    }
    for (TestHolder h : List.of(a, b, c)) {
      assertEquals("ACTIVE", store.status(h.holderNodeId()));
      assertEquals(Set.of("A", "B", "C"), h.lastLiveHolders());
    }
    assertTrue(expired.isEmpty());
    assertTrue(anomalies.isEmpty(), anomalies.toString());
    assertTrue(sessionLosses.isEmpty());
    assertTrue(store.marks().isEmpty());
  }

  @Test
  void crashedOwnerIsExpiredOnceByQuorumThenDeleted() {
    TestHolder a = holder("A");
    TestHolder b = holder("B");
    TestHolder c = holder("C");
    String cNode = c.createNode();
    String cHolderNode = c.holderNodeId();

    advanceSeconds(3);
    c.crash();
    advanceSeconds(4);
    // Not stalled for N yet
    assertEquals("ACTIVE", store.status(cNode));

    advanceSeconds(4);
    assertEquals("EXPIRED", store.status(cNode));
    assertEquals("EXPIRED", store.status(cHolderNode));
    assertEquals(2, expired.size(), "hook runs exactly once per node");
    assertEquals(Set.of(cNode, cHolderNode), Set.of(expired.get(0).nodeId(), expired.get(1).nodeId()));
    assertEquals("OFFLINE", store.entityStatus("C"));
    assertTrue(Set.of("A", "B").contains(store.row(cNode).expiredBy));
    // A and B no longer count C
    assertEquals(Set.of("A", "B"), a.lastLiveHolders());
    assertEquals(Set.of("A", "B"), b.lastLiveHolders());

    // Tombstones are kept for tombstoneGrace, then deleted together with their marks
    advanceSeconds(5);
    assertEquals("EXPIRED", store.status(cNode));
    advanceSeconds(7);
    assertEquals("DELETED", store.status(cNode));
    assertEquals("DELETED", store.status(cHolderNode));
    assertTrue(store.marks().isEmpty());

    assertEquals("ACTIVE", store.status(a.holderNodeId()));
    assertEquals("ACTIVE", store.status(b.holderNodeId()));
    assertTrue(anomalies.isEmpty(), anomalies.toString());
  }

  @Test
  void quorumBlocksUntilDeadHoldersDropOutOfTheLiveSet() {
    TestHolder a = holder("A");
    TestHolder b = holder("B");
    String bHolderNode = b.holderNodeId();
    // A client-only owner that never heartbeats
    store.insertNode("x", "client", NodeKind.NODE, sim.realNow()).join();

    advanceSeconds(2.2);
    b.connection.connected = false;

    // A has seen x stalled for N, but B still looks live to A: quorum is 2 of {A, B}, A alone can't expire
    advanceSeconds(4);
    assertEquals(1, store.marks().size());
    assertEquals("ACTIVE", store.status("x"));
    assertEquals(Set.of("A", "B"), a.lastLiveHolders());

    // B stops counting as live, so A is a quorum of one and cleans up x and B's holder node
    advanceSeconds(2);
    assertEquals(Set.of("A"), a.lastLiveHolders());
    assertEquals("EXPIRED", store.status("x"));
    assertEquals("EXPIRED", store.status(bHolderNode));
    // B gave its holder node up on its own deadline and stopped voting
    assertFalse(b.ephemra.isParticipating());

    b.connection.connected = true;
    advanceSeconds(1);
    assertTrue(b.ephemra.isParticipating());
    assertNotEquals(bHolderNode, b.holderNodeId());
    assertEquals("ACTIVE", store.status(b.holderNodeId()));
    assertTrue(anomalies.isEmpty(), anomalies.toString());
  }

  @Test
  void minQuorumStopsALoneHolderFromExpiring() {
    EphemraConfig config = CONFIG.toBuilder().minQuorum(2).build();
    TestHolder a = new TestHolder("A", Duration.ZERO, config);
    TestHolder b = new TestHolder("B", Duration.ZERO, config);

    advanceSeconds(2);
    b.crash();
    advanceSeconds(20);

    assertEquals(Set.of("A"), a.lastLiveHolders());
    assertEquals("ACTIVE", store.status(b.holderNodeId()));
    assertEquals(1, store.marks().size());
  }

  @Test
  void pausedOwnerLosesItsNodesAndRejoins() {
    TestHolder a = holder("A");
    TestHolder b = holder("B");
    TestHolder c = holder("C");
    String cNode = c.createNode();
    String oldHolderNode = c.holderNodeId();

    advanceSeconds(2);
    c.scheduler.paused = true;
    advanceSeconds(13);
    assertEquals("EXPIRED", store.status(cNode));
    assertEquals("EXPIRED", store.status(oldHolderNode));

    // Its overdue timers fire on resume: the deadline has passed, so it gives its nodes up
    c.scheduler.paused = false;
    advanceSeconds(1);
    assertEquals(List.of("C:" + cNode), sessionLosses);
    assertTrue(c.ephemra.isParticipating());
    assertNotEquals(oldHolderNode, c.holderNodeId());
    assertTrue(anomalies(Anomaly.Type.EXPIRED_WHILE_HEALTHY).isEmpty());

    advanceSeconds(10);
    assertEquals("ACTIVE", store.status(c.holderNodeId()));
    assertEquals(Set.of("A", "B", "C"), a.lastLiveHolders());
    assertEquals(Set.of("A", "B", "C"), b.lastLiveHolders());
  }

  @Test
  void ownerUnableToHeartbeatGivesUpBeforeOthersExpire() {
    holder("A");
    TestHolder b = holder("B");
    String bNode = b.createNode();

    advanceSeconds(2.2);
    b.connection.connected = false;
    // B's last successful heartbeat was sent at 2s; it gives up at 2 + (N - safetyMargin) = 6s
    advanceSeconds(3.7);
    assertTrue(sessionLosses.isEmpty());
    advanceSeconds(0.2);
    assertEquals(List.of("B:" + bNode), sessionLosses);
    // ...while the others can't expire it before 2 + N = 7s
    assertEquals("ACTIVE", store.status(bNode));
    advanceSeconds(2);
    assertEquals("EXPIRED", store.status(bNode));
  }

  @Test
  void hungHeartbeatDoesNotDelayTheLossDeadline() {
    holder("A");
    TestHolder b = holder("B");
    String bNode = b.createNode();

    advanceSeconds(2.2);
    // B's queries now never complete
    b.connection.hang = true;
    advanceSeconds(3.7);
    assertTrue(sessionLosses.isEmpty());
    advanceSeconds(0.2);
    assertEquals(List.of("B:" + bNode), sessionLosses);
    assertFalse(b.ephemra.ownNodeIds().contains(bNode));
  }

  @Test
  void nodeExpiredWhileHealthyIsReportedAndLost() {
    TestHolder a = holder("A");
    holder("B");
    String aNode = a.createNode();

    advanceSeconds(2.2);
    store.forceExpire(aNode, sim.realNow());
    advanceSeconds(1);

    assertEquals(List.of("A:" + aNode), sessionLosses);
    assertFalse(a.ephemra.ownNodeIds().contains(aNode));
    List<Anomaly> reported = anomalies(Anomaly.Type.EXPIRED_WHILE_HEALTHY);
    assertEquals(1, reported.size());
    assertEquals(aNode, reported.get(0).nodeId());
  }

  @Test
  void holderWhoseHolderNodeIsExpiredStopsVotingAndReRegisters() {
    TestHolder a = holder("A");
    holder("B");
    String oldHolderNode = a.holderNodeId();

    advanceSeconds(2.2);
    store.forceExpire(oldHolderNode, sim.realNow());
    advanceSeconds(1);

    assertTrue(a.ephemra.isParticipating());
    assertNotEquals(oldHolderNode, a.holderNodeId());
    assertEquals("ACTIVE", store.status(a.holderNodeId()));
    assertEquals(1, anomalies(Anomaly.Type.EXPIRED_WHILE_HEALTHY).size());
    assertTrue(sessionLosses.isEmpty(), "holder nodes are handled internally");
  }

  @Test
  void markOnHealthyNodeIsReportedAndLaterCollected() {
    TestHolder a = holder("A");
    holder("B");
    String aNode = a.createNode();

    advanceSeconds(2.2);
    long version = store.row(aNode).version;
    store.upsertMarks(List.of(new NodeMark(aNode, "B", version, 5000, sim.realNow()))).join();
    advanceSeconds(0.5);

    List<Anomaly> reported = anomalies(Anomaly.Type.MARKED_WHILE_HEALTHY);
    assertEquals(1, reported.size());
    assertEquals(aNode, reported.get(0).nodeId());
    assertEquals("B", reported.get(0).entityId());

    // The next heartbeat makes the mark stale; a tick deletes it
    advanceSeconds(1.5);
    assertTrue(store.marks().isEmpty());
    assertEquals("ACTIVE", store.status(aNode));
  }

  @Test
  void futureHeartbeatTimestampIsReportedOnceAndBlocksExpiry() {
    holder("A");
    holder("B");
    TestHolder d = new TestHolder("D", Duration.ofMinutes(1), CONFIG);
    String dHolderNode = d.holderNodeId();

    advanceSeconds(2);
    d.crash();
    advanceSeconds(20);

    assertEquals("ACTIVE", store.status(dHolderNode));
    List<Anomaly> reported = anomalies(Anomaly.Type.FUTURE_TIMESTAMP);
    assertEquals(2, reported.size(), "once by A and once by B: " + reported);
    for (Anomaly anomaly : reported) {
      assertEquals(dHolderNode, anomaly.nodeId());
      assertEquals("D", anomaly.entityId());
    }
  }

  @Test
  void markInconsistentWithHeartbeatTimeIsReportedAndBlocksExpiry() {
    // A's clock is a minute behind, so its marks claim a stall that ended before the heartbeat
    new TestHolder("A", Duration.ofMinutes(-1), CONFIG);
    holder("B");
    TestHolder c = holder("C");
    String cHolderNode = c.holderNodeId();

    advanceSeconds(2);
    c.crash();
    advanceSeconds(20);

    assertEquals("ACTIVE", store.status(cHolderNode));
    List<Anomaly> reported = anomalies(Anomaly.Type.MARK_TIME_MISMATCH);
    assertFalse(reported.isEmpty());
    for (Anomaly anomaly : reported) {
      assertEquals("A", anomaly.entityId());
      assertEquals(cHolderNode, anomaly.nodeId());
    }
  }

  @Test
  void failedHookRollsBackAndIsRetried() {
    AtomicInteger calls = new AtomicInteger();
    hook =
        (tx, node) -> {
          tx.setEntityStatus(node.ownerEntityId(), "OFFLINE");
          if (calls.incrementAndGet() == 1) {
            return CompletableFuture.failedFuture(new RuntimeException("hook failed"));
          }
          expired.add(node);
          return CompletableFuture.completedFuture(null);
        };
    TestHolder a = holder("A");
    TestHolder b = holder("B");
    String bHolderNode = b.holderNodeId();

    advanceSeconds(2);
    b.crash();
    // First attempt as soon as B has been stalled for N
    while (calls.get() == 0) {
      advanceSeconds(0.1);
    }
    assertEquals("ACTIVE", store.status(bHolderNode));
    assertNull(store.entityStatus("B"));

    advanceSeconds(1);
    assertEquals(2, calls.get());
    assertEquals("EXPIRED", store.status(bHolderNode));
    assertEquals("OFFLINE", store.entityStatus("B"));
    assertEquals(1, expired.size());
    assertEquals(Set.of("A"), a.lastLiveHolders());
  }

  @Test
  void closeEndsAllFlowsAndLeavesNodesForOthersToExpire() {
    TestHolder a = holder("A");
    TestHolder b = holder("B");
    String bNode = b.createNode();
    String bHolderNode = b.holderNodeId();

    advanceSeconds(2);
    CompletableFuture<Void> closed = b.ephemra.close();
    sim.runReady();
    assertTrue(closed.isDone() && !closed.isCompletedExceptionally());
    assertEquals(0, b.scheduler.pendingTasks(), "no timers left behind");
    assertTrue(b.ephemra.createNode().isCompletedExceptionally());
    assertFalse(b.ephemra.isParticipating());

    advanceSeconds(10);
    assertEquals("EXPIRED", store.status(bNode));
    assertEquals("EXPIRED", store.status(bHolderNode));
    assertTrue(sessionLosses.isEmpty());
    assertEquals(Set.of("A"), a.lastLiveHolders());
  }
}
