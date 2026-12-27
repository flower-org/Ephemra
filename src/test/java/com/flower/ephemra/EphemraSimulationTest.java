package com.flower.ephemra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.flower.engine.Flower;
import com.flower.ephemra.flow.NodeRuntime;
import com.flower.ephemra.store.NodeMark;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Protocol scenarios from docs/design.md#failure-scenarios, on simulated time and an in-memory store. Each
 * simulated process has its own Flower engine; crashing it freezes all of its nodes.
 */
public class EphemraSimulationTest {
  private static final EphemraConfig CONFIG =
      EphemraConfig.builder()
          .heartbeatInterval(Duration.ofSeconds(1))
          .expiryThreshold(Duration.ofSeconds(5))
          .tickInterval(Duration.ofMillis(500))
          .safetyMargin(Duration.ofSeconds(1))
          .timestampTolerance(Duration.ofSeconds(30))
          .wrapUpTimeout(Duration.ofSeconds(3))
          .sweepTimeout(Duration.ofSeconds(2))
          .build();

  private static final EphemraConfig CONTINUE_AFTER_WRAP_UP_TIMEOUT =
      CONFIG.toBuilder().wrapUpTimeoutPolicy(WrapUpTimeoutPolicy.CONTINUE).build();

  private final Sim sim = new Sim();
  private final InMemoryEphemraStore store = new InMemoryEphemraStore();
  /** The application's entity status, written by hooks only: the store keeps none. */
  private final Map<String, String> workerStatus = new ConcurrentHashMap<>();
  private final List<Anomaly> anomalies = new ArrayList<>();
  private final List<Flower> engines = new ArrayList<>();
  private final List<DeletedNode> deleted = new ArrayList<>();
  private StoreDeleteHook<InMemoryEphemraStore.Tx> storeDeleteHook =
      (tx, node) -> {
        deleted.add(node);
        setStatus(tx, node.ownerEntityId(), "OFFLINE");
        return CompletableFuture.completedFuture(null);
      };
  /** Set by the tests of the loss hook only. */
  @Nullable private StoreLossHook<InMemoryEphemraStore.Tx> storeLossHook;
  private StoreInsertHook<InMemoryEphemraStore.Tx> storeInsertHook = StoreInsertHook.none();

  private void setStatus(InMemoryEphemraStore.Tx tx, String entityId, String status) {
    tx.write(() -> workerStatus.put(entityId, status));
  }

  @AfterEach
  void tearDown() {
    engines.forEach(Flower::shutdownScheduler);
  }

  /** Records a node's listener calls, in order. */
  private static final class Recorder implements EphemeralNodeListener {
    final List<String> events = new ArrayList<>();
    final List<String> established = new ArrayList<>();
    final List<Throwable> failures = new ArrayList<>();
    Function<String, CompletableFuture<Void>> wrapUp = id -> CompletableFuture.completedFuture(null);

    @Override
    public void onEstablished(String nodeId) {
      events.add("established " + nodeId);
      established.add(nodeId);
    }

    @Override
    public CompletableFuture<Void> onLost(String nodeId, LossReason reason) {
      events.add("lost " + nodeId + " " + reason);
      return wrapUp.apply(nodeId);
    }

    @Override
    public void onAttemptFailed(Throwable error) {
      failures.add(error);
    }

    final List<Throwable> nodeFailures = new ArrayList<>();

    @Override
    public void onFailed(Throwable error) {
      nodeFailures.add(error);
    }

    String last() {
      return established.get(established.size() - 1);
    }
  }

  /** A simulated process: one Flower engine, its own connection to the shared store, and a wall clock. */
  private final class SimProcess {
    final String entityId;
    final Sim.SimScheduler scheduler;
    final Flower flower;
    final ConnectivityStore<InMemoryEphemraStore.Tx> connection;
    final Duration clockSkew;
    final EphemraConfig config;
    /** The observer of the nodes started from now on. */
    EphemraObserver observer = EphemraObserver.NONE;

    SimProcess(String entityId) {
      this(entityId, Duration.ZERO, CONFIG);
    }

    SimProcess(String entityId, Duration clockSkew, EphemraConfig config) {
      this.entityId = entityId;
      this.clockSkew = clockSkew;
      this.config = config;
      scheduler = sim.newScheduler();
      flower = new Flower(scheduler);
      engines.add(flower);
      Ephemra.registerFlows(flower);
      flower.initialize();
      connection = new ConnectivityStore<>(store);
      connection.scheduler = scheduler;
      connection.nanoTime = sim::nanoTime;
    }

    Ephemra.NodeBuilder<InMemoryEphemraStore.Tx> nodes() {
      Ephemra.NodeBuilder<InMemoryEphemraStore.Tx> builder =
          Ephemra.node(flower, connection, entityId)
              .config(config)
              .clock(sim.clock(clockSkew))
              .nanoTime(sim::nanoTime)
              .storeInsertHook((tx, node) -> storeInsertHook.onInsert(tx, node))
              .storeDeleteHook((tx, node) -> storeDeleteHook.onDelete(tx, node))
              .onAnomaly(anomalies::add)
              .observer(observer);
      StoreLossHook<InMemoryEphemraStore.Tx> loss = storeLossHook;
      if (loss != null) {
        builder.storeLossHook(loss);
      }
      return builder;
    }

    NodeRuntime start(boolean voting, Recorder recorder) {
      NodeRuntime node = (NodeRuntime) nodes().voting(voting).listener(recorder).start();
      sim.runReady();
      return node;
    }

    NodeRuntime voter() {
      return voter(new Recorder());
    }

    NodeRuntime voter(Recorder recorder) {
      NodeRuntime node = start(true, recorder);
      assertNotNull(node.currentNodeId(), entityId + "'s voter isn't established");
      return node;
    }

    NodeRuntime node(Recorder recorder) {
      return start(false, recorder);
    }

    /** A non-voting node; returns the established instance's id. */
    String node() {
      NodeRuntime node = node(new Recorder());
      assertNotNull(node.currentNodeId());
      return node.currentNodeId();
    }

    /** SimProcess death, or a freeze: none of its nodes run any more, until it's resumed. */
    void crash() {
      scheduler.paused = true;
    }

    /** The end of a freeze: its nodes' due work runs, late. */
    void resume() {
      scheduler.paused = false;
      sim.runReady();
    }
  }

  private void advanceSeconds(double seconds) {
    sim.advance(Duration.ofMillis((long) (seconds * 1000)));
  }

  private List<Anomaly> anomalies(Anomaly.Type type) {
    return anomalies.stream().filter(a -> a.type() == type).toList();
  }

  private static Set<String> ids(NodeRuntime... nodes) {
    Set<String> ids = new HashSet<>();
    for (NodeRuntime node : nodes) {
      ids.add(node.currentNodeId());
    }
    return ids;
  }

  @Test
  void healthyNodesStayAlive() {
    SimProcess a = new SimProcess("A");
    SimProcess b = new SimProcess("B");
    SimProcess c = new SimProcess("C");
    NodeRuntime va = a.voter();
    NodeRuntime vb = b.voter();
    NodeRuntime vc = c.voter();
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);
    List<String> nodes = List.of(node.currentNodeId(), b.node(), c.node());

    advanceSeconds(60);

    for (String nodeId : nodes) {
      assertEquals("ACTIVE", store.status(nodeId));
    }
    for (NodeRuntime voter : List.of(va, vb, vc)) {
      assertEquals("ACTIVE", store.status(voter.currentNodeId()));
      assertEquals(ids(va, vb, vc), voter.lastLiveVoters());
    }
    assertEquals(List.of("established " + nodes.get(0)), recorder.events);
    assertEquals(nodes.get(0), node.established().join());
    assertTrue(deleted.isEmpty());
    assertTrue(anomalies.isEmpty(), anomalies.toString());
    assertTrue(store.marks().isEmpty());
  }

  @Test
  void crashedProcessesNodesAreDeletedOnceByQuorum() {
    SimProcess a = new SimProcess("A");
    SimProcess b = new SimProcess("B");
    SimProcess c = new SimProcess("C");
    NodeRuntime va = a.voter();
    NodeRuntime vb = b.voter();
    String cVoter = c.voter().currentNodeId();
    String cNode = c.node();

    advanceSeconds(3);
    c.crash();
    advanceSeconds(4);
    // Not stalled for N yet
    assertEquals("ACTIVE", store.status(cNode));

    advanceSeconds(4);
    assertEquals("DELETED", store.status(cNode));
    assertEquals("DELETED", store.status(cVoter));
    assertEquals(2, deleted.size(), "each node is deleted once, with its hook");
    assertEquals(Set.of(cNode, cVoter), Set.of(deleted.get(0).nodeId(), deleted.get(1).nodeId()));
    assertEquals("OFFLINE", workerStatus.get("C"));
    assertTrue(ids(va, vb).contains(deleted.get(0).deletedBy()));
    // A's and B's voters no longer count C's, and the deleted nodes' marks are gone with them
    assertEquals(ids(va, vb), va.lastLiveVoters());
    assertEquals(ids(va, vb), vb.lastLiveVoters());
    assertTrue(store.marks().isEmpty());
    assertTrue(anomalies.isEmpty(), anomalies.toString());
  }

  @Test
  void tenVotingNodesInOneProcess() {
    SimProcess p = new SimProcess("P");
    SimProcess q = new SimProcess("Q");
    List<NodeRuntime> voters = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      voters.add(p.voter());
    }
    NodeRuntime qVoter = q.voter();
    String qNode = q.node();

    advanceSeconds(3);
    Set<String> all = ids(voters.toArray(new NodeRuntime[0]));
    all.add(qVoter.currentNodeId());
    assertEquals(11, all.size());
    for (NodeRuntime voter : voters) {
      assertEquals(all, voter.lastLiveVoters());
    }

    // Q's nodes need a majority of the 10 live voters besides themselves
    String qVoterId = qVoter.currentNodeId();
    q.crash();
    advanceSeconds(7);
    assertEquals("DELETED", store.status(qNode));
    assertEquals("DELETED", store.status(qVoterId));
    assertEquals(2, deleted.size());

    // Closing some voters: the others expire them
    List<String> closed = new ArrayList<>();
    for (NodeRuntime voter : voters.subList(0, 3)) {
      closed.add(voter.currentNodeId());
      CompletableFuture<Void> unused = voter.close();
    }
    advanceSeconds(8);
    for (String id : closed) {
      assertEquals("DELETED", store.status(id));
    }
    for (NodeRuntime voter : voters.subList(3, 10)) {
      assertEquals("ACTIVE", store.status(voter.currentNodeId()));
      assertEquals(7, voter.lastLiveVoters().size());
    }
  }

  @Test
  void withoutVotingNodesNothingIsExpired() {
    SimProcess a = new SimProcess("A");
    SimProcess b = new SimProcess("B");
    String aNode = a.node();
    String bNode = b.node();

    advanceSeconds(2);
    b.crash();
    advanceSeconds(30);

    assertEquals("ACTIVE", store.status(aNode));
    assertEquals("ACTIVE", store.status(bNode));
    assertTrue(store.marks().isEmpty());
    assertTrue(deleted.isEmpty());
  }

  @Test
  void quorumBlocksUntilDeadVotersDropOutOfTheLiveSet() {
    SimProcess a = new SimProcess("A");
    SimProcess b = new SimProcess("B");
    NodeRuntime va = a.voter();
    NodeRuntime vb = b.voter();
    String bVoter = vb.currentNodeId();
    // A node that never heartbeats
    store.insertNode("x", "client", false, CONFIG, sim.realNow()).join();

    advanceSeconds(2.2);
    b.connection.connected = false;

    // A's voter has seen x stalled for N, but B's still looks live: quorum is 2 of 2, A's alone can't expire
    advanceSeconds(4);
    assertEquals(1, store.marks().size());
    assertEquals("ACTIVE", store.status("x"));
    assertEquals(Set.of(va.currentNodeId(), bVoter), va.lastLiveVoters());

    // B's voter stops counting as live, so A's is a quorum of one and expires x and B's voter
    advanceSeconds(2);
    assertEquals(Set.of(va.currentNodeId()), va.lastLiveVoters());
    assertEquals("DELETED", store.status("x"));
    assertEquals("DELETED", store.status(bVoter));
    // B's voter gave its instance up on its own deadline, stopped voting, and keeps trying to establish one
    assertFalse(vb.isVotingNow());

    b.connection.connected = true;
    advanceSeconds(1);
    assertTrue(vb.isVotingNow());
    assertNotEquals(bVoter, vb.currentNodeId());
    assertEquals("ACTIVE", store.status(vb.currentNodeId()));
    assertTrue(anomalies.isEmpty(), anomalies.toString());
  }

  /**
   * EPH-30, Review 4's reproduction: voters with a 10 s expiry deleted, at 14.5 s, an owner valid for 27 s after each
   * heartbeat, every 15 s. Voters now wait for the owner's own validity.
   */
  @Test
  void votersWaitForAnOwnersLongerValidity() {
    EphemraConfig voters = EphemraConfig.DEFAULTS.toBuilder().minQuorum(2).build();
    EphemraConfig longer =
        EphemraConfig.DEFAULTS.toBuilder()
            .expiryThreshold(Duration.ofSeconds(30))
            .heartbeatInterval(Duration.ofSeconds(15))
            .build();
    SimProcess a = new SimProcess("A", Duration.ZERO, voters);
    SimProcess b = new SimProcess("B", Duration.ZERO, voters);
    SimProcess o = new SimProcess("O", Duration.ZERO, longer);
    a.voter();
    b.voter();
    NodeRuntime owner = o.node(new Recorder());
    String ownerId = owner.currentNodeId();

    advanceSeconds(60);
    assertEquals(ownerId, owner.currentNodeId());
    assertTrue(owner.isCurrent(ownerId));
    assertEquals("ACTIVE", store.status(ownerId));
    assertTrue(deleted.isEmpty(), deleted.toString());
    // Each voter reports the different policy once
    assertEquals(2, anomalies(Anomaly.Type.POLICY_MISMATCH).size(), anomalies.toString());
    assertEquals(anomalies(Anomaly.Type.POLICY_MISMATCH), anomalies);

    // Once it stops, it's deleted only after its validity ran out
    Duration validity = owner.remainingValidity();
    o.crash();
    double waited = 0;
    while (!"DELETED".equals(store.status(ownerId))) {
      assertTrue(waited < 45, "not deleted within 45 s");
      advanceSeconds(0.1);
      waited += 0.1;
    }
    assertTrue(
        Duration.ofMillis(Math.round(waited * 1000)).compareTo(validity) >= 0,
        "deleted after " + waited + " s, valid for " + validity);
  }

  @Test
  void minQuorumStopsALoneVoterFromExpiring() {
    EphemraConfig config = CONFIG.toBuilder().minQuorum(2).build();
    SimProcess a = new SimProcess("A", Duration.ZERO, config);
    SimProcess b = new SimProcess("B", Duration.ZERO, config);
    NodeRuntime va = a.voter();
    String bVoter = b.voter().currentNodeId();

    advanceSeconds(2);
    b.crash();
    advanceSeconds(20);

    assertEquals(Set.of(va.currentNodeId()), va.lastLiveVoters());
    assertEquals("ACTIVE", store.status(bVoter));
    assertEquals(1, store.marks().size());
  }

  /**
   * A voter reading from a Galera member that stopped applying the others' writes sees every other node stalled. Its
   * live set and so its quorum shrink to itself, and it tries to delete them; but each delete is at a version they
   * heartbeated past, which the store rejects, as Galera certification does.
   */
  @Test
  void aVoterReadingStaleSnapshotsCantDeleteLiveNodes() {
    SimProcess a = new SimProcess("A");
    NodeRuntime va = a.voter();
    NodeRuntime vb = new SimProcess("B").voter();
    String bVoter = vb.currentNodeId();
    Recorder recorder = new Recorder();
    String cNode = new SimProcess("C").node(recorder).currentNodeId();

    advanceSeconds(2);
    a.connection.freezeReads();
    advanceSeconds(20);

    assertEquals(Set.of(va.currentNodeId()), va.lastLiveVoters(), "A counts only itself");
    assertTrue(a.connection.deletesSent.get() > 0, "A tried to delete the others alone");
    assertEquals("ACTIVE", store.status(bVoter));
    assertEquals("ACTIVE", store.status(cNode));
    assertTrue(deleted.isEmpty(), deleted.toString());
    assertEquals(List.of("established " + cNode), recorder.events, "C never lost its instance");
    assertEquals(ids(va, vb), vb.lastLiveVoters());

    a.connection.thawReads();
    advanceSeconds(2);
    assertEquals(ids(va, vb), va.lastLiveVoters());
    assertEquals("ACTIVE", store.status(cNode));
  }

  @Test
  void minQuorumKeepsAVoterReadingStaleSnapshotsFromDeleting() {
    EphemraConfig config = CONFIG.toBuilder().minQuorum(2).build();
    SimProcess a = new SimProcess("A", Duration.ZERO, config);
    NodeRuntime va = a.voter();
    NodeRuntime vb = new SimProcess("B", Duration.ZERO, config).voter();
    String cNode = new SimProcess("C", Duration.ZERO, config).node();

    advanceSeconds(2);
    a.connection.freezeReads();
    advanceSeconds(20);

    assertEquals(Set.of(va.currentNodeId()), va.lastLiveVoters());
    assertEquals(0, a.connection.deletesSent.get(), "a quorum of 2 is out of reach of A's live set");
    assertEquals("ACTIVE", store.status(vb.currentNodeId()));
    assertEquals("ACTIVE", store.status(cNode));
  }

  @Test
  void pausedProcessLosesItsNodesAndStartsAnew() {
    SimProcess a = new SimProcess("A");
    SimProcess b = new SimProcess("B");
    SimProcess c = new SimProcess("C");
    NodeRuntime va = a.voter();
    NodeRuntime vb = b.voter();
    NodeRuntime vc = c.voter();
    Recorder recorder = new Recorder();
    NodeRuntime node = c.node(recorder);
    String first = node.currentNodeId();
    String oldVoter = vc.currentNodeId();

    advanceSeconds(2);
    c.scheduler.paused = true;
    advanceSeconds(13);
    assertEquals("DELETED", store.status(first));
    assertEquals("DELETED", store.status(oldVoter));

    // Its overdue timers fire on resume: the deadline has passed, so it gives its nodes up and starts anew
    c.scheduler.paused = false;
    advanceSeconds(1);
    String second = node.currentNodeId();
    assertNotNull(second);
    assertNotEquals(first, second);
    assertEquals(
        List.of("established " + first, "lost " + first + " ABANDON", "established " + second),
        recorder.events);
    assertEquals("ACTIVE", store.status(second));
    assertTrue(vc.isVotingNow());
    assertNotEquals(oldVoter, vc.currentNodeId());
    assertTrue(anomalies(Anomaly.Type.EXPIRED_WHILE_HEALTHY).isEmpty());

    advanceSeconds(10);
    assertEquals("ACTIVE", store.status(second));
    assertEquals("ACTIVE", store.status(vc.currentNodeId()));
    assertEquals(ids(va, vb, vc), va.lastLiveVoters());
    assertEquals(ids(va, vb, vc), vb.lastLiveVoters());
  }

  @Test
  void nodeUnableToHeartbeatGivesUpBeforeVotersExpireItThenRetries() {
    new SimProcess("A").voter();
    SimProcess b = new SimProcess("B");
    Recorder recorder = new Recorder();
    NodeRuntime node = b.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    b.connection.connected = false;
    // Its last successful heartbeat was sent at 2s; it gives up at 2 + (N - safetyMargin) = 6s
    advanceSeconds(3.7);
    assertEquals(List.of("established " + first), recorder.events);
    advanceSeconds(0.2);
    assertEquals(List.of("established " + first, "lost " + first + " ABANDON"), recorder.events);
    assertNull(node.currentNodeId());
    assertFalse(node.established().isDone());
    // ...while voters can't expire it before 2 + N = 7s
    assertEquals("ACTIVE", store.status(first));
    advanceSeconds(2);
    assertEquals("DELETED", store.status(first));

    // Attempts to establish a new instance fail while the database is unreachable
    assertFalse(recorder.failures.isEmpty());
    b.connection.connected = true;
    advanceSeconds(5);
    assertEquals(2, recorder.established.size());
    assertNotEquals(first, recorder.last());
    assertEquals(recorder.last(), node.established().join());
    assertEquals("ACTIVE", store.status(recorder.last()));
  }

  // EPH-24: a failed heartbeat is retried well before H, with backoff and jitter; the loss deadline is unchanged.
  // With the defaults, H = 3 s and the deadline is N - safetyMargin = 7 s after the last successful send.

  /** A non-voting node on the default config, with a fixed jitter, established at 0. */
  private NodeRuntime defaultNode(SimProcess process, Recorder recorder, double jitter) {
    NodeRuntime node = (NodeRuntime) process.nodes().jitter(() -> jitter).listener(recorder).start();
    sim.runReady();
    assertNotNull(node.currentNodeId());
    return node;
  }

  /** Review 4's case: an outage from 2.999 s to 6.001 s cost the instance at 7 s, though the database was back. */
  @Test
  void aShortOutageDoesntCostTheInstance() {
    for (double jitter : new double[] {0, 0.5, 0.999}) {
      SimProcess a = new SimProcess("A" + jitter, Duration.ZERO, EphemraConfig.DEFAULTS);
      Recorder recorder = new Recorder();
      NodeRuntime node = defaultNode(a, recorder, jitter);
      String first = node.currentNodeId();

      advanceSeconds(2.999);
      a.connection.connected = false;
      advanceSeconds(3.002);
      a.connection.connected = true;
      advanceSeconds(10);

      assertEquals(List.of("established " + first), recorder.events, "jitter " + jitter);
      assertEquals(first, node.currentNodeId());
      a.crash();
    }
  }

  @Test
  void aLongOutageStillLosesTheInstanceAtItsDeadline() {
    for (double jitter : new double[] {0, 0.999}) {
      SimProcess a = new SimProcess("A" + jitter, Duration.ZERO, EphemraConfig.DEFAULTS);
      Recorder recorder = new Recorder();
      NodeRuntime node = defaultNode(a, recorder, jitter);
      String first = node.currentNodeId();
      long start = sim.nanoTime();

      advanceSeconds(2.999);
      a.connection.connected = false;
      // Sample finely, to see when each heartbeat is sent
      List<Long> sent = new ArrayList<>();
      int count = a.connection.heartbeatsSent.get();
      for (int i = 0; i < 500 && recorder.events.size() == 1; i++) {
        advanceSeconds(0.01);
        int now = a.connection.heartbeatsSent.get();
        for (; count < now; count++) {
          sent.add(sim.nanoTime() - start);
        }
      }

      // Lost when the deadline passes, 7 s after the last successful send at 0, neither sooner nor later
      assertEquals(List.of("established " + first, "lost " + first + " ABANDON"), recorder.events);
      long lostAt = sim.nanoTime() - start;
      assertTrue(lostAt > 6_990_000_000L && lostAt <= 7_010_000_000L, "lost at " + lostAt);
      // Retries kept coming until close to the deadline, never more often than H / 20, and none past it
      assertTrue(sent.size() >= 5 && sent.size() <= 15, "jitter " + jitter + ": " + sent);
      assertTrue(sent.get(sent.size() - 1) >= 6_500_000_000L, "a retry in the last 0.5 s: " + sent);
      assertTrue(sent.get(sent.size() - 1) < 7_000_000_000L);
      for (int i = 1; i < sent.size(); i++) {
        assertTrue(sent.get(i) - sent.get(i - 1) >= 140_000_000L, "at least H / 20 apart: " + sent);
      }
      a.crash();
    }
  }

  @Test
  void afterRecoveryHeartbeatsReturnToTheirInterval() {
    SimProcess a = new SimProcess("A", Duration.ZERO, EphemraConfig.DEFAULTS);
    NodeRuntime node = defaultNode(a, new Recorder(), 0.5);
    advanceSeconds(2.999);
    a.connection.connected = false;
    advanceSeconds(1.5);
    a.connection.connected = true;
    advanceSeconds(3);
    // Recovered by now; the backoff is reset, and heartbeats go back to one per H
    int before = a.connection.heartbeatsSent.get();
    advanceSeconds(9);
    assertEquals(before + 3, a.connection.heartbeatsSent.get());
    assertNotNull(node.currentNodeId());
  }

  // ---------------- The heartbeat schedule: H after the last successful send ----------------

  /**
   * The Galera incident of the FIX-12 benchmark, with Ephemra's defaults: valid for 7 s after the last successful
   * send. The heartbeat sent at 3 s takes 1.9 s, the next 2.2 s; neither reaches the per-attempt limit, H. Each must
   * get the whole 7 - H = 4 s: the second is sent at 6 s, H after the first was, not H after the first completed.
   */
  @Test
  void consecutiveSlowHeartbeatsDontCostTheInstance() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess a = new SimProcess("A", Duration.ZERO, EphemraConfig.DEFAULTS);
    a.observer = observer;
    Recorder recorder = new Recorder();
    NodeRuntime node = defaultNode(a, recorder, 0.5);
    String first = node.currentNodeId();
    long start = sim.nanoTime();

    a.connection.heartbeatLatencies.addAll(List.of(Duration.ofMillis(1900), Duration.ofMillis(2200)));
    advanceSeconds(20);

    assertEquals(List.of("established " + first), recorder.events);
    assertEquals(first, node.currentNodeId());
    List<EphemraObserver.Heartbeat> heartbeats = observer.of(EphemraObserver.Heartbeat.class);
    assertEquals(
        List.of(
            heartbeat(first, EphemraObserver.Heartbeat.Decision.SUCCEEDED, S4, Duration.ofMillis(2100),
                Duration.ofMillis(1900)),
            heartbeat(first, EphemraObserver.Heartbeat.Decision.SUCCEEDED, S4, Duration.ofMillis(1800),
                Duration.ofMillis(2200))),
        heartbeats.subList(0, 2));
    assertEquals(List.of(3.0, 6.0, 9.0, 12.0, 15.0, 18.0), seconds(a.connection.heartbeatSendTimes, start));
  }

  /** A started node with Ephemra's defaults, observed; established at once, at 0 s. */
  private SimProcess defaultsProcess(RecordingEphemraObserver observer) {
    SimProcess a = new SimProcess("A", Duration.ZERO, EphemraConfig.DEFAULTS);
    a.observer = observer;
    return a;
  }

  /** Each takes 2.9 s, just under H: one in flight at a time, still sent H apart, from their sends. */
  @Test
  void slowSuccessfulHeartbeatsAreSentHApart() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess a = defaultsProcess(observer);
    Recorder recorder = new Recorder();
    NodeRuntime node = defaultNode(a, recorder, 0.5);
    long start = sim.nanoTime();

    for (int i = 0; i < 5; i++) {
      a.connection.heartbeatLatencies.add(Duration.ofMillis(2900));
    }
    advanceSeconds(16.5);

    assertEquals(List.of("established " + node.currentNodeId()), recorder.events);
    assertEquals(List.of(3.0, 6.0, 9.0, 12.0, 15.0), seconds(a.connection.heartbeatSendTimes, start));
    for (EphemraObserver.Heartbeat heartbeat : observer.of(EphemraObserver.Heartbeat.class)) {
      assertEquals(EphemraObserver.Heartbeat.Decision.SUCCEEDED, heartbeat.decision());
      assertEquals(S4, heartbeat.validityAtSend(), "the whole 7 s - H, whatever the last one took");
      assertEquals(Duration.ZERO, heartbeat.schedulingDelay());
    }
  }

  /**
   * Due at 6 s, but the process is frozen from 3.5 s to 8 s: one heartbeat is sent on resume, late, with what's left
   * of its validity, and the next H after it: the missed one isn't caught up with a burst.
   */
  @Test
  void aStallSendsOneLateHeartbeatThenResumesItsInterval() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess a = defaultsProcess(observer);
    Recorder recorder = new Recorder();
    NodeRuntime node = defaultNode(a, recorder, 0.5);
    String first = node.currentNodeId();
    long start = sim.nanoTime();

    advanceSeconds(3.5);
    a.crash();
    advanceSeconds(4.5);
    observer.clear();
    a.resume();
    advanceSeconds(6.5);

    assertEquals(List.of("established " + first), recorder.events);
    assertEquals(List.of(3.0, 8.0, 11.0, 14.0), seconds(a.connection.heartbeatSendTimes, start));
    EphemraObserver.Heartbeat late = observer.of(EphemraObserver.Heartbeat.class).get(0);
    assertEquals(S2, late.schedulingDelay());
    assertEquals(S2, late.validityAtSend());
  }

  /**
   * The heartbeat sent at 3 s completes at 5 s, but the process is frozen until 6.5 s, past when the next was due:
   * the success, still within the deadline, renews from 3 s; the next is sent at once, and only once, reported
   * 0.5 s late: it was due at 6 s.
   */
  @Test
  void aSuccessDecidedLateIsFollowedByOneHeartbeatAtOnce() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess a = defaultsProcess(observer);
    Recorder recorder = new Recorder();
    NodeRuntime node = defaultNode(a, recorder, 0.5);
    String first = node.currentNodeId();
    long start = sim.nanoTime();

    a.connection.holdHeartbeats = true;
    advanceSeconds(3.5);
    a.crash();
    advanceSeconds(1.5);
    a.connection.holdHeartbeats = false;
    a.connection.releaseHeld();
    advanceSeconds(1.5);
    a.resume();
    advanceSeconds(6.5);

    assertEquals(List.of("established " + first), recorder.events);
    assertEquals(List.of(3.0, 6.5, 9.5, 12.5), seconds(a.connection.heartbeatSendTimes, start));
    List<EphemraObserver.Heartbeat> heartbeats = observer.of(EphemraObserver.Heartbeat.class);
    assertEquals(EphemraObserver.Heartbeat.Decision.SUCCEEDED, heartbeats.get(0).decision());
    // To the millisecond: a wait of zero is scheduled 1 ns ahead
    assertEquals(500, millis(heartbeats.get(1).schedulingDelay()));
    assertEquals(3500, millis(heartbeats.get(1).validityAtSend()));
    assertEquals(0, millis(heartbeats.get(2).schedulingDelay()));
  }

  /**
   * The heartbeat at 3 s fails at once: retried after the jittered delay, 0.225 s, unchanged; the retry succeeds,
   * and the next is H after the retry's send.
   */
  @Test
  void afterASuccessfulRetryTheNextIsHAfterItsSend() {
    SimProcess a = defaultsProcess(new RecordingEphemraObserver());
    Recorder recorder = new Recorder();
    NodeRuntime node = defaultNode(a, recorder, 0.5);
    long start = sim.nanoTime();

    advanceSeconds(2.999);
    a.connection.connected = false;
    advanceSeconds(0.101);
    a.connection.connected = true;
    advanceSeconds(7);

    assertEquals(List.of("established " + node.currentNodeId()), recorder.events);
    assertEquals(List.of(3.0, 3.225, 6.225, 9.225), seconds(a.connection.heartbeatSendTimes, start));
  }

  /**
   * The heartbeat at 3 s hangs: abandoned after H, at 6 s, with 1 s left, and retried at once, unchanged; the retry
   * succeeds, and the next is H after it.
   */
  @Test
  void anAbandonedHeartbeatIsRetriedAtOnceThenTheIntervalCountsFromTheRetry() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess a = defaultsProcess(observer);
    Recorder recorder = new Recorder();
    NodeRuntime node = defaultNode(a, recorder, 0.5);
    String first = node.currentNodeId();
    long start = sim.nanoTime();

    a.connection.heartbeatsToHang.set(1);
    advanceSeconds(12.5);

    assertEquals(List.of("established " + first), recorder.events);
    assertEquals(List.of(3.0, 6.0, 9.0, 12.0), seconds(a.connection.heartbeatSendTimes, start));
    List<EphemraObserver.Heartbeat> heartbeats = observer.of(EphemraObserver.Heartbeat.class);
    assertEquals(
        heartbeat(first, EphemraObserver.Heartbeat.Decision.ABANDONED, S4, S1, S3), heartbeats.get(0));
    assertEquals(
        heartbeat(first, EphemraObserver.Heartbeat.Decision.SUCCEEDED, S1, S1, Duration.ZERO), heartbeats.get(1));
  }

  /**
   * Codex's Galera case: the heartbeat sent at 3 s takes 3.5 s, its retry 2.017 s. The first is abandoned at 6 s and
   * retried; it updates the row at 6.5 s, before the 7 s deadline, which renews the instance from 3 s, to 10 s. The
   * retry, waited on until the old deadline, is abandoned at 7 s and retried again, succeeding. Never lost.
   */
  @Test
  void anAbandonedHeartbeatThatUpdatesTheRowBeforeTheDeadlineKeepsTheInstance() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess a = defaultsProcess(observer);
    Recorder recorder = new Recorder();
    NodeRuntime node = defaultNode(a, recorder, 0.5);
    String first = node.currentNodeId();
    long start = sim.nanoTime();

    a.connection.heartbeatLatencies.add(Duration.ofMillis(3_500));
    a.connection.heartbeatLatencies.add(Duration.ofMillis(2_017));
    advanceSeconds(14.5);

    assertEquals(List.of("established " + first), recorder.events);
    assertEquals(first, node.currentNodeId());
    assertEquals(List.of(), observer.of(EphemraObserver.Lost.class));
    assertEquals(List.of(3.0, 6.0, 7.0, 10.0, 13.0), seconds(a.connection.heartbeatSendTimes, start));
    List<EphemraObserver.AbandonedHeartbeatCompleted> completed =
        observer.of(EphemraObserver.AbandonedHeartbeatCompleted.class);
    assertEquals(2, completed.size(), completed.toString());
    EphemraObserver.AbandonedHeartbeatCompleted late = completed.get(0);
    assertEquals(EphemraObserver.AbandonedHeartbeatCompleted.Matched.MATCHED, late.matched());
    assertTrue(late.renewed());
    assertFalse(late.completedAfterDeadline());
    assertEquals(Duration.ofMillis(3_500), late.sinceSent());
  }

  /**
   * As above, but the heartbeat sent at 3 s takes 4.5 s: it updates the row at 7.5 s, after the 7 s deadline, at
   * which the instance was lost. Expiry is final: the late success renews nothing.
   */
  @Test
  void anAbandonedHeartbeatThatUpdatesTheRowAfterTheDeadlineDoesntReviveTheInstance() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess a = defaultsProcess(observer);
    Recorder recorder = new Recorder();
    NodeRuntime node = defaultNode(a, recorder, 0.5);
    String first = node.currentNodeId();

    a.connection.heartbeatLatencies.add(Duration.ofMillis(4_500));
    a.connection.heartbeatLatencies.add(Duration.ofMillis(2_017));
    advanceSeconds(8.5);

    assertEquals(List.of("established " + first, "lost " + first + " ABANDON"), recorder.events.subList(0, 2));
    assertEquals(
        List.of(new EphemraObserver.Lost(first, LossReason.ABANDON, Duration.ofSeconds(7))),
        observer.of(EphemraObserver.Lost.class));
    List<EphemraObserver.AbandonedHeartbeatCompleted> completed =
        observer.of(EphemraObserver.AbandonedHeartbeatCompleted.class);
    assertFalse(completed.isEmpty());
    completed.forEach(done -> assertFalse(done.renewed(), done.toString()));
  }

  /**
   * Every heartbeat is held: the one at 3 s is abandoned at 6 s, its retry at the deadline, and the instance is lost
   * at 7 s, 7 s after its insert was sent. When both complete, successfully, after that deadline, the lost instance
   * stays lost: expiry is final.
   */
  @Test
  void heartbeatsSucceedingAfterTheDeadlineNeverRenewTheExpiredInstance() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess a = defaultsProcess(observer);
    Recorder recorder = new Recorder();
    NodeRuntime node = defaultNode(a, recorder, 0.5);
    String first = node.currentNodeId();

    a.connection.holdHeartbeats = true;
    advanceSeconds(10.5);
    assertEquals(List.of("established " + first, "lost " + first + " ABANDON"), recorder.events.subList(0, 2));
    assertEquals(
        List.of(new EphemraObserver.Lost(first, LossReason.ABANDON, Duration.ofSeconds(7))),
        observer.of(EphemraObserver.Lost.class));

    a.connection.holdHeartbeats = false;
    a.connection.releaseHeld();
    sim.runReady();
    assertFalse(node.isCurrent(first));
    List<EphemraObserver.AbandonedHeartbeatCompleted> completed =
        observer.of(EphemraObserver.AbandonedHeartbeatCompleted.class);
    assertEquals(2, completed.size(), completed.toString());
    for (EphemraObserver.AbandonedHeartbeatCompleted done : completed) {
      assertTrue(done.succeeded());
      assertTrue(done.completedAfterDeadline());
    }
    advanceSeconds(10);
    assertFalse(node.isCurrent(first));
    assertEquals(1, observer.of(EphemraObserver.Lost.class).size());
  }

  /**
   * The insert, sent at 0 s, completes at 2 s: the validity counts from 0 s, and so does the schedule. The first
   * heartbeat is at 3 s, with 4 s left, not at 5 s with 2 s left.
   */
  @Test
  void theFirstHeartbeatIsHAfterTheInsertWasSent() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess a = defaultsProcess(observer);
    a.connection.holdInserts = true;
    Recorder recorder = new Recorder();
    long start = sim.nanoTime();
    NodeRuntime node = a.start(false, recorder);
    advanceSeconds(2);
    a.connection.holdInserts = false;
    a.connection.releaseHeld();
    sim.runReady();
    assertNotNull(node.currentNodeId());

    advanceSeconds(7.5);

    assertEquals(List.of(3.0, 6.0, 9.0), seconds(a.connection.heartbeatSendTimes, start));
    assertEquals(S4, observer.of(EphemraObserver.Heartbeat.class).get(0).validityAtSend());
  }

  /** Closed while waiting for the next heartbeat, then while one is in flight: no further heartbeat is sent. */
  @Test
  void closeEndsTheScheduleAtOnce() {
    for (boolean inFlight : new boolean[] {false, true}) {
      RecordingEphemraObserver observer = new RecordingEphemraObserver();
      SimProcess a = defaultsProcess(observer);
      Recorder recorder = new Recorder();
      NodeRuntime node = defaultNode(a, recorder, 0.5);
      String first = node.currentNodeId();
      if (inFlight) {
        a.connection.heartbeatLatencies.add(Duration.ofMillis(2500));
      }
      advanceSeconds(inFlight ? 4 : 4.5);
      int sent = a.connection.heartbeatsSent.get();

      CompletableFuture<Void> closed = node.close();
      sim.runReady();
      assertTrue(closed.isDone(), "in flight: " + inFlight);
      assertEquals(List.of("established " + first, "lost " + first + " CLOSED"), recorder.events);
      advanceSeconds(10);
      assertEquals(sent, a.connection.heartbeatsSent.get(), "in flight: " + inFlight);
      if (inFlight) {
        assertEquals(
            EphemraObserver.Heartbeat.Decision.CLOSED,
            observer.of(EphemraObserver.Heartbeat.class).get(0).decision());
      }
    }
  }

  private static long millis(Duration duration) {
    return Math.round(duration.toNanos() / 1e6);
  }

  /** Send times, in seconds since {@code start}, to the millisecond: a wait of zero is scheduled 1 ns ahead. */
  private static List<Double> seconds(List<Long> nanos, long start) {
    return nanos.stream().map(t -> Math.round((t - start) / 1e6) / 1e3).toList();
  }

  @Test
  void failedAttemptsAreRetriedWithBackoff() {
    SimProcess a = new SimProcess("A");
    a.connection.connected = false;
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);

    // Attempts at 0, then after 1, 2, 4, 5, 5 seconds (H doubling up to N)
    assertEquals(1, recorder.failures.size());
    double[] attemptTimes = {1, 3, 7, 12, 17};
    double now = 0;
    for (int i = 0; i < attemptTimes.length; i++) {
      advanceSeconds(attemptTimes[i] - now - 0.1);
      assertEquals(i + 1, recorder.failures.size(), "before attempt at " + attemptTimes[i]);
      advanceSeconds(0.2);
      assertEquals(i + 2, recorder.failures.size(), "after attempt at " + attemptTimes[i]);
      now = attemptTimes[i] + 0.1;
    }
    assertTrue(recorder.events.isEmpty(), "nothing was established, so nothing is lost");
    assertFalse(node.established().isDone());

    a.connection.connected = true;
    advanceSeconds(5);
    assertEquals(1, recorder.established.size());
    assertEquals("ACTIVE", store.status(node.established().join()));
  }

  @Test
  void hungQueriesDoNotDelayTheLossDeadline() {
    new SimProcess("A").voter();
    SimProcess b = new SimProcess("B");
    Recorder recorder = new Recorder();
    NodeRuntime node = b.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    // B's queries now never complete
    b.connection.hang = true;
    advanceSeconds(3.7);
    assertEquals(1, recorder.events.size());
    advanceSeconds(0.2);
    assertEquals(List.of("established " + first, "lost " + first + " ABANDON"), recorder.events);

    // The database recovers, but the hung heartbeats keep their connections until the idle timeout closes them
    b.connection.hang = false;
    b.connection.closeIdleConnections();
    advanceSeconds(10);
    assertEquals(2, recorder.established.size());
  }

  @Test
  void abandonedHeartbeatsAreBoundedAndWithholdNewOperationsUntilTheyComplete() {
    new SimProcess("A").voter();
    SimProcess b = new SimProcess("B");
    Recorder recorder = new Recorder();
    NodeRuntime node = b.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    // Every heartbeat from now on gets stuck on its connection
    b.connection.heartbeatsToHang.set(1000);
    int heartbeats = b.connection.heartbeatsSent.get();
    int inserts = b.connection.insertsSent.get();
    advanceSeconds(8);

    // The heartbeats at 3s and 4s are abandoned, and still running; the next ones are withheld, and so is every
    // attempt to establish a new instance after the loss, which fails at once and backs off
    assertEquals(heartbeats + 2, b.connection.heartbeatsSent.get());
    assertEquals(inserts, b.connection.insertsSent.get(), "no insert while 2 operations are outstanding");
    assertEquals(List.of("established " + first, "lost " + first + " ABANDON"), recorder.events);
    assertFalse(recorder.failures.isEmpty());
    recorder.failures.forEach(error -> assertInstanceOf(RejectedExecutionException.class, error));
    AbandonedOperations abandoned = node.abandonedHeartbeatOperations();
    assertEquals(2, abandoned.outstanding());
    assertEquals(2, abandoned.abandoned());
    assertTrue(abandoned.withheld() >= 1 + recorder.failures.size());

    // The idle timeout closes the stuck connections: their heartbeats fail, and the node comes back
    b.connection.heartbeatsToHang.set(0);
    b.connection.closeIdleConnections();
    assertEquals(0, node.abandonedHeartbeatOperations().outstanding());
    advanceSeconds(6);
    assertEquals(2, recorder.established.size());
    assertEquals(node.currentNodeId(), recorder.last());
  }

  @Test
  void aHungHeartbeatIsRetriedBeforeTheDeadline() {
    new SimProcess("A").voter();
    SimProcess b = new SimProcess("B");
    Recorder recorder = new Recorder();
    NodeRuntime node = b.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    // The heartbeat at 3s hangs, like a stuck connection. It's abandoned after H, at 4s, and the retry goes
    // through, well before the loss deadline at 2 + (N - safetyMargin) = 6s
    b.connection.heartbeatsToHang.set(1);
    long version = store.row(first).version;
    advanceSeconds(6);

    assertEquals(List.of("established " + first), recorder.events);
    assertEquals(first, node.currentNodeId());
    assertTrue(store.row(first).version > version + 3, "the node keeps heartbeating");
  }

  @Test
  void aFrozenNodesInstanceIsntCurrentPastItsDeadlineBeforeTheLossIsReported() {
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    assertTrue(node.isCurrent(first));
    // The last successful heartbeat was sent at 2s; the deadline is at 2 + (N - safetyMargin) = 6s
    assertEquals(Duration.ofMillis(3800), node.remainingValidity());

    // Frozen past the deadline: the loss isn't reported yet, but the instance isn't current any more
    a.crash();
    advanceSeconds(4);
    assertEquals(List.of("established " + first), recorder.events);
    assertFalse(node.isCurrent(first));
    assertNull(node.currentNodeId());
    assertEquals(Duration.ZERO, node.remainingValidity());
    CompletableFuture<String> established = node.established();
    assertFalse(established.isDone(), "it waits for the next instance rather than the expired one");

    // On resume the loss is reported, and the node continues with a new instance
    a.resume();
    assertEquals(List.of("established " + first, "lost " + first + " ABANDON"), recorder.events.subList(0, 2));
    assertTrue(node.isCurrent(recorder.last()));
    assertEquals(recorder.last(), established.join());
  }

  @Test
  void aHeartbeatSuccessHandledPastTheDeadlineDoesntMakeTheInstanceCurrentAgain() {
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    // The last successful heartbeat is sent at 2s: the deadline is at 6s. The one sent at 3s is slow
    advanceSeconds(2.5);
    a.connection.holdHeartbeats = true;
    advanceSeconds(1);
    // The process freezes, so the attempt's timeout doesn't fire, and the deadline passes
    a.crash();
    advanceSeconds(2.7);
    assertFalse(node.isCurrent(first));

    // The heartbeat sent at 3s succeeds now, at 6.2s. It would move the deadline to 7s, but expiry is final
    a.connection.holdHeartbeats = false;
    a.connection.releaseHeld();
    assertFalse(node.isCurrent(first));
    assertNull(node.currentNodeId());

    a.resume();
    assertEquals(List.of("established " + first, "lost " + first + " ABANDON"), recorder.events.subList(0, 2));
  }

  /**
   * EPH-28: the voter's wait for establishment times out at {@code T}, and the insert completes right after, before
   * the wait's next round. The establishment must be delivered to the voter once: a second delivery reaches a wait
   * that expects only loss or close, and fails the node.
   */
  @Test
  void anInsertCompletingRightAfterTheVotersWaitTimedOutStartsVotingOnce() {
    SimProcess a = new SimProcess("A", Duration.ZERO, EphemraConfig.DEFAULTS);
    a.connection.holdInserts = true;
    Recorder recorder = new Recorder();
    NodeRuntime voter = a.start(true, recorder);
    // At T = 2s, scheduled after the voter's wait timer, so it runs right after the timeout
    ScheduledFuture<?> unused =
        a.scheduler.schedule(
            () -> {
              a.connection.holdInserts = false;
              a.connection.releaseHeld();
            },
            2,
            TimeUnit.SECONDS);

    advanceSeconds(4.1);

    assertTrue(recorder.nodeFailures.isEmpty(), recorder.nodeFailures.toString());
    assertNotNull(voter.currentNodeId());
    assertTrue(a.connection.readsSent.get() > 0, "the voter doesn't vote");
  }

  @Test
  void anInsertHandledAfterTheLossDeadlineIsntEstablished() {
    SimProcess a = new SimProcess("A");
    a.connection.holdInserts = true;
    Recorder recorder = new Recorder();
    a.start(false, recorder);

    // The process freezes, like in a long GC pause, and the insert completes at 10s, long after the loss deadline
    // at 4s, before the frozen process's timeout has fired
    advanceSeconds(1);
    a.crash();
    advanceSeconds(9);
    a.connection.holdInserts = false;
    a.connection.releaseHeld();
    a.resume();

    // Voters could have deleted the row by now: the attempt counts as failed, and is retried with a new instance
    assertTrue(recorder.established.isEmpty(), recorder.events.toString());
    assertEquals(1, recorder.failures.size());
    advanceSeconds(5);
    assertEquals(1, recorder.established.size());
  }

  @Test
  void closeAfterTheInsertWonTheWaitButBeforePublicationWins() {
    new SimProcess("A").voter();
    SimProcess b = new SimProcess("B");
    b.connection.holdInserts = true;
    Recorder recorder = new Recorder();
    AtomicBoolean closeOnClockRead = new AtomicBoolean();
    AtomicReference<NodeRuntime> self = new AtomicReference<>();
    AtomicReference<CompletableFuture<Void>> closed = new AtomicReference<>();
    NodeRuntime node =
        (NodeRuntime)
            b.nodes()
                .listener(recorder)
                .nanoTime(
                    () -> {
                      if (closeOnClockRead.getAndSet(false)) {
                        closed.set(self.get().close());
                      }
                      return sim.nanoTime();
                    })
                .start();
    self.set(node);
    sim.runReady();
    CompletableFuture<String> established = node.established();
    advanceSeconds(0.5);

    // The insert succeeds and wins the wait. Its transit first reads the clock, to check the deadline: the
    // application closes the node right then, as another thread could, before the instance is published
    closeOnClockRead.set(true);
    b.connection.holdInserts = false;
    b.connection.releaseHeld();
    assertFalse(closeOnClockRead.get(), "closed inside the transit, after the insert won the wait");
    sim.runReady();

    // Close wins: the instance is never published, and its row is left for the voters
    assertEquals(List.of(), recorder.events);
    assertTrue(closed.get().isDone() && !closed.get().isCompletedExceptionally());
    assertTrue(established.isCompletedExceptionally());
    assertNull(node.currentNodeId());
    List<String> rows = store.nodeIdsOwnedBy("B");
    assertEquals(1, rows.size(), "the insert committed");
    assertFalse(node.isCurrent(rows.get(0)));
    advanceSeconds(10);
    assertEquals("DELETED", store.status(rows.get(0)));
    assertEquals(List.of(), recorder.events);
  }

  @Test
  void heartbeatsCompletingAfterTheDeadlineDontDisturbTheNode() {
    new SimProcess("A").voter();
    // Room for the 3 slow heartbeats, and the next insert, so they can complete while the next instance runs
    SimProcess b = new SimProcess("B", Duration.ZERO, CONFIG.toBuilder().maxAbandonedOperations(4).build());
    Recorder recorder = new Recorder();
    NodeRuntime node = b.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    // The heartbeat sent at 3s is slower than the deadline: the instance is lost at 6s while it's in flight,
    // and a new one is established right away
    b.connection.holdHeartbeats = true;
    advanceSeconds(3.9);
    String second = node.currentNodeId();
    assertNotNull(second);
    assertEquals(
        List.of("established " + first, "lost " + first + " ABANDON", "established " + second),
        recorder.events);

    // The abandoned heartbeat now completes; the node must not mistake it for anything it waits for
    b.connection.holdHeartbeats = false;
    b.connection.releaseHeld();
    long version = store.row(second).version;
    advanceSeconds(10);
    assertEquals(second, node.currentNodeId());
    assertEquals(3, recorder.events.size());
    assertEquals("ACTIVE", store.status(second));
    assertTrue(store.row(second).version >= version + 9, "the node keeps heartbeating");
  }

  @Test
  void closeDuringWrapUpWaitsForTheWrapUp() {
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    CompletableFuture<Void> wrapUp = new CompletableFuture<>();
    recorder.wrapUp = id -> wrapUp;
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    store.forceDelete(first);
    advanceSeconds(1);
    assertEquals(List.of("established " + first, "lost " + first + " RECORD_NOT_FOUND"), recorder.events);

    CompletableFuture<Void> closed = node.close();
    advanceSeconds(1);
    assertFalse(closed.isDone(), "close waits for the wrap-up of the lost instance");

    wrapUp.complete(null);
    sim.runReady();
    assertTrue(closed.isDone());
    assertEquals(1, recorder.established.size(), "a closed node isn't re-established");
  }

  /**
   * EPH-32: withdrawal starts at the request. Right after {@code close()}, before the Flows have run to process it,
   * no validity API vouches for the instance; the listener's wrap-up still gets its id.
   */
  @Test
  void closeWithdrawsTheInstanceBeforeShutdownCompletes() {
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    CompletableFuture<Void> wrapUp = new CompletableFuture<>();
    recorder.wrapUp = id -> wrapUp;
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();
    assertNotNull(first);
    CompletableFuture<String> before = node.established();
    advanceSeconds(1.5);
    assertTrue(node.isCurrent(first));

    CompletableFuture<Void> closed = node.close();
    // Pending: the Flows haven't processed the close, and the instance's loss isn't reported yet
    assertFalse(closed.isDone());
    assertEquals(List.of("established " + first), recorder.events);
    assertNull(node.currentNodeId());
    assertFalse(node.isCurrent(first));
    assertEquals(Duration.ZERO, node.remainingValidity());
    CompletableFuture<String> after = node.established();
    assertTrue(after.isCompletedExceptionally(), "a new caller isn't given the old id");
    assertEquals(first, before.join(), "an earlier event stays what it was");

    // The wrap-up gets the id, and shutdown waits for it; the instance stays withdrawn meanwhile
    sim.runReady();
    assertEquals(List.of("established " + first, "lost " + first + " CLOSED"), recorder.events);
    assertFalse(closed.isDone());
    assertNull(node.currentNodeId());
    assertTrue(node.established().isCompletedExceptionally());
    wrapUp.complete(null);
    sim.runReady();
    assertTrue(closed.isDone() && !closed.isCompletedExceptionally());
    advanceSeconds(10);
    assertEquals(1, recorder.established.size(), "a closed node isn't re-established");
  }

  /**
   * EPH-32, with no instance established: once close is requested while an insert is in flight, no validity API
   * vouches for a node, and the insert, when it completes, isn't published.
   */
  @Test
  void establishedFailsAtOnceAfterCloseWhileEstablishing() {
    SimProcess a = new SimProcess("A");
    a.connection.holdInserts = true;
    Recorder recorder = new Recorder();
    NodeRuntime node = (NodeRuntime) a.nodes().listener(recorder).start();
    sim.runReady();
    CompletableFuture<String> before = node.established();
    assertFalse(before.isDone());

    CompletableFuture<Void> closed = node.close();
    assertTrue(node.established().isCompletedExceptionally());
    assertNull(node.currentNodeId());
    assertEquals(Duration.ZERO, node.remainingValidity());

    a.connection.holdInserts = false;
    a.connection.releaseHeld();
    sim.runReady();
    assertTrue(before.isCompletedExceptionally(), "an earlier wait fails once the node has stopped");
    assertTrue(closed.isDone() && !closed.isCompletedExceptionally());
    assertEquals(List.of(), recorder.events);
  }

  @Test
  void nodeExpiredWhileHealthyIsReportedLostAndReplaced() {
    SimProcess a = new SimProcess("A");
    new SimProcess("B").voter();
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    store.forceDelete(first);
    advanceSeconds(1);

    List<Anomaly> reported = anomalies(Anomaly.Type.EXPIRED_WHILE_HEALTHY);
    assertEquals(1, reported.size());
    assertEquals(first, reported.get(0).nodeId());
    String second = recorder.last();
    assertNotEquals(first, second);
    assertEquals(
        List.of("established " + first, "lost " + first + " RECORD_NOT_FOUND", "established " + second),
        recorder.events);
    assertEquals("ACTIVE", store.status(second));
  }

  @Test
  void voterWhoseInstanceIsExpiredStopsVotingAndVotesAsANewOne() {
    SimProcess a = new SimProcess("A");
    new SimProcess("B").voter();
    NodeRuntime va = a.voter();
    String first = va.currentNodeId();

    advanceSeconds(2.2);
    store.forceDelete(first);
    advanceSeconds(1);

    assertTrue(va.isVotingNow());
    assertNotEquals(first, va.currentNodeId());
    assertEquals("ACTIVE", store.status(va.currentNodeId()));
    assertEquals(1, anomalies(Anomaly.Type.EXPIRED_WHILE_HEALTHY).size());
    advanceSeconds(1);
    assertTrue(va.lastLiveVoters().contains(va.currentNodeId()));
    assertFalse(va.lastLiveVoters().contains(first));
  }

  @Test
  void newInstanceWaitsForTheListenersWrapUp() {
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    CompletableFuture<Void> wrapUp = new CompletableFuture<>();
    recorder.wrapUp = id -> wrapUp;
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    store.forceDelete(first);
    advanceSeconds(2);
    assertEquals(List.of("established " + first, "lost " + first + " RECORD_NOT_FOUND"), recorder.events);
    assertNull(node.currentNodeId());

    wrapUp.complete(null);
    sim.runReady();
    assertEquals(2, recorder.established.size());
    assertNotEquals(first, recorder.last());
  }

  @Test
  void byDefaultANewInstanceWaitsForTheWrapUpPastWrapUpTimeout() {
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    CompletableFuture<Void> wrapUp = new CompletableFuture<>();
    recorder.wrapUp = id -> wrapUp;
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    store.forceDelete(first);
    // wrapUpTimeout is 3s: the node keeps waiting, so the old and the new instance's logic don't overlap
    advanceSeconds(20);
    assertEquals(List.of("established " + first, "lost " + first + " RECORD_NOT_FOUND"), recorder.events);
    assertNull(node.currentNodeId());

    wrapUp.complete(null);
    sim.runReady();
    assertEquals(2, recorder.established.size());
  }

  @Test
  void aFailedWrapUpIsReportedAndTheNodeGoesOn() {
    List<String> warnings = new ArrayList<>();
    Handler handler =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            warnings.add(record.getMessage());
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    Logger logger = Logger.getLogger("com.flower.ephemra");
    logger.addHandler(handler);
    try {
      SimProcess a = new SimProcess("A");
      Recorder recorder = new Recorder();
      recorder.wrapUp = id -> CompletableFuture.failedFuture(new IllegalStateException("shutdown failed"));
      NodeRuntime node = a.node(recorder);
      String first = node.currentNodeId();

      advanceSeconds(2.2);
      store.forceDelete(first);
      advanceSeconds(1);

      assertTrue(
          warnings.stream().anyMatch(w -> w.contains("onLost wrap-up of node " + first + " failed")),
          warnings.toString());
      assertEquals(2, recorder.established.size());
    } finally {
      logger.removeHandler(handler);
    }
  }

  @Test
  void withContinueAWrapUpIsBoundedByWrapUpTimeout() {
    SimProcess a = new SimProcess("A", Duration.ZERO, CONTINUE_AFTER_WRAP_UP_TIMEOUT);
    Recorder recorder = new Recorder();
    recorder.wrapUp = id -> new CompletableFuture<>();
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    store.forceDelete(first);
    // The heartbeat at 3s finds it deleted; wrapUpTimeout is 3s
    advanceSeconds(3.6);
    assertEquals(1, recorder.established.size());
    advanceSeconds(0.4);
    assertEquals(2, recorder.established.size());
  }

  @Test
  void markOnAHealthyVoterIsReportedOnceAndStopsCountingWhenStale() {
    SimProcess a = new SimProcess("A");
    NodeRuntime va = a.voter();
    String aVoter = va.currentNodeId();
    // A faulty marker; a mark exists only while its marker's node does
    String someone = new SimProcess("S").node();

    advanceSeconds(2.2);
    long version = store.row(aVoter).version;
    assertTrue(store.upsertMark(new NodeMark(aVoter, someone, version, 5000, sim.realNow())).join());
    advanceSeconds(0.5);

    List<Anomaly> reported = anomalies(Anomaly.Type.MARKED_WHILE_HEALTHY);
    assertEquals(1, reported.size());
    assertEquals(aVoter, reported.get(0).nodeId());
    assertEquals(someone, reported.get(0).suspectNodeId());

    // The next heartbeat makes the mark stale: it's no longer reported, and stays until either node is deleted
    advanceSeconds(10);
    assertEquals(1, anomalies(Anomaly.Type.MARKED_WHILE_HEALTHY).size());
    assertEquals(1, store.marks().size());
    assertEquals("ACTIVE", store.status(aVoter));
  }

  @Test
  void futureHeartbeatTimestampIsReportedOnceButDoesntBlockTheDelete() {
    new SimProcess("A").voter();
    new SimProcess("B").voter();
    SimProcess d = new SimProcess("D", Duration.ofMinutes(1), CONFIG);
    String dVoter = d.voter().currentNodeId();

    advanceSeconds(2);
    d.crash();
    advanceSeconds(20);

    // Wall clocks never decide: D's clock being a minute ahead doesn't keep it alive
    assertEquals("DELETED", store.status(dVoter));
    List<Anomaly> reported = anomalies(Anomaly.Type.FUTURE_TIMESTAMP);
    assertEquals(2, reported.size(), "once by A's voter and once by B's: " + reported);
    for (Anomaly anomaly : reported) {
      assertEquals(dVoter, anomaly.nodeId());
      assertEquals(dVoter, anomaly.suspectNodeId());
    }
  }

  @Test
  void markInconsistentWithHeartbeatTimeIsReportedButDoesntBlockTheDelete() {
    // A's clock is a minute behind, so its voter's marks claim a stall that ended before the heartbeat
    String aVoter = new SimProcess("A", Duration.ofMinutes(-1), CONFIG).voter().currentNodeId();
    new SimProcess("B").voter();
    SimProcess c = new SimProcess("C");
    String cVoter = c.voter().currentNodeId();

    advanceSeconds(2);
    c.crash();
    advanceSeconds(20);

    // Wall clocks never decide: A's clock being a minute behind doesn't keep C alive
    assertEquals("DELETED", store.status(cVoter));
    List<Anomaly> reported = anomalies(Anomaly.Type.MARK_TIME_MISMATCH);
    assertFalse(reported.isEmpty());
    for (Anomaly anomaly : reported) {
      assertEquals(aVoter, anomaly.suspectNodeId());
      assertEquals(cVoter, anomaly.nodeId());
    }
  }

  @Test
  void aMarkThatFailsDoesntStopTheTick() {
    SimProcess a = new SimProcess("A");
    NodeRuntime voter = a.voter();
    SimProcess c = new SimProcess("C");
    String first = c.node();
    String second = c.node();

    advanceSeconds(2);
    c.crash();
    // A alone is the quorum. One of its two marks fails: it still writes the other, and deletes that node
    a.connection.marksToFail.set(1);
    while (deleted.isEmpty()) {
      advanceSeconds(0.1);
    }
    assertEquals(1, deleted.size());
    assertEquals(0, a.connection.marksToFail.get());

    SweepHealth failedTick = voter.sweepHealth();
    assertEquals(1, failedTick.failedMarks());
    assertEquals(1, failedTick.marksWritten());
    assertEquals(1, failedTick.deletes());
    assertEquals(1, failedTick.consecutiveFailedTicks(), "the tick with the failed mark didn't complete");

    // The next tick marks the other node again, and deletes it
    advanceSeconds(1);
    assertEquals(Set.of(first, second), Set.copyOf(deleted.stream().map(DeletedNode::nodeId).toList()));
    SweepHealth recovered = voter.sweepHealth();
    assertEquals(2, recovered.deletes());
    assertEquals(0, recovered.consecutiveFailedTicks());
    assertEquals(0, recovered.failedReads());
  }

  @Test
  void aHungSweepReadBlocksFreshPlansUntilItSettles() {
    SimProcess a = new SimProcess("A");
    a.voter();
    SimProcess c = new SimProcess("C");
    String cNode = c.node();

    advanceSeconds(1);
    // A's next read hangs, like on a stuck connection, while its heartbeats go through
    a.connection.readsToHang.set(1);
    c.crash();
    advanceSeconds(10);
    assertEquals("ACTIVE", store.status(cNode));
    a.connection.closeIdleConnections();
    advanceSeconds(10);

    assertEquals("DELETED", store.status(cNode));
  }

  @Test
  void abandonedSweepReadsAreBoundedSeparatelyFromHeartbeats() {
    SimProcess a = new SimProcess("A");
    NodeRuntime voter = a.voter();
    String aNode = voter.currentNodeId();
    SimProcess c = new SimProcess("C");
    String cNode = c.node();

    advanceSeconds(1);
    // Every read of A's gets stuck on its connection
    a.connection.readsToHang.set(1000);
    int reads = a.connection.readsSent.get();
    c.crash();
    advanceSeconds(12);

    // One read is abandoned and still running; the next ones are withheld, so nothing is deleted. A's own
    // heartbeats have a budget of their own, and go on
    assertEquals(reads + 1, a.connection.readsSent.get());
    AbandonedOperations abandoned = voter.abandonedSweepOperations();
    assertEquals(1, abandoned.outstanding());
    assertTrue(abandoned.withheld() > 0);
    assertEquals("ACTIVE", store.status(cNode));
    assertEquals(aNode, voter.currentNodeId());
    assertEquals(0, voter.abandonedHeartbeatOperations().abandoned());

    // The idle timeout closes the stuck connections; the sweep reads again, and expires C
    a.connection.readsToHang.set(0);
    a.connection.closeIdleConnections();
    advanceSeconds(10);
    assertEquals("DELETED", store.status(cNode));
    assertEquals(0, voter.abandonedSweepOperations().outstanding());
  }

  @Test
  void heartbeatingVotersWhoseSweepsFailCantDeleteAloneAndAreObservablyDegraded() {
    List<String> logs = new ArrayList<>();
    Handler handler =
        new Handler() {
          @Override
          public void publish(LogRecord record) {
            logs.add(record.getMessage());
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    Logger logger = Logger.getLogger("com.flower.ephemra");
    logger.addHandler(handler);
    try {
      SimProcess a = new SimProcess("A");
      SimProcess b = new SimProcess("B");
      SimProcess c = new SimProcess("C");
      NodeRuntime va = a.voter();
      NodeRuntime vb = b.voter();
      NodeRuntime vc = c.voter();
      Set<String> voters = ids(va, vb, vc);
      SimProcess d = new SimProcess("D");
      String worker = d.node();

      advanceSeconds(1);
      // A's snapshot reads fail at once; B's first hangs and subsequent reads are withheld. Their heartbeats go on
      a.connection.readsFail = true;
      b.connection.readsToHang.set(1000);
      d.crash();
      advanceSeconds(20);

      // A and B count in the quorum of 2, but only C votes: the dead worker stays
      assertEquals("ACTIVE", store.status(worker), "one vote can't delete it");
      assertEquals(voters, ids(va, vb, vc), "every voter heartbeats, and looks healthy");
      for (NodeRuntime degraded : List.of(va, vb)) {
        SweepHealth health = degraded.sweepHealth();
        assertTrue(health.votingNow());
        assertTrue(health.sinceLastSnapshot().compareTo(Duration.ofSeconds(19)) >= 0, health.toString());
        assertTrue(health.sinceLastCompletedTick().compareTo(Duration.ofSeconds(19)) >= 0, health.toString());
        assertTrue(health.consecutiveFailedTicks() > 5, health.toString());
        assertTrue(health.failedReads() >= health.consecutiveFailedTicks(), health.toString());
        assertEquals(0, health.marksWritten());
      }
      SweepHealth healthy = vc.sweepHealth();
      assertTrue(healthy.sinceLastCompletedTick().compareTo(Duration.ofSeconds(1)) < 0, healthy.toString());
      assertEquals(0, healthy.consecutiveFailedTicks());
      assertTrue(healthy.marksWritten() >= 1, healthy.toString());
      assertEquals(0, healthy.deletes());
      for (String entity : List.of("A", "B")) {
        assertEquals(
            1,
            logs.stream()
                .filter(m -> m.contains("voting node of " + entity + " hasn't completed a tick"))
                .filter(m -> m.contains("voting capacity may be degraded"))
                .count(),
            logs.toString());
      }
      assertTrue(logs.stream().noneMatch(m -> m.contains("voting node of C hasn't")));

      // A's reads work again: once it has seen the worker stalled itself, its vote makes 2, and one delete commits
      a.connection.readsFail = false;
      advanceSeconds(10);
      assertEquals("DELETED", store.status(worker));
      assertEquals(1, deleted.stream().filter(n -> n.nodeId().equals(worker)).count());
      assertEquals(1, va.sweepHealth().deletes() + vc.sweepHealth().deletes());
      assertEquals(0, va.sweepHealth().consecutiveFailedTicks());
      assertTrue(va.sweepHealth().marksWritten() >= 1);
      assertTrue(logs.stream().anyMatch(m -> m.contains("voting node of A completes its ticks again")));
      assertTrue(vb.sweepHealth().consecutiveFailedTicks() > 5, "B is still degraded");
    } finally {
      logger.removeHandler(handler);
    }
  }

  // EPH-35: writes waiting on locks must leave room for fresh observations.
  @Test
  void fullWriteSlotsStillAllowDetectionOfANewStall() {
    SimProcess a = new SimProcess("A");
    NodeRuntime voter = a.voter();
    SimProcess slow = new SimProcess("slow");
    a.connection.lockWait = Duration.ofHours(1);
    a.connection.lockedDeletes.addAll(List.of(slow.node(), slow.node()));
    advanceSeconds(1);
    slow.crash();
    advanceSeconds(11);
    assertEquals(2, voter.abandonedSweepOperations().outstanding());

    SimProcess c = new SimProcess("C");
    String target = c.node();
    advanceSeconds(1);
    assertEquals(0, voter.sweepHealth().failedMarks());
    c.crash();
    advanceSeconds(6.5);

    // Only C needs a mark. With both deletes still running, its first attempted mark is withheld.
    assertEquals(0, voter.sweepHealth().failedReads());
    assertTrue(voter.sweepHealth().failedMarks() > 0);
    assertFalse(a.connection.marksSentFor.contains(target));
    assertEquals(2, voter.abandonedSweepOperations().outstanding());
  }

  @Test
  void snapshotsContinueWhileTwoSlowDeletesAreRepeatedlyRetried() {
    SimProcess a = new SimProcess("A");
    NodeRuntime voter = a.voter();
    SimProcess slow = new SimProcess("slow");
    a.connection.lockedDeletes.addAll(List.of(slow.node(), slow.node()));
    advanceSeconds(1);
    slow.crash();
    Duration longest = longestSnapshotGap(voter);
    assertTrue(a.connection.deletesSentFor.size() >= 6);
    assertEquals(Duration.ofMillis(4500), longest, "two 2 s waits and a 500 ms tick interval");
  }

  @Test
  void aSlotCanBeReusedWithinOneTick() {
    SimProcess a = new SimProcess("A");
    NodeRuntime voter = a.voter();
    SimProcess slow = new SimProcess("slow");
    // The first delete settles while the second is awaited, leaving room for the third.
    a.connection.lockWait = Duration.ofSeconds(3);
    a.connection.lockedDeletes.addAll(List.of(slow.node(), slow.node(), slow.node()));
    advanceSeconds(1);
    slow.crash();
    assertEquals(Duration.ofMillis(6500), longestSnapshotGap(voter));
  }

  private Duration longestSnapshotGap(NodeRuntime voter) {
    // Sample faster than T so we see every successful snapshot. Reads complete immediately here.
    Instant last = sim.realNow().minus(voter.sweepHealth().sinceLastSnapshot());
    Duration longest = Duration.ZERO;
    for (int i = 0; i < 400; i++) {
      advanceSeconds(0.1);
      Instant snapshot = sim.realNow().minus(voter.sweepHealth().sinceLastSnapshot());
      Duration gap = Duration.between(last, snapshot);
      if (gap.compareTo(longest) > 0) {
        longest = gap;
      }
      last = snapshot;
    }
    assertEquals(0, voter.sweepHealth().failedReads());
    return longest;
  }

  @Test
  void abandonedReadAndWritesHaveIndependentLimitsAndCombinedCounts() {
    SimProcess a = new SimProcess("A");
    NodeRuntime voter = a.voter();
    SimProcess slow = new SimProcess("slow");
    a.connection.lockWait = Duration.ofHours(1);
    a.connection.lockedDeletes.addAll(List.of(slow.node(), slow.node()));
    advanceSeconds(1);
    slow.crash();
    advanceSeconds(11);
    assertEquals(new AbandonedOperations(2, 2, 0), voter.abandonedSweepOperations());

    int reads = a.connection.readsSent.get();
    a.connection.readsToHang.set(1);
    advanceSeconds(5);
    assertEquals(reads + 1, a.connection.readsSent.get());
    AbandonedOperations totals = voter.abandonedSweepOperations();
    assertEquals(3, totals.outstanding());
    assertEquals(3, totals.abandoned());
    assertTrue(totals.withheld() > 0);

    a.connection.closeIdleConnections();
    advanceSeconds(1);
    assertEquals(2, voter.abandonedSweepOperations().outstanding());
    assertTrue(a.connection.readsSent.get() > reads + 1);
  }

  // EPH-31: the sweep has maxAbandonedOperations (2) slots for writes it stopped waiting for. A target whose
  // mark or delete waits on a row lock (lockWait, 7 s) is abandoned after sweepTimeout (2 s), and holds its slot until
  // the lock wait times out. Slow targets must not keep the slots from the healthy ones for good.

  @Test
  void twoSlowDeletesDontStarveAHealthyOne() {
    SimProcess a = new SimProcess("A");
    a.voter();
    SimProcess c = new SimProcess("C");
    String slow1 = c.node();
    String slow2 = c.node();
    String healthy = c.node();
    a.connection.lockedDeletes.addAll(List.of(slow1, slow2));

    advanceSeconds(1);
    c.crash();
    // Stalled from about 6 s: the slow deletes take both slots by 10.5 s, and the healthy one is withheld. It's next
    // in the queue when the first slow delete's lock wait ends, at about 13.5 s
    advanceSeconds(14);
    assertEquals("DELETED", store.status(healthy));
    assertEquals("ACTIVE", store.status(slow1));
    assertEquals("ACTIVE", store.status(slow2));
  }

  @Test
  void twoSlowMarksDontStarveAHealthyOne() {
    SimProcess a = new SimProcess("A");
    a.voter();
    SimProcess c = new SimProcess("C");
    String slow1 = c.node();
    String slow2 = c.node();
    String healthy = c.node();
    a.connection.lockedMarks.addAll(List.of(slow1, slow2));

    advanceSeconds(1);
    c.crash();
    advanceSeconds(14);
    assertEquals("DELETED", store.status(healthy), "marked, then deleted");
    assertEquals("ACTIVE", store.status(slow1));
    assertEquals("ACTIVE", store.status(slow2));
  }

  @Test
  void slowMarksDontStarveEligibleDeletes() {
    SimProcess a = new SimProcess("A");
    NodeRuntime voter = a.voter();
    SimProcess d = new SimProcess("D");
    String slow1 = d.node();
    String slow2 = d.node();
    SimProcess c = new SimProcess("C");
    String eligible = c.node();
    a.connection.lockedMarks.addAll(List.of(slow1, slow2));

    advanceSeconds(1);
    c.crash();
    d.crash();
    // A's mark on the eligible node is already in place, so it needs only its delete; the slow nodes need marks
    long version =
        store.readEphemeralNodesSnapshot().join().records().stream()
            .filter(record -> record.nodeId().equals(eligible))
            .findFirst()
            .orElseThrow()
            .heartbeatVersion();
    assertTrue(
        store
            .upsertMark(new NodeMark(eligible, voter.currentNodeId(), version, 5_000, sim.realNow()))
            .join());
    advanceSeconds(14);
    assertEquals("DELETED", store.status(eligible));
    assertEquals("ACTIVE", store.status(slow1));
    assertEquals("ACTIVE", store.status(slow2));
  }

  @Test
  void aSlowTargetIsntRetriedWhileItsLastAttemptIsStillRunning() {
    // Slots to spare, so nothing but the running attempt holds a retry back
    SimProcess a = new SimProcess("A", Duration.ZERO, CONFIG.toBuilder().maxAbandonedOperations(4).build());
    a.voter();
    SimProcess c = new SimProcess("C");
    String slowDelete = c.node();
    String slowMark = c.node();
    a.connection.lockedDeletes.add(slowDelete);
    a.connection.lockedMarks.add(slowMark);

    advanceSeconds(1);
    c.crash();
    advanceSeconds(30);
    // Many ticks, each finding both nodes stalled, but each is retried only once its last attempt settled
    assertEquals(1, a.connection.mostRunningOn(slowDelete));
    assertEquals(1, a.connection.mostRunningOn(slowMark));
    long deletes = a.connection.deletesSentFor.stream().filter(slowDelete::equals).count();
    long marks = a.connection.marksSentFor.stream().filter(slowMark::equals).count();
    assertTrue(deletes >= 2 && deletes <= 4, "retried after each lock wait: " + deletes);
    assertTrue(marks >= 2 && marks <= 4, "retried after each lock wait: " + marks);
  }

  @Test
  void newSlowTargetsDontDisplaceAWaitingOne() {
    SimProcess a = new SimProcess("A");
    NodeRuntime voter = a.voter();
    // Two slow targets ahead of the waiting one in snapshot order
    SimProcess s = new SimProcess("S");
    a.connection.lockedDeletes.addAll(List.of(s.node(), s.node()));
    SimProcess c = new SimProcess("C");
    String waiting = c.node();

    advanceSeconds(1);
    s.crash();
    c.crash();
    // Then two more slow targets every 2 s, behind it in snapshot order: more than the 2 slots, each held about 7 s
    // by an abandoned delete, can take. In snapshot order, the earlier slow targets would take every slot they free
    for (int i = 0; i < 15 && !"DELETED".equals(store.status(waiting)); i++) {
      SimProcess more = new SimProcess("S" + i);
      a.connection.lockedDeletes.addAll(List.of(more.node(), more.node()));
      more.crash();
      advanceSeconds(2);
    }
    assertEquals("DELETED", store.status(waiting));
    assertTrue(voter.abandonedSweepOperations().withheld() > 0, "the slots were contended");
  }

  @Test
  void aWithheldTargetThatHeartbeatsAgainIsntDeleted() {
    SimProcess a = new SimProcess("A");
    NodeRuntime voter = a.voter();
    SimProcess c = new SimProcess("C");
    String slow1 = c.node();
    String slow2 = c.node();
    String target = c.node();
    a.connection.lockedDeletes.addAll(List.of(slow1, slow2));

    advanceSeconds(1);
    c.crash();
    // The slow deletes hold both slots, and the target's delete is withheld
    while (voter.abandonedSweepOperations().withheld() == 0) {
      advanceSeconds(0.1);
    }
    assertEquals(List.of(slow1, slow2), a.connection.deletesSentFor);

    // The target heartbeats again, like a node that was only slow; the slots free up meanwhile
    for (int i = 0; i < 30; i++) {
      assertTrue(store.heartbeat(target, sim.realNow()).join());
      advanceSeconds(0.5);
    }
    assertEquals("ACTIVE", store.status(target));
    assertFalse(a.connection.deletesSentFor.contains(target), "no delete from the plan it was withheld from");

    // Once it stalls again, at its new version, it's deleted
    a.connection.lockedDeletes.clear();
    advanceSeconds(20);
    assertEquals("DELETED", store.status(target));
  }

  @Test
  void storeInsertAndDeleteHooksChangeTheEntityWithItsMembership() {
    storeInsertHook =
        (tx, node) -> {
          setStatus(tx, node.ownerEntityId(), "ONLINE");
          return CompletableFuture.completedFuture(null);
        };
    new SimProcess("A").voter();
    SimProcess c = new SimProcess("C");
    String cNode = c.node();
    assertEquals("ONLINE", workerStatus.get("C"));

    c.crash();
    advanceSeconds(10);
    assertEquals("DELETED", store.status(cNode));
    assertEquals("OFFLINE", workerStatus.get("C"));
  }

  @Test
  void aFailingStoreInsertHookRollsTheInsertBackAndTheAttemptIsRetried() {
    AtomicInteger calls = new AtomicInteger();
    storeInsertHook =
        (tx, node) -> {
          setStatus(tx, node.ownerEntityId(), "ONLINE");
          return calls.incrementAndGet() == 1
              ? CompletableFuture.failedFuture(new IllegalStateException("hook failed"))
              : CompletableFuture.completedFuture(null);
        };
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);

    // Rolled back: no row, and no status
    assertNull(node.currentNodeId());
    assertEquals(1, recorder.failures.size());
    assertTrue(store.nodeIdsOwnedBy("A").isEmpty());
    assertNull(workerStatus.get("A"));

    advanceSeconds(1.1);
    assertEquals(List.of(recorder.last()), store.nodeIdsOwnedBy("A"));
    assertEquals("ONLINE", workerStatus.get("A"));
  }

  @Test
  void aHungStoreDeleteHookDoesntStopTheSweep() {
    SimProcess a = new SimProcess("A");
    a.voter();
    SimProcess c = new SimProcess("C");
    String hung = c.node();
    String other = c.node();
    storeDeleteHook =
        (tx, node) -> {
          if (node.nodeId().equals(hung)) {
            return new CompletableFuture<>();
          }
          deleted.add(node);
          return CompletableFuture.completedFuture(null);
        };

    advanceSeconds(1);
    c.crash();
    advanceSeconds(12);
    // The hung delete is abandoned after sweepTimeout, and the sweep goes on with the next candidate
    assertEquals(List.of(other), deleted.stream().map(DeletedNode::nodeId).toList());
    assertEquals("ACTIVE", store.status(hung), "a delete whose hook never completes never commits");

    // ... and keeps sweeping in later ticks
    SimProcess d = new SimProcess("D");
    String dNode = d.node();
    advanceSeconds(1);
    d.crash();
    advanceSeconds(12);
    assertEquals("DELETED", store.status(dNode));
  }

  @Test
  void closeDuringAHungSweepReadCompletes() {
    SimProcess a = new SimProcess("A");
    NodeRuntime voter = a.voter();
    a.connection.readsToHang.set(Integer.MAX_VALUE);
    advanceSeconds(1);

    CompletableFuture<Void> closed = voter.close();
    sim.runReady();
    assertTrue(closed.isDone(), "close doesn't wait for a hung query");
  }

  @Test
  void failedStoreDeleteHookRollsBackAndIsRetried() {
    AtomicInteger calls = new AtomicInteger();
    storeDeleteHook =
        (tx, node) -> {
          setStatus(tx, node.ownerEntityId(), "OFFLINE");
          if (calls.incrementAndGet() == 1) {
            return CompletableFuture.failedFuture(new RuntimeException("hook failed"));
          }
          deleted.add(node);
          return CompletableFuture.completedFuture(null);
        };
    NodeRuntime va = new SimProcess("A").voter();
    SimProcess b = new SimProcess("B");
    String bVoter = b.voter().currentNodeId();

    advanceSeconds(2);
    b.crash();
    // First attempt as soon as B's voter has been stalled for N
    while (calls.get() == 0) {
      advanceSeconds(0.1);
    }
    assertEquals("ACTIVE", store.status(bVoter));
    assertNull(workerStatus.get("B"), "the failed hook's write is rolled back");

    advanceSeconds(1);
    assertEquals(2, calls.get());
    assertEquals("DELETED", store.status(bVoter));
    assertEquals("OFFLINE", workerStatus.get("B"));
    assertEquals(List.of(bVoter), deleted.stream().map(DeletedNode::nodeId).toList());
    assertEquals(ids(va), va.lastLiveVoters());
  }

  @Test
  void storeLossHookRunsInATransactionOnEveryLoss() {
    List<LostNode> lost = new ArrayList<>();
    storeLossHook =
        (tx, node) -> {
          lost.add(node);
          setStatus(tx, node.ownerEntityId(), "LOST " + node.reason());
          return CompletableFuture.completedFuture(null);
        };
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    store.forceDelete(first);
    advanceSeconds(1);
    assertEquals(List.of(new LostNode(first, "A", false, LossReason.RECORD_NOT_FOUND)), lost);
    assertEquals("LOST RECORD_NOT_FOUND", workerStatus.get("A"));
    String second = recorder.last();
    assertNotEquals(first, second);

    CompletableFuture<Void> closed = node.close();
    sim.runReady();
    assertTrue(closed.isDone());
    assertEquals(
        List.of(
            new LostNode(first, "A", false, LossReason.RECORD_NOT_FOUND),
            new LostNode(second, "A", false, LossReason.CLOSED)),
        lost);
    assertEquals("LOST CLOSED", workerStatus.get("A"));
  }

  @Test
  void failedStoreLossHookDoesntStopTheNode() {
    storeLossHook =
        (tx, node) -> {
          setStatus(tx, node.ownerEntityId(), "ROLLED BACK");
          return CompletableFuture.failedFuture(new RuntimeException("hook failed"));
        };
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    store.forceDelete(first);
    advanceSeconds(1);
    assertEquals(2, recorder.established.size());
    assertEquals("ACTIVE", store.status(recorder.last()));
    assertNull(workerStatus.get("A"));
  }

  /**
   * EPH-34, through the real HeartbeatFlow: with CONTINUE, hung loss hooks (e.g. queued for a stuck sweep pool) pile
   * up no further than maxAbandonedOperations. The flow's own wrap-up timeout, on the simulated clock, decides to
   * continue, so the limit can't depend on any other timer having fired first.
   */
  @Test
  void withContinueHungStoreLossHooksAreBoundedByMaxAbandonedOperations() {
    AtomicInteger hooksRun = new AtomicInteger();
    storeLossHook =
        (tx, node) -> {
          hooksRun.incrementAndGet();
          return new CompletableFuture<>();
        };
    SimProcess a =
        new SimProcess(
            "A", Duration.ZERO, CONTINUE_AFTER_WRAP_UP_TIMEOUT.toBuilder().maxAbandonedOperations(1).build());
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);

    for (int loss = 1; loss <= 5; loss++) {
      advanceSeconds(1.2);
      store.forceDelete(recorder.last());
      // The next heartbeat finds it deleted; past wrapUpTimeout (3s), a new instance is established
      advanceSeconds(5);
      assertEquals(loss + 1, recorder.established.size(), "after loss " + loss);
    }

    assertEquals(1, hooksRun.get(), "loss hooks run");
    AbandonedOperations losses = node.abandonedLossOperations();
    assertEquals(new AbandonedOperations(1, 1, 4), losses);
  }

  @Test
  void withContinueAHungStoreLossHookIsBoundedByWrapUpTimeout() {
    storeLossHook = (tx, node) -> new CompletableFuture<>();
    SimProcess a = new SimProcess("A", Duration.ZERO, CONTINUE_AFTER_WRAP_UP_TIMEOUT);
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(2.2);
    store.forceDelete(first);
    // The heartbeat at 3s finds it deleted; wrapUpTimeout is 3s
    advanceSeconds(3.6);
    assertEquals(1, recorder.established.size());
    advanceSeconds(0.4);
    assertEquals(2, recorder.established.size());
  }

  @Test
  void aHeartbeatFlowEndingUnexpectedlyFailsTheNodeClosed() {
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();

    advanceSeconds(1.5);
    // A store bug: the next heartbeat throws instead of returning a failed future
    a.connection.heartbeatsThrow = true;
    advanceSeconds(1);

    assertEquals(List.of("established " + first, "lost " + first + " FAILED"), recorder.events);
    assertEquals(1, recorder.nodeFailures.size());
    assertNull(node.currentNodeId());
    assertTrue(node.established().isCompletedExceptionally());
    CompletableFuture<Void> closed = node.close();
    sim.runReady();
    assertTrue(closed.isCompletedExceptionally(), "close reports the failure");
    // It's stopped: no new instance
    a.connection.heartbeatsThrow = false;
    advanceSeconds(10);
    assertEquals(1, recorder.established.size());
  }

  @Test
  void aSweepEndingUnexpectedlyFailsTheVotingNodeClosed() {
    new SimProcess("A").voter();
    SimProcess b = new SimProcess("B");
    Recorder recorder = new Recorder();
    NodeRuntime vb = b.voter(recorder);
    String bVoter = vb.currentNodeId();

    advanceSeconds(1.2);
    // A store bug: B's next tick read throws instead of returning a failed future
    b.connection.readsThrow = true;
    advanceSeconds(1);

    // B stops voting, and its instance is lost: B's heartbeats stop, so A deletes it
    assertEquals(List.of("established " + bVoter, "lost " + bVoter + " FAILED"), recorder.events);
    assertEquals(1, recorder.nodeFailures.size());
    assertFalse(vb.isVotingNow());
    assertNull(vb.currentNodeId());
    assertEquals(0, b.scheduler.pendingTasks(), "B's heartbeat Flow ended too");
    advanceSeconds(10);
    assertEquals("DELETED", store.status(bVoter));
  }

  @Test
  void aFailedNodeWaitsForTheLostInstancesWrapUpBeforeOnFailedAndClose() {
    SimProcess a = new SimProcess("A");
    Recorder recorder = new Recorder();
    CompletableFuture<Void> wrapUp = new CompletableFuture<>();
    recorder.wrapUp = id -> wrapUp;
    NodeRuntime node = a.node(recorder);
    String first = node.currentNodeId();
    CompletableFuture<Void> flow = new CompletableFuture<>();
    node.trackFlow("SomeFlow", flow);

    advanceSeconds(1.5);
    flow.completeExceptionally(new IllegalStateException("boom"));
    CompletableFuture<Void> closed = node.close();
    advanceSeconds(20);
    // Lost once, and the id is invalid at once; but with KEEP_WAITING, the restart notification and close() wait
    assertEquals(List.of("established " + first, "lost " + first + " FAILED"), recorder.events);
    assertNull(node.currentNodeId());
    assertTrue(recorder.nodeFailures.isEmpty());
    assertFalse(closed.isDone());

    wrapUp.complete(null);
    sim.runReady();
    assertEquals(1, recorder.nodeFailures.size());
    assertTrue(closed.isCompletedExceptionally());
  }

  @Test
  void closeReportsAFailureOfTheLastFlowToEnd() {
    SimProcess a = new SimProcess("A");
    NodeRuntime node = a.node(new Recorder());
    CompletableFuture<Void> flow = new CompletableFuture<>();
    node.trackFlow("SomeFlow", flow);
    advanceSeconds(1.5);

    CompletableFuture<Void> closed = node.close();
    sim.runReady();
    // The node's heartbeat Flow has ended; the last Flow fails during shutdown
    flow.completeExceptionally(new IllegalStateException("boom"));
    sim.runReady();
    assertTrue(closed.isCompletedExceptionally(), "close sees the failure that supervision recorded");
  }

  @Test
  void closingANodeStopsOnlyThatNode() {
    SimProcess a = new SimProcess("A");
    NodeRuntime va = a.voter();
    new SimProcess("B").voter();
    Recorder closedRecorder = new Recorder();
    NodeRuntime closed = a.node(closedRecorder);
    String closedId = closed.currentNodeId();
    String kept = a.node();

    advanceSeconds(2);
    CompletableFuture<Void> done = closed.close();
    sim.runReady();
    assertTrue(done.isDone());
    assertEquals(List.of("established " + closedId, "lost " + closedId + " CLOSED"), closedRecorder.events);
    assertNull(closed.currentNodeId());
    assertTrue(closed.established().isCompletedExceptionally());

    advanceSeconds(10);
    assertEquals("DELETED", store.status(closedId));
    assertEquals("ACTIVE", store.status(kept));
    assertTrue(va.isVotingNow());
    assertEquals(1, closedRecorder.established.size(), "a closed node isn't re-established");
  }

  @Test
  void closingAVoterEndsItsSweepAndOthersExpireIt() {
    NodeRuntime va = new SimProcess("A").voter();
    SimProcess b = new SimProcess("B");
    Recorder recorder = new Recorder();
    NodeRuntime vb = b.voter(recorder);
    String bVoter = vb.currentNodeId();

    advanceSeconds(2);
    CompletableFuture<Void> closed = vb.close();
    sim.runReady();
    assertTrue(closed.isDone() && !closed.isCompletedExceptionally());
    assertEquals(0, b.scheduler.pendingTasks(), "no timers left behind");
    assertEquals(List.of("established " + bVoter, "lost " + bVoter + " CLOSED"), recorder.events);
    assertFalse(vb.isVotingNow());

    advanceSeconds(10);
    assertEquals("DELETED", store.status(bVoter));
    assertEquals(ids(va), va.lastLiveVoters());
  }

  @Test
  void closeWhileRetryingEndsWithoutLoss() {
    SimProcess a = new SimProcess("A");
    a.connection.connected = false;
    Recorder recorder = new Recorder();
    NodeRuntime voter = a.start(true, recorder);
    advanceSeconds(2);

    CompletableFuture<Void> closed = voter.close();
    sim.runReady();
    assertTrue(closed.isDone());
    assertTrue(recorder.events.isEmpty());
    assertTrue(voter.established().isCompletedExceptionally());
    assertEquals(0, a.scheduler.pendingTasks());
  }
  // ---------------------------------------------------------------- the observer

  private static final Duration S1 = Duration.ofSeconds(1);
  private static final Duration S2 = Duration.ofSeconds(2);
  private static final Duration S3 = Duration.ofSeconds(3);
  private static final Duration S4 = Duration.ofSeconds(4);

  private SimProcess observed(String entityId, EphemraObserver observer) {
    SimProcess process = new SimProcess(entityId);
    process.observer = observer;
    return process;
  }

  private static EphemraObserver.Heartbeat heartbeat(
      String nodeId,
      EphemraObserver.Heartbeat.Decision decision,
      Duration validityAtSend,
      Duration validityAtDecision,
      Duration latency) {
    return new EphemraObserver.Heartbeat(
        nodeId, decision, Duration.ZERO, validityAtSend, validityAtDecision, latency, null);
  }

  /**
   * Established at 0 s, so valid until 4 s; heartbeats due and sent at 1 s, 2 s and 3 s, each completing at once:
   * each had 3 s left, at send and at the decision.
   */
  @Test
  void theObserverSeesTheEstablishmentAndEachHeartbeatWithItsTiming() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    NodeRuntime node = observed("B", observer).node(new Recorder());
    String id = node.currentNodeId();

    advanceSeconds(3.5);

    EphemraObserver.Heartbeat succeeded =
        heartbeat(id, EphemraObserver.Heartbeat.Decision.SUCCEEDED, S3, S3, Duration.ZERO);
    assertEquals(
        List.of(
            "established " + id,
            new EphemraObserver.EstablishAttempt(
                id, EphemraObserver.EstablishAttempt.Outcome.ESTABLISHED, Duration.ZERO, null),
            succeeded,
            succeeded,
            succeeded),
        observer.events());
  }

  /**
   * The heartbeat sent at 3 s hangs: abandoned at 4 s, with 2 s left of the deadline that stood at send (6 s), and
   * retried at once, succeeding. Its operation ends only when the idle timeout closes its connection, at 7 s: after
   * that deadline, reported once.
   */
  @Test
  void anAbandonedHeartbeatIsReportedThenItsCompletionOnce() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess b = observed("B", observer);
    NodeRuntime node = b.node(new Recorder());
    String id = node.currentNodeId();
    advanceSeconds(2.2);
    observer.clear();

    b.connection.heartbeatsToHang.set(1);
    advanceSeconds(1.9);
    assertEquals(
        List.of(
            heartbeat(id, EphemraObserver.Heartbeat.Decision.ABANDONED, S3, S2, S1),
            heartbeat(id, EphemraObserver.Heartbeat.Decision.SUCCEEDED, S2, S2, Duration.ZERO)),
        observer.events());

    advanceSeconds(2.9);
    b.connection.closeIdleConnections();
    List<EphemraObserver.AbandonedHeartbeatCompleted> completed =
        observer.of(EphemraObserver.AbandonedHeartbeatCompleted.class);
    assertEquals(1, completed.size(), completed.toString());
    EphemraObserver.AbandonedHeartbeatCompleted done = completed.get(0);
    assertEquals(id, done.nodeId());
    assertFalse(done.succeeded());
    assertEquals(EphemraObserver.AbandonedHeartbeatCompleted.Matched.UNAVAILABLE, done.matched(), "failed: no rows");
    assertTrue(done.completedAfterDeadline(), "completed at 7 s, past the 6 s deadline that stood at send");
    assertEquals(Duration.ofSeconds(4), done.sinceSent());
    assertEquals("connection idle timeout", done.failure().getMessage());
    advanceSeconds(5);
    assertEquals(1, observer.of(EphemraObserver.AbandonedHeartbeatCompleted.class).size(), "once");
    assertEquals(id, node.currentNodeId());
  }

  /**
   * Every heartbeat hangs from 3 s: the ones sent at 3 s and 4 s are abandoned; with 2 outstanding the next are
   * withheld, which aren't attempts; the instance is lost at its deadline, 6 s, 4 s after the last success was sent;
   * and attempts to establish a new one are withheld too.
   */
  @Test
  void withheldHeartbeatsArentAttemptsAndTheLossSaysHowLongSinceTheLastSuccess() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess b = observed("B", observer);
    NodeRuntime node = b.node(new Recorder());
    String id = node.currentNodeId();
    advanceSeconds(2.2);
    observer.clear();
    int sent = b.connection.heartbeatsSent.get();

    b.connection.heartbeatsToHang.set(1000);
    advanceSeconds(8);

    assertEquals(
        List.of(
            heartbeat(id, EphemraObserver.Heartbeat.Decision.ABANDONED, S3, S2, S1),
            heartbeat(id, EphemraObserver.Heartbeat.Decision.ABANDONED, S2, S1, S1)),
        observer.of(EphemraObserver.Heartbeat.class));
    assertEquals(b.connection.heartbeatsSent.get() - sent, observer.of(EphemraObserver.Heartbeat.class).size());
    List<EphemraObserver.HeartbeatWithheld> withheld = observer.of(EphemraObserver.HeartbeatWithheld.class);
    assertFalse(withheld.isEmpty());
    withheld.forEach(event -> assertEquals(new EphemraObserver.HeartbeatWithheld(id, 2), event));
    assertEquals(
        List.of(new EphemraObserver.Lost(id, LossReason.ABANDON, Duration.ofSeconds(4))),
        observer.of(EphemraObserver.Lost.class));
    List<EphemraObserver.EstablishAttempt> attempts = observer.of(EphemraObserver.EstablishAttempt.class);
    assertFalse(attempts.isEmpty());
    for (EphemraObserver.EstablishAttempt attempt : attempts) {
      assertEquals(EphemraObserver.EstablishAttempt.Outcome.WITHHELD, attempt.outcome(), attempt.toString());
      assertEquals(Duration.ZERO, attempt.latency());
    }
    assertEquals(attempts.size(), node.abandonedHeartbeatOperations().withheld() - withheld.size());
  }

  /** A heartbeat matching no row: NOT_FOUND, then the loss, 1 s after the last success, and the anomaly. */
  @Test
  void aHeartbeatThatFindsItsNodeDeletedIsNotFound() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    NodeRuntime node = observed("B", observer).node(new Recorder());
    String id = node.currentNodeId();
    advanceSeconds(2.2);
    observer.clear();

    store.forceDelete(id);
    advanceSeconds(1);

    List<Object> events = observer.events();
    assertEquals(heartbeat(id, EphemraObserver.Heartbeat.Decision.NOT_FOUND, S3, S3, Duration.ZERO), events.get(0));
    assertInstanceOf(Anomaly.class, events.get(1));
    assertEquals(Anomaly.Type.EXPIRED_WHILE_HEALTHY, ((Anomaly) events.get(1)).type());
    assertEquals(new EphemraObserver.Lost(id, LossReason.RECORD_NOT_FOUND, S1), events.get(2));
  }

  /**
   * The heartbeat sent at 3 s is held, the process freezes, and the heartbeat completes only at 6.2 s, past the
   * deadline that stood when it was sent, 6 s: it doesn't renew the instance, and its latency, longer than its
   * validity at send, says it completed late.
   */
  @Test
  void aHeartbeatHandledAfterAPauseIsProcessedLate() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess a = observed("A", observer);
    NodeRuntime node = a.node(new Recorder());
    String id = node.currentNodeId();
    advanceSeconds(2.5);
    observer.clear();

    a.connection.holdHeartbeats = true;
    advanceSeconds(1);
    a.crash();
    advanceSeconds(2.7);
    a.connection.holdHeartbeats = false;
    a.connection.releaseHeld();
    a.resume();

    List<EphemraObserver.Heartbeat> heartbeats = observer.of(EphemraObserver.Heartbeat.class);
    assertEquals(1, heartbeats.size(), heartbeats.toString());
    EphemraObserver.Heartbeat late = heartbeats.get(0);
    assertEquals(EphemraObserver.Heartbeat.Decision.SUCCEEDED_PROCESSED_LATE, late.decision());
    assertEquals(S3, late.validityAtSend());
    assertEquals(Duration.ofMillis(-200), late.validityAtDecision());
    assertEquals(Duration.ofMillis(3200), late.latency());
    assertEquals(
        new EphemraObserver.Lost(id, LossReason.ABANDON, Duration.ofMillis(4200)),
        observer.of(EphemraObserver.Lost.class).get(0));
  }

  /** Closed at 0.8 s: the instance is lost, and no new one is attempted, nor reported. */
  @Test
  void closingAfterTheWrapUpIsNoAttemptToEstablish() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    NodeRuntime node = observed("B", observer).node(new Recorder());
    String id = node.currentNodeId();
    advanceSeconds(0.8);

    CompletableFuture<Void> closed = node.close();
    advanceSeconds(1);

    assertTrue(closed.isDone());
    assertEquals(
        List.of(
            "established " + id,
            new EphemraObserver.EstablishAttempt(
                id, EphemraObserver.EstablishAttempt.Outcome.ESTABLISHED, Duration.ZERO, null),
            new EphemraObserver.Lost(id, LossReason.CLOSED, Duration.ofMillis(800))),
        observer.events());
  }

  /** The first tick's snapshot read hangs, and the node is closed at 0.8 s: the tick is reported, not completed. */
  @Test
  void aTickCutShortByCloseIsReported() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess b = observed("B", observer);
    b.connection.readsToHang.set(1);
    NodeRuntime voter = b.voter();
    String id = voter.currentNodeId();
    advanceSeconds(0.8);
    assertEquals(1, b.connection.readsSent.get(), "the first tick's read, hanging");

    CompletableFuture<Void> closed = voter.close();
    advanceSeconds(1);

    assertTrue(closed.isDone());
    List<EphemraObserver.SweepTick> ticks = observer.of(EphemraObserver.SweepTick.class);
    assertEquals(1, ticks.size(), ticks.toString());
    assertEquals(id, ticks.get(0).voterNodeId());
    assertFalse(ticks.get(0).completed());
    assertEquals(Duration.ZERO, ticks.get(0).snapshotLatency());
  }

  /** An insert that fails is a FAILED attempt, with its failure; the next one establishes the node. */
  @Test
  void eachAttemptToEstablishIsReported() {
    RecordingEphemraObserver observer = new RecordingEphemraObserver();
    SimProcess b = observed("B", observer);
    b.connection.connected = false;
    NodeRuntime node = b.node(new Recorder());
    b.connection.connected = true;
    advanceSeconds(2);

    List<EphemraObserver.EstablishAttempt> attempts = observer.of(EphemraObserver.EstablishAttempt.class);
    assertEquals(2, attempts.size(), attempts.toString());
    assertEquals(EphemraObserver.EstablishAttempt.Outcome.FAILED, attempts.get(0).outcome());
    assertEquals("database unreachable", attempts.get(0).failure().getMessage());
    assertEquals(
        new EphemraObserver.EstablishAttempt(
            node.currentNodeId(), EphemraObserver.EstablishAttempt.Outcome.ESTABLISHED, Duration.ZERO, null),
        attempts.get(1));
    assertNotEquals(attempts.get(0).nodeId(), attempts.get(1).nodeId(), "each attempt has a new id");
  }

  /**
   * C crashes: A's and B's voters see its nodes' versions stall, mark them, and one of them deletes each, the other
   * seeing it disappear. Every tick completes.
   */
  @Test
  void votersReportTheirTicksAndTheMembershipChangesTheySee() {
    RecordingEphemraObserver aObserved = new RecordingEphemraObserver();
    RecordingEphemraObserver bObserved = new RecordingEphemraObserver();
    String aVoter = observed("A", aObserved).voter().currentNodeId();
    String bVoter = observed("B", bObserved).voter().currentNodeId();
    SimProcess c = new SimProcess("C");
    String cVoter = c.voter().currentNodeId();
    String cNode = c.node();

    advanceSeconds(3);
    c.crash();
    advanceSeconds(8);
    assertEquals("DELETED", store.status(cNode));
    assertEquals("DELETED", store.status(cVoter));

    List<EphemraObserver.MembershipChange> changes = new ArrayList<>();
    for (RecordingEphemraObserver observer : List.of(aObserved, bObserved)) {
      changes.addAll(observer.of(EphemraObserver.MembershipChange.class));
    }
    for (String cId : List.of(cVoter, cNode)) {
      assertEquals(
          2, count(changes, cId, EphemraObserver.MembershipChange.Kind.APPEARED), "each voter saw it appear");
      assertEquals(2, count(changes, cId, EphemraObserver.MembershipChange.Kind.MARKED), "each voter marked it");
      assertEquals(1, count(changes, cId, EphemraObserver.MembershipChange.Kind.DELETED_BY_ME), "one deleted it");
      assertEquals(1, count(changes, cId, EphemraObserver.MembershipChange.Kind.DISAPPEARED), "the other saw it go");
    }
    changes.stream()
        .filter(change -> change.nodeId().equals(cNode))
        .forEach(change -> assertEquals("C", change.ownerEntityId()));
    assertTrue(
        aObserved.of(EphemraObserver.MembershipChange.class).stream()
            .allMatch(change -> change.voterNodeId().equals(aVoter)));

    List<EphemraObserver.SweepTick> ticks = new ArrayList<>(aObserved.of(EphemraObserver.SweepTick.class));
    ticks.addAll(bObserved.of(EphemraObserver.SweepTick.class));
    assertTrue(ticks.stream().allMatch(EphemraObserver.SweepTick::completed), ticks.toString());
    assertTrue(
        ticks.stream().allMatch(tick -> tick.voterNodeId().equals(aVoter) || tick.voterNodeId().equals(bVoter)));
    assertEquals(4, ticks.stream().mapToInt(EphemraObserver.SweepTick::marksWritten).sum());
    assertEquals(2, ticks.stream().mapToInt(EphemraObserver.SweepTick::deletes).sum());
    // The early warning: C's two nodes stalled past H + T, long before either qualified for a mark
    EphemraObserver.SweepTick firstStalled =
        ticks.stream().filter(tick -> tick.stalledNodes() == 2).findFirst().orElseThrow();
    assertEquals(0, firstStalled.marksWritten(), "warned before marking");
    assertTrue(firstStalled.longestStall().compareTo(Duration.ofMillis(1500)) > 0, firstStalled.toString());
    assertEquals(4, firstStalled.liveNodes(), "the three voters and C's node");
  }

  private static long count(
      List<EphemraObserver.MembershipChange> changes, String nodeId, EphemraObserver.MembershipChange.Kind kind) {
    return changes.stream().filter(change -> change.nodeId().equals(nodeId) && change.kind() == kind).count();
  }

  /** An observer that throws from every method changes nothing: the crash scenario goes as without one. */
  @Test
  void anObserverThatThrowsChangesNothing() {
    EphemraObserver throwing =
        new EphemraObserver() {
          @Override
          public void onEstablished(String nodeId) {
            throw new IllegalStateException("observer");
          }

          @Override
          public void onEstablishAttempt(EstablishAttempt event) {
            throw new IllegalStateException("observer");
          }

          @Override
          public void onHeartbeat(Heartbeat event) {
            throw new IllegalStateException("observer");
          }

          @Override
          public void onSweepTick(SweepTick event) {
            throw new IllegalStateException("observer");
          }

          @Override
          public void onMembershipChange(MembershipChange event) {
            throw new IllegalStateException("observer");
          }

          @Override
          public void onLost(Lost event) {
            throw new IllegalStateException("observer");
          }
        };
    Recorder aRecorder = new Recorder();
    NodeRuntime va = observed("A", throwing).voter(aRecorder);
    NodeRuntime vb = observed("B", throwing).voter();
    SimProcess c = new SimProcess("C");
    String cNode = c.node();

    advanceSeconds(3);
    c.crash();
    advanceSeconds(8);

    assertEquals("DELETED", store.status(cNode));
    assertEquals(ids(va, vb), va.lastLiveVoters());
    assertEquals(1, aRecorder.established.size());
    assertTrue(aRecorder.nodeFailures.isEmpty(), aRecorder.nodeFailures.toString());
    assertTrue(va.sweepHealth().consecutiveFailedTicks() == 0);
  }
}
