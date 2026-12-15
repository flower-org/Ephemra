package com.flower.ephemra;

import com.flower.conf.FlowerEngine;
import com.flower.ephemra.flow.ExpirySweepFlow;
import com.flower.ephemra.flow.HeartbeatFlow;
import com.flower.ephemra.flow.NodeRuntime;
import com.flower.ephemra.store.EphemraStore;
import java.time.Clock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

/**
 * Ephemeral nodes on MySQL or Galera, kept alive by heartbeats and deleted by a quorum of voting nodes. See
 * docs/design.md.
 *
 * <p>Every node is created the same way, as many times as needed:
 *
 * <pre>{@code
 * Flower flower = new Flower();
 * Ephemra.registerFlows(flower);
 * flower.initialize();
 *
 * Ephemra.NodeBuilder<SqlConnection> nodes = Ephemra.node(flower, new MySqlEphemraStore(pool), "worker-1")
 *     .voting(true)
 *     .insertHook((tx, inserted) -> setOnline(tx, inserted.ownerEntityId()))
 *     .deleteHook((tx, deleted) -> setOfflineIfNoOtherNode(tx, deleted));
 * EphemeralNode leader = nodes.listener(new EphemeralNodeListener() {
 *   public void onEstablished(String nodeId) { campaign(nodeId); }
 *   public CompletableFuture<Void> onLost(String nodeId, LossReason reason) { return stepDown(); }
 * }).start();
 * }</pre>
 *
 * <p>Each node runs as Flows on the Flower engine: a {@link HeartbeatFlow} keeping it alive and, for a voting node,
 * an {@link ExpirySweepFlow}. Everything is non-blocking; Vert.x is used only by
 * {@link com.flower.ephemra.mysql.MySqlEphemraStore}.
 */
public final class Ephemra {
  private Ephemra() {}

  /** Registers Ephemra's Flows on {@code flower}. Call it once per engine, before {@code initialize()}. */
  public static void registerFlows(FlowerEngine flower) {
    flower.registerFlowWithDependencies(HeartbeatFlow.class, ExpirySweepFlow.class);
  }

  /**
   * A builder for nodes owned by {@code ownerEntityId}, stored in {@code store}, e.g.
   * {@code node(flower, new MySqlEphemraStore(pool), "worker-1")}. The engine must have Ephemra's Flows registered
   * (see {@link #registerFlows}) and be initialized.
   *
   * <p>{@code ownerEntityId} is an opaque id of your application's, stored on each node. Ephemra doesn't create,
   * check or write an entity for it; hooks can, see {@link InsertHook}.
   */
  public static <TX> NodeBuilder<TX> node(FlowerEngine flower, EphemraStore<TX> store, String ownerEntityId) {
    return new NodeBuilder<>(flower, store, ownerEntityId);
  }

  /** Builds ephemeral nodes. Reusable: every {@link #start()} starts a new, independent node. */
  public static final class NodeBuilder<TX> {
    private final FlowerEngine flower;
    private final EphemraStore<TX> store;
    private final String ownerEntityId;
    private boolean voting;
    private EphemraConfig config = EphemraConfig.DEFAULTS;
    private EphemeralNodeListener listener = new EphemeralNodeListener() {};
    private InsertHook<TX> insertHook = InsertHook.none();
    private DeleteHook<TX> deleteHook = DeleteHook.none();
    @Nullable private LossHook<TX> lossHook;
    private Consumer<Anomaly> anomalyListener = anomaly -> {};
    private Clock clock = Clock.systemUTC();
    private LongSupplier nanoTime = System::nanoTime;

    private NodeBuilder(FlowerEngine flower, EphemraStore<TX> store, String ownerEntityId) {
      if (ownerEntityId.isEmpty() || ownerEntityId.length() > 64) {
        throw new IllegalArgumentException("ownerEntityId must be 1-64 characters");
      }
      this.flower = flower;
      this.store = store;
      this.ownerEntityId = ownerEntityId;
    }

    /** Whether the node votes on expiring other nodes; see {@link EphemeralNode}. Defaults to false. */
    public NodeBuilder<TX> voting(boolean value) {
      voting = value;
      return this;
    }

    public NodeBuilder<TX> config(EphemraConfig value) {
      config = value;
      return this;
    }

    public NodeBuilder<TX> listener(EphemeralNodeListener value) {
      listener = value;
      return this;
    }

    /**
     * Runs in the transaction that inserts each new instance of this node, e.g. to set its entity {@code ONLINE};
     * see {@link InsertHook}. Nodes of one store should use matching insert and delete hooks.
     */
    public NodeBuilder<TX> insertHook(InsertHook<TX> value) {
      insertHook = value;
      return this;
    }

    /**
     * Runs in the transaction that deletes a node judged dead, when this node is a voter deleting it, before the
     * node's row is deleted; it may be invoked more than once per node, see {@link DeleteHook}. Voting nodes of one
     * store should use the same hook.
     */
    public NodeBuilder<TX> deleteHook(DeleteHook<TX> value) {
      deleteHook = value;
      return this;
    }

    /** Runs in a transaction of its own whenever this node's instance is lost; see {@link LossHook}. */
    public NodeBuilder<TX> lossHook(LossHook<TX> value) {
      lossHook = value;
      return this;
    }

    /** Called for every {@link Anomaly} this node reports. Runs on a Flower thread; must not block. */
    public NodeBuilder<TX> onAnomaly(Consumer<Anomaly> value) {
      anomalyListener = value;
      return this;
    }

    /** The reference time used for stored timestamps and anomaly checks. Defaults to UTC system time. */
    public NodeBuilder<TX> clock(Clock value) {
      clock = value;
      return this;
    }

    /** The monotonic clock measuring stalls and deadlines; for tests on simulated time. */
    NodeBuilder<TX> nanoTime(LongSupplier value) {
      nanoTime = value;
      return this;
    }

    /**
     * Starts a new node. Returns right away; {@link EphemeralNode#established()} completes once it's established,
     * and establishing is retried until then.
     */
    public EphemeralNode start() {
      NodeRuntime node =
          NodeRuntime.create(
              ownerEntityId,
              voting,
              config,
              store,
              insertHook,
              deleteHook,
              lossHook,
              clock,
              nanoTime,
              listener,
              anomalyListener);
      node.trackFlow(
          "HeartbeatFlow", flower.getFlowExec(HeartbeatFlow.class).runFlow(new HeartbeatFlow(node)).getFuture());
      return node;
    }
  }
}
