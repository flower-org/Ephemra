package com.flower.ephemra;

import com.flower.conf.FlowerEngine;
import com.flower.ephemra.flow.ExpirySweepFlow;
import com.flower.ephemra.flow.HeartbeatFlow;
import com.flower.ephemra.flow.NodeRuntime;
import com.flower.ephemra.store.EphemraStore;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.function.DoubleSupplier;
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
 *     .storeInsertHook((tx, inserted) -> setOnline(tx, inserted.ownerEntityId()))
 *     .storeDeleteHook((tx, deleted) -> setOfflineIfNoOtherNode(tx, deleted));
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
   * check or write an entity for it; hooks can, see {@link StoreInsertHook}. It's matched exactly, case, accents and
   * all, and must be 1 to 64 characters of well-formed UTF-16, not ending in a space; see docs/design.md#identifiers.
   *
   * @throws IllegalArgumentException if {@code ownerEntityId} doesn't qualify
   */
  public static <TX> NodeBuilder<TX> node(FlowerEngine flower, EphemraStore<TX> store, String ownerEntityId) {
    return new NodeBuilder<>(flower, store, ownerEntityId);
  }

  /**
   * Checks an id that Ephemra stores, e.g. an owner entity's, against what the schema can match exactly (see
   * docs/design.md#identifiers): 1 to 64 Unicode characters, as {@code VARCHAR(64)} counts them; well-formed
   * UTF-16, since the driver would encode a lone surrogate as {@code ?}, and two ids could then be stored the same;
   * and not ending in a space, which {@code utf8mb4_bin} ignores when it compares. Case, accents and Unicode
   * normalization are kept as given: ids match only if {@link String#equals} matches them.
   *
   * @throws IllegalArgumentException if {@code id} doesn't qualify
   */
  static void checkId(String id, String what) {
    int length = id.codePointCount(0, id.length());
    if (length < 1 || length > 64) {
      throw new IllegalArgumentException(what + " must be 1-64 characters: " + length);
    }
    if (id.endsWith(" ")) {
      throw new IllegalArgumentException(what + " mustn't end in a space: '" + id + "'");
    }
    int unpaired = Utf16.unpairedSurrogate(id);
    if (unpaired >= 0) {
      throw new IllegalArgumentException(what + " has an unpaired surrogate at index " + unpaired);
    }
  }

  /** Builds ephemeral nodes. Reusable: every {@link #start()} starts a new, independent node. */
  public static final class NodeBuilder<TX> {
    private final FlowerEngine flower;
    private final EphemraStore<TX> store;
    private final String ownerEntityId;
    private boolean voting;
    private EphemraConfig config = EphemraConfig.DEFAULTS;
    private EphemeralNodeListener listener = new EphemeralNodeListener() {};
    private StoreInsertHook<TX> storeInsertHook = StoreInsertHook.none();
    private StoreDeleteHook<TX> storeDeleteHook = StoreDeleteHook.none();
    @Nullable private StoreLossHook<TX> storeLossHook;
    private Consumer<Anomaly> anomalyListener = anomaly -> {};
    private EphemraObserver observer = EphemraObserver.NONE;
    private Clock clock = Clock.systemUTC();
    private LongSupplier nanoTime = System::nanoTime;
    private DoubleSupplier jitter = () -> ThreadLocalRandom.current().nextDouble();

    private NodeBuilder(FlowerEngine flower, EphemraStore<TX> store, String ownerEntityId) {
      checkId(ownerEntityId, "ownerEntityId");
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

    /**
     * Starts and wraps up local work as instances are established and lost. For transactional changes,
     * use {@link #storeInsertHook}, {@link #storeDeleteHook} or {@link #storeLossHook}.
     */
    public NodeBuilder<TX> listener(EphemeralNodeListener value) {
      listener = value;
      return this;
    }

    /**
     * Runs in the transaction that inserts each new instance of this node, e.g. to set its entity {@code ONLINE};
     * see {@link StoreInsertHook}. Nodes of one store should use matching insert and delete hooks.
     */
    public NodeBuilder<TX> storeInsertHook(StoreInsertHook<TX> value) {
      storeInsertHook = value;
      return this;
    }

    /**
     * Runs in the transaction that deletes a node judged dead, when this node is a voter deleting it, before the
     * node's row is deleted; it may be invoked more than once per node, see {@link StoreDeleteHook}. It deletes only
     * nodes whose {@link EphemraConfig#deleteHookVersion()} it accepts; a voting node left with the default
     * {@link StoreDeleteHook#none()} can't claim a version. See docs/design.md#delete-hook-versions.
     */
    public NodeBuilder<TX> storeDeleteHook(StoreDeleteHook<TX> value) {
      storeDeleteHook = value;
      return this;
    }

    /** Runs in a transaction of its own whenever this node's instance is lost; see {@link StoreLossHook}. */
    public NodeBuilder<TX> storeLossHook(StoreLossHook<TX> value) {
      storeLossHook = value;
      return this;
    }

    /** Called for every {@link Anomaly} this node reports. Runs on a Flower thread; must not block. */
    public NodeBuilder<TX> onAnomaly(Consumer<Anomaly> value) {
      anomalyListener = value;
      return this;
    }

    /**
     * Told what each node built here does: its lifecycle, heartbeats, sweep ticks and membership changes, for metrics
     * and diagnostics; see {@link EphemraObserver} for how it's called. {@link EphemraObserver#NONE} by default.
     */
    public NodeBuilder<TX> observer(EphemraObserver value) {
      observer = Objects.requireNonNull(value, "observer");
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

    /** Uniform in [0, 1), spreading heartbeat retries; for deterministic tests. */
    NodeBuilder<TX> jitter(DoubleSupplier value) {
      jitter = value;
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
              storeInsertHook,
              storeDeleteHook,
              storeLossHook,
              clock,
              nanoTime,
              jitter,
              listener,
              anomalyListener,
              observer);
      node.trackFlow(
          "HeartbeatFlow", flower.getFlowExec(HeartbeatFlow.class).runFlow(new HeartbeatFlow(node)).getFuture());
      return node;
    }
  }
}
