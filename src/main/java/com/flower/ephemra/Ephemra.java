package com.flower.ephemra;

import com.flower.ephemra.flow.Environment;
import com.flower.ephemra.flow.ExpirySweepFlow;
import com.flower.ephemra.flow.NodeKeeperFlow;
import com.flower.ephemra.flow.OwnNode;
import com.flower.ephemra.store.EphemraStore;
import com.flower.conf.FlowerEngine;
import java.time.Clock;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

/**
 * Ephemeral nodes on MySQL or Galera, kept alive by heartbeats and expired by a quorum of holders. See
 * docs/design.md.
 *
 * <p>Each instance is one holder, running as Flows on a Flower engine: an {@link ExpirySweepFlow} that marks,
 * expires and deletes other entities' stalled nodes, and a {@link NodeKeeperFlow} heartbeating each node it owns,
 * including its holder node. Everything is non-blocking; Vert.x is used only by
 * {@link com.flower.ephemra.mysql.MySqlEphemraStore}.
 *
 * <pre>{@code
 * Flower flower = new Flower(2);
 * Ephemra.registerFlows(flower);
 * flower.initialize();
 *
 * Ephemra ephemra = Ephemra.withStore(flower, new MySqlEphemraStore(pool), "worker-1")
 *     .expiryHook((tx, node) -> setOffline(tx, node.ownerEntityId()))
 *     .onSessionLoss(nodeId -> stopActingOn(nodeId))
 *     .start()
 *     .join();
 * String nodeId = ephemra.createNode().join();
 * }</pre>
 */
public final class Ephemra {
  private final FlowerEngine flower;
  private final Environment env;

  private Ephemra(FlowerEngine flower, Environment env) {
    this.flower = flower;
    this.env = env;
  }

  /** Registers Ephemra's Flows on {@code flower}. Call it once per engine, before {@code initialize()}. */
  public static void registerFlows(FlowerEngine flower) {
    flower.registerFlowWithDependencies(ExpirySweepFlow.class, NodeKeeperFlow.class);
  }

  /**
   * A holder storing its state in {@code store}, e.g.
   * {@code withStore(flower, new MySqlEphemraStore(pool), "worker-1")}.
   */
  public static <TX> Builder<TX> withStore(FlowerEngine flower, EphemraStore<TX> store, String entityId) {
    return new Builder<>(flower, store, entityId);
  }

  public String entityId() {
    return env.entityId();
  }

  /**
   * Creates an ephemeral node owned by this holder's entity and starts heartbeating it.
   *
   * @return the new node's id
   */
  public CompletableFuture<String> createNode() {
    if (env.closing()) {
      return CompletableFuture.failedFuture(new IllegalStateException("Ephemra is closed"));
    }
    OwnNode node = new OwnNode(UUID.randomUUID().toString(), NodeKind.NODE);
    env.track(
        flower.getFlowExec(NodeKeeperFlow.class).runFlow(new NodeKeeperFlow(env, node)).getFuture());
    return node.created();
  }

  /**
   * Stops this holder's Flows. Nodes are left in the database and are expired by the remaining holders. Doesn't
   * shut down the Flower engine or close the pool.
   *
   * @return completes once all of this holder's Flows have ended
   */
  public CompletableFuture<Void> close() {
    return env.close();
  }

  // Package-private views for tests

  boolean isParticipating() {
    return env.status().isParticipating();
  }

  @Nullable
  String holderNodeId() {
    return env.status().holderNodeId();
  }

  Set<String> lastLiveHolders() {
    return env.status().lastLiveHolders();
  }

  Set<String> ownNodeIds() {
    return env.ownNodeIds();
  }

  public static final class Builder<TX> {
    private final FlowerEngine flower;
    private final EphemraStore<TX> store;
    private final String entityId;
    private EphemraConfig config = EphemraConfig.DEFAULTS;
    private ExpiryHook<TX> expiryHook = ExpiryHook.none();
    private Consumer<String> sessionLossListener = nodeId -> {};
    private Consumer<Anomaly> anomalyListener = anomaly -> {};
    private Clock clock = Clock.systemUTC();
    private LongSupplier nanoTime = System::nanoTime;

    private Builder(FlowerEngine flower, EphemraStore<TX> store, String entityId) {
      if (entityId.isEmpty() || entityId.length() > 64) {
        throw new IllegalArgumentException("entityId must be 1-64 characters");
      }
      this.flower = flower;
      this.store = store;
      this.entityId = entityId;
    }

    public Builder<TX> config(EphemraConfig value) {
      config = value;
      return this;
    }

    /** Runs in the expire transaction; see {@link ExpiryHook}. */
    public Builder<TX> expiryHook(ExpiryHook<TX> value) {
      expiryHook = value;
      return this;
    }

    /**
     * Called with the id of a node created by {@link #createNode()} once this holder must stop relying on it:
     * it was expired, or its local loss deadline passed. Runs on a Flower thread; must not block.
     */
    public Builder<TX> onSessionLoss(Consumer<String> value) {
      sessionLossListener = value;
      return this;
    }

    /** Called for every reported {@link Anomaly}. Runs on a Flower thread; must not block. */
    public Builder<TX> onAnomaly(Consumer<Anomaly> value) {
      anomalyListener = value;
      return this;
    }

    /** The reference time used for stored timestamps and anomaly checks. Defaults to UTC system time. */
    public Builder<TX> clock(Clock value) {
      clock = value;
      return this;
    }

    /** The monotonic clock measuring stalls and deadlines; for tests on simulated time. */
    Builder<TX> nanoTime(LongSupplier value) {
      nanoTime = value;
      return this;
    }

    /**
     * Registers this holder and starts its expiry sweep. The engine must have Ephemra's Flows registered (see
     * {@link #registerFlows}) and be initialized.
     *
     * @return completes once the holder node is registered
     */
    public CompletableFuture<Ephemra> start() {
      Environment env =
          Environment.create(
              entityId,
              config,
              store,
              expiryHook,
              clock,
              nanoTime,
              sessionLossListener,
              anomalyListener);
      Ephemra ephemra = new Ephemra(flower, env);
      CompletableFuture<Void> started =
          store.ensureEntity(entityId).thenCompose(v -> runHolder(env));
      return started.handle(
          (v, error) -> {
            if (error != null) {
              CompletableFuture<Void> unused = ephemra.close();
              throw new IllegalStateException("Ephemra holder " + entityId + " failed to start", error);
            }
            return ephemra;
          });
    }

    private CompletableFuture<Void> runHolder(Environment env) {
      CompletableFuture<ExpirySweepFlow> holder =
          flower.getFlowExec(ExpirySweepFlow.class).runFlow(new ExpirySweepFlow(env)).getFuture();
      env.track(holder);
      CompletableFuture<?> unused =
          holder.whenComplete(
              (result, error) ->
                  // No effect once started; otherwise the holder ended before its first registration
                  env.status().started().completeExceptionally(
                      error != null ? error : new IllegalStateException("holder ended before registering")));
      return env.status().started();
    }
  }
}
