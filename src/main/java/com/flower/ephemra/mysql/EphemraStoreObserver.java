package com.flower.ephemra.mysql;

import java.time.Duration;
import javax.annotation.Nullable;

/**
 * Told about each of {@link MySqlEphemraStore}'s single statements: heartbeats, snapshot reads and mark writes, with
 * the time spent waiting for a connection apart from the statement's own. Ephemra's core times a heartbeat as a whole
 * ({@link com.flower.ephemra.EphemraObserver.Heartbeat}); this tells a pool that's short of connections from a slow
 * database.
 *
 * <p>The store's transactions (a node's insert, an expired node's delete, a loss hook) report through a {@link
 * com.flower.mysql.transactions.TransactionObserver} instead, which times their checkout too.
 *
 * <p>Called synchronously, on the Vert.x thread completing the statement, once it's done and before its caller is
 * told: it must return quickly. An exception from it is caught, logged at most once a minute, and changes nothing.
 * It mustn't call back into the store. The record may gain components in minor releases: read it through its
 * accessors.
 */
public interface EphemraStoreObserver {
  /** Observes nothing: the default. A store with it reads no clock for it. */
  EphemraStoreObserver NONE = new EphemraStoreObserver() {};

  /** One statement, once it's done; or its checkout, once that failed. */
  default void onStatement(StoreStatement event) {}

  /**
   * One statement.
   *
   * <ul>
   *   <li>{@code pool}: which of the store's pools it used
   *   <li>{@code checkout}: waiting for a connection from that pool
   *   <li>{@code query}: the statement, from the connection's checkout to its result; zero if there was no
   *       connection
   *   <li>{@code succeeded}: it ran, whatever it matched. False if the checkout or the statement failed
   *   <li>{@code failure}: why it didn't; null if it succeeded
   * </ul>
   */
  record StoreStatement(
      Operation operation,
      PoolRole pool,
      Duration checkout,
      Duration query,
      boolean succeeded,
      @Nullable Throwable failure) {
    public enum Operation {
      /** A heartbeat's update of its node. */
      HEARTBEAT,
      /** A voter's read of the nodes and marks. */
      SNAPSHOT,
      /** A voter's mark on a node. */
      MARK
    }

    /** Which of the store's pools; one and the same pool if it was given one only. */
    public enum PoolRole {
      /** Inserts and heartbeats. */
      HEARTBEAT,
      /** The expiry sweep, its delete hooks, and loss hooks. */
      SWEEP
    }
  }
}
