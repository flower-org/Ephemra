package com.flower.ephemra;

/**
 * Database operations one of a node's Flows stopped waiting for: a wait's timeout, the instance's loss, or close,
 * abandons the wait, not the query, which may still hold or wait for a pooled connection, and may still commit.
 * Inserts and heartbeats share a limit of {@link EphemraConfig#maxAbandonedOperations()} outstanding.
 * Sweep writes have the same limit independently. The sweep also allows one outstanding snapshot read.
 * At the applicable limit, establishment backs off, a heartbeat waits for the next interval, or the sweep
 * ends its tick. An operation is outstanding until it completes, e.g. when the connection's idle timeout
 * fails it.
 *
 * <p>{@code outstanding}: abandoned operations that haven't completed yet; {@code abandoned}: operations abandoned
 * since the node started; {@code withheld}: operations not issued since the node started, because
 * the corresponding limit was reached, even if another kind of operation had room.
 */
public record AbandonedOperations(int outstanding, long abandoned, long withheld) {}
