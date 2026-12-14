package com.flower.ephemra;

/**
 * Database operations one of a node's Flows stopped waiting for: a wait's timeout, the instance's loss, or close,
 * abandons the wait, not the query, which may still hold or wait for a pooled connection, and may still commit.
 * Each Flow has at most {@link EphemraConfig#maxAbandonedOperations()} outstanding; past that, it withholds new
 * ones: establishment counts as a failed attempt and backs off, a heartbeat waits for the next interval, and the
 * expiry sweep ends its tick. An operation is outstanding until it completes, e.g. when the connection's idle timeout
 * fails it.
 *
 * <p>{@code outstanding}: abandoned operations that haven't completed yet; {@code abandoned}: operations abandoned
 * since the node started; {@code withheld}: operations not issued since the node started, because
 * {@code outstanding} was at the limit.
 */
public record AbandonedOperations(int outstanding, long abandoned, long withheld) {}
