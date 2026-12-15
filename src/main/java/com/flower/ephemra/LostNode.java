package com.flower.ephemra;

/**
 * A node's instance that has just been lost; passed to {@link StoreLossHook}s.
 *
 * <ul>
 *   <li>{@code nodeId}: the lost instance's id
 *   <li>{@code voting}: whether the node is a voting node
 * </ul>
 */
public record LostNode(String nodeId, String ownerEntityId, boolean voting, LossReason reason) {}
