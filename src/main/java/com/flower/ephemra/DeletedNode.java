package com.flower.ephemra;

/**
 * A node that voting nodes judged dead and are deleting; passed to {@link StoreDeleteHook}s.
 *
 * <ul>
 *   <li>{@code voting}: whether the node was a voting node
 *   <li>{@code heartbeatVersion}: the version it stalled at
 *   <li>{@code deletedBy}: the id of the voting node that deletes it
 * </ul>
 */
public record DeletedNode(
    String nodeId, String ownerEntityId, boolean voting, long heartbeatVersion, String deletedBy) {}
