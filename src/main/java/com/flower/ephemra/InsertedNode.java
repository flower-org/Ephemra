package com.flower.ephemra;

/**
 * A new instance of a node, being inserted; passed to {@link StoreInsertHook}s.
 *
 * <ul>
 *   <li>{@code nodeId}: the new instance's id
 *   <li>{@code voting}: whether the node is a voting node
 *   <li>{@code config}: the node's config, stored with the instance so other nodes can see it (see
 *       {@link EphemeralNode#lastSeenConfigs()})
 * </ul>
 */
public record InsertedNode(String nodeId, String ownerEntityId, boolean voting, EphemraConfig config) {}
