package com.flower.ephemra;

/**
 * A node that voting nodes judged dead and are deleting; passed to {@link StoreDeleteHook}s.
 *
 * <ul>
 *   <li>{@code voting}: whether the node was a voting node
 *   <li>{@code heartbeatVersion}: the version it stalled at
 *   <li>{@code deletedBy}: the id of the voting node that deletes it
 *   <li>{@code deleteHookVersion}: the cleanup contract the node requires, from its group policy: the voter's own
 *     {@link EphemraConfig#deleteHookVersion()}, or one of its {@link EphemraConfig#acceptsDeleteHookVersions()}, so
 *     a hook accepting several can clean up each as it requires. Empty for an unversioned node
 * </ul>
 */
public record DeletedNode(
    String nodeId,
    String ownerEntityId,
    boolean voting,
    long heartbeatVersion,
    String deletedBy,
    String deleteHookVersion) {
  /** An unversioned node. */
  public DeletedNode(String nodeId, String ownerEntityId, boolean voting, long heartbeatVersion, String deletedBy) {
    this(nodeId, ownerEntityId, voting, heartbeatVersion, deletedBy, "");
  }
}
