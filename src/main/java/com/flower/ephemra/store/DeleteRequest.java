package com.flower.ephemra.store;

import com.flower.ephemra.DeletedNode;
import java.util.List;

/**
 * Arguments of the conditional delete of a node judged dead.
 *
 * <ul>
 *   <li>{@code node}: the node as last read, including the version the marks must match
 *   <li>{@code liveVoters}: the ids of the voting nodes the checking voter sees as live, excluding {@code node}
 *   <li>{@code quorum}: how many marks from {@code liveVoters} at the node's version are required
 *   <li>{@code deletedBy}: the checking voting node's id
 * </ul>
 */
public record DeleteRequest(EphemeralNodeRecord node, List<String> liveVoters, int quorum, String deletedBy) {
  public DeleteRequest {
    liveVoters = List.copyOf(liveVoters);
  }

  public DeletedNode deletedNode() {
    return new DeletedNode(node.nodeId(), node.ownerEntityId(), node.voting(), node.heartbeatVersion(), deletedBy);
  }
}
