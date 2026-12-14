package com.flower.ephemra.store;

import com.flower.ephemra.ExpiredNode;
import java.time.Instant;
import java.util.List;

/**
 * Arguments of the conditional {@code ACTIVE -> EXPIRED} transition.
 *
 * <ul>
 *   <li>{@code node}: the node as last read, including the version the marks must match
 *   <li>{@code liveVoters}: the ids of the voting nodes the checking voter sees as live, excluding {@code node}
 *   <li>{@code quorum}: how many marks from {@code liveVoters} at the node's version are required
 *   <li>{@code expiredBy}: the checking voting node's id
 *   <li>{@code now}: the checking voter's reference time
 * </ul>
 */
public record ExpireRequest(
    EphemeralNodeRecord node, List<String> liveVoters, int quorum, String expiredBy, Instant now) {
  public ExpireRequest {
    liveVoters = List.copyOf(liveVoters);
  }

  public ExpiredNode expiredNode() {
    return new ExpiredNode(
        node.nodeId(), node.ownerEntityId(), node.voting(), node.heartbeatVersion(), now, expiredBy);
  }
}
