package com.flower.ephemra.store;

import com.flower.ephemra.ExpiredNode;
import java.time.Instant;
import java.util.List;

/**
 * Arguments of the conditional {@code ACTIVE -> EXPIRED} transition.
 *
 * <ul>
 *   <li>{@code node}: the node as last read, including the version the marks must match
 *   <li>{@code liveHolders}: the checking holder's view of live holder entities, excluding the owner
 *   <li>{@code quorum}: how many marks from {@code liveHolders} at the node's version are required
 *   <li>{@code expiredBy}: the checking holder's entity id
 *   <li>{@code now}: the checking holder's reference time
 * </ul>
 */
public record ExpireRequest(
    ActiveNode node, List<String> liveHolders, int quorum, String expiredBy, Instant now) {
  public ExpireRequest {
    liveHolders = List.copyOf(liveHolders);
  }

  public ExpiredNode expiredNode() {
    return new ExpiredNode(
        node.nodeId(), node.ownerEntityId(), node.kind(), node.heartbeatVersion(), now, expiredBy);
  }
}
