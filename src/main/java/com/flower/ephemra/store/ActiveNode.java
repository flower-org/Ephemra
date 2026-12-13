package com.flower.ephemra.store;

import com.flower.ephemra.NodeKind;
import java.time.Instant;

/** An {@code ACTIVE} row of {@code ephemeral_node}, as read by a holder tick. */
public record ActiveNode(
    String nodeId,
    String ownerEntityId,
    NodeKind kind,
    long heartbeatVersion,
    Instant lastHeartbeatAt) {}
