package com.flower.ephemra.store;

import java.util.List;

/**
 * One read of the expiry sweep, from one snapshot: the records of {@code ephemeral_node}, voting nodes' and others',
 * and all marks. A mark exists only while both its nodes do.
 */
public record EphemeralNodesSnapshot(List<EphemeralNodeRecord> records, List<NodeMark> marks) {}
