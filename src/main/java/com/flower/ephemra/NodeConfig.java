package com.flower.ephemra;

import javax.annotation.Nullable;

/**
 * The config a node's instance was inserted with, as a voting node last read it; see
 * {@link EphemeralNode#lastSeenConfigs()}. {@code config} is null if the store couldn't read it, e.g. one written by
 * an incompatible version.
 */
public record NodeConfig(String nodeId, String ownerEntityId, boolean voting, @Nullable EphemraConfig config) {}
