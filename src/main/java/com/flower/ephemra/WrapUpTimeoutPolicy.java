package com.flower.ephemra;

/**
 * What a node does when a lost instance's wrap-up (the listener's {@link EphemeralNodeListener#onLost} future, and
 * the {@link StoreLossHook}) hasn't completed within {@link EphemraConfig#wrapUpTimeout()}.
 */
public enum WrapUpTimeoutPolicy {
  /**
   * Keeps waiting, warning each time {@code wrapUpTimeout} passes again, and establishes a new instance only once the
   * wrap-up has completed. The old and the new instance's logic never overlap; a wrap-up that never completes keeps
   * the node from coming back, and {@link EphemeralNode#close()} waits for it too.
   */
  KEEP_WAITING,
  /**
   * Establishes a new instance anyway, with a warning. The node always comes back, but the old instance's wrap-up
   * may still be running while the new instance's logic starts: scope cleanup to the lost instance's id, so it can't
   * touch what the new instance does.
   */
  CONTINUE
}
