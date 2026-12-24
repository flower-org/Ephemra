package com.flower.ephemra.flow;

import java.util.concurrent.RejectedExecutionException;

/**
 * A database operation not issued: too many abandoned ones are still outstanding (see {@link AbandonedWork}). A
 * subclass, so the node tells it apart exactly from a store's own {@link RejectedExecutionException}, e.g. a
 * saturated executor's.
 */
final class WithheldException extends RejectedExecutionException {
  private static final long serialVersionUID = 1L;

  /** How many abandoned operations were outstanding. */
  final int outstanding;

  WithheldException(String message, int outstanding) {
    super(message);
    this.outstanding = outstanding;
  }
}
