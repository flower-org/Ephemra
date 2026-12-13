package com.flower.ephemra;

/** What an ephemeral node represents. */
public enum NodeKind {
  /** An application node, created with {@link Ephemra#createNode()}. */
  NODE,
  /** A holder's own record. Other holders watch it to decide whether the holder is live. */
  HOLDER
}
