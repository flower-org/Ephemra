package com.flower.ephemra.store;

import com.flower.ephemra.NodePolicy;
import javax.annotation.Nullable;

/**
 * The {@link NodePolicy} stored with an instance, as a voting node read it. A voter never deletes an instance whose
 * policy it doesn't know: without it, it can't tell when the instance stops being valid. See
 * docs/design.md#group-policy.
 *
 * <ul>
 *   <li>{@code policy}: the policy; null unless {@code status} is {@link Status#KNOWN}
 *   <li>{@code detail}: why it isn't known, or where it was read from
 * </ul>
 */
public record StoredPolicy(Status status, @Nullable NodePolicy policy, String detail) {
  public enum Status {
    /** Read, from the current format or an older one whose policy fields are readable. */
    KNOWN,
    /** None stored, e.g. by a writer that predates stored configs. */
    MISSING,
    /** Stored, but corrupt, or with a policy field missing, of the wrong type or out of range. */
    MALFORMED,
    /** Stored in a format this version doesn't know, e.g. by a later version. */
    UNSUPPORTED
  }

  public StoredPolicy {
    if ((status == Status.KNOWN) != (policy != null)) {
      throw new IllegalArgumentException("a policy is given exactly when it's known: " + status);
    }
  }

  public static StoredPolicy known(NodePolicy policy) {
    return new StoredPolicy(Status.KNOWN, policy, "");
  }

  public static StoredPolicy missing() {
    return new StoredPolicy(Status.MISSING, null, "no policy stored");
  }

  public static StoredPolicy malformed(String detail) {
    return new StoredPolicy(Status.MALFORMED, null, detail);
  }

  public static StoredPolicy unsupported(String detail) {
    return new StoredPolicy(Status.UNSUPPORTED, null, detail);
  }
}
