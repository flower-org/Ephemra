package com.flower.ephemra;

import java.util.regex.Pattern;

/**
 * What a delete hook version may be: 0 to 64 ASCII letters, digits, {@code .}, {@code _} and {@code -}, e.g.
 * {@code claims-v2}; empty is unversioned. ASCII is stored the same in every character set, so a version can't
 * change on its way into the database, and a voter compares exactly what the owner required (EPH-36). It also
 * bounds each version's stored size (EPH-37).
 */
final class DeleteHookVersions {
  private static final Pattern VERSION = Pattern.compile("[A-Za-z0-9._-]{0,64}");

  private DeleteHookVersions() {}

  /** @throws IllegalArgumentException if {@code version} isn't one */
  static void check(String version, String name) {
    if (version == null) {
      throw new IllegalArgumentException(name + " must be set");
    }
    if (!VERSION.matcher(version).matches()) {
      throw new IllegalArgumentException(
          name + " must be at most 64 ASCII letters, digits, '.', '_' and '-': '" + version + "'");
    }
  }
}
