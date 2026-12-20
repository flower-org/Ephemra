package com.flower.ephemra;

/** Checks on the strings Ephemra stores, so the database keeps them exactly as given. */
final class Utf16 {
  private Utf16() {}

  /**
   * The index of {@code s}'s first unpaired surrogate, or -1 if it's well-formed UTF-16. The MySQL driver encodes an
   * unpaired surrogate as {@code ?}, so two different strings could be stored the same.
   */
  static int unpairedSurrogate(String s) {
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      if (Character.isHighSurrogate(c) && i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1))) {
        i++;
      } else if (Character.isSurrogate(c)) {
        return i;
      }
    }
    return -1;
  }
}
