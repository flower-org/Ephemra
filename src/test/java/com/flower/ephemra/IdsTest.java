package com.flower.ephemra;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Owner entity ids must be ones the schema matches exactly, as Java does; see docs/design.md#identifiers. */
public class IdsTest {
  @Test
  void idsThatMatchExactlyAreAccepted() {
    for (String id :
        List.of(
            "worker-1",
            "E",
            "e",
            " leading",
            "inner space",
            "tab\t",
            "\u00e9",
            "e\u0301",
            "\u212b",
            // 64 characters outside the BMP: 128 UTF-16 units, but 64 for VARCHAR(64)
            "\uD83D\uDE00".repeat(64),
            "x".repeat(64))) {
      Ephemra.checkId(id, "ownerEntityId");
    }
  }

  @Test
  void idsTheSchemaWouldMatchDifferentlyAreRejected() {
    for (String id :
        List.of(
            "",
            "x".repeat(65),
            "\uD83D\uDE00".repeat(65),
            // utf8mb4_bin pads: 'e ' would match 'e'
            "e ",
            "   ",
            // The driver would send a lone surrogate as '?'
            "a\uD83D",
            "\uDE00a",
            "a\uDE00\uD83D")) {
      assertThrows(IllegalArgumentException.class, () -> Ephemra.checkId(id, "ownerEntityId"), id);
    }
  }

  @Test
  void aNodeBuilderChecksItsOwnerEntityId() {
    assertThrows(IllegalArgumentException.class, () -> Ephemra.node(null, null, "worker-1 "));
  }
}
