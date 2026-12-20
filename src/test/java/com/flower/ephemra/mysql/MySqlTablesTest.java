package com.flower.ephemra.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

public class MySqlTablesTest {
  @Test
  void defaultsAndPrefix() {
    assertEquals(
        List.of("ephemeral_entity", "ephemeral_node", "ephemeral_node_mark"),
        List.of(MySqlTables.DEFAULT.entity(), MySqlTables.DEFAULT.node(), MySqlTables.DEFAULT.mark()));
    MySqlTables workers = MySqlTables.withPrefix("workers_");
    assertEquals("workers_ephemeral_entity", workers.entity());
    assertEquals("workers_ephemeral_node", workers.node());
    assertEquals("workers_ephemeral_node_mark", workers.mark());
    assertEquals(workers, MySqlTables.of(workers.entity(), workers.node(), workers.mark()));
  }

  @Test
  void rendersQuotedNamesOnlyForPlaceholders() {
    MySqlTables tables = MySqlTables.of("ent", "other_db.nodes", "marks");
    assertEquals(
        "SELECT ephemeral_node_id FROM `other_db`.`nodes` n JOIN `marks` m JOIN `ent` e",
        tables.render("SELECT ephemeral_node_id FROM {node} n JOIN {mark} m JOIN {entity} e"));
  }

  @Test
  void createStatementsUseTheConfiguredNames() {
    List<String> statements = MySqlTables.withPrefix("g2_").createStatements();
    assertEquals(3, statements.size());
    assertTrue(statements.get(0).startsWith("CREATE TABLE IF NOT EXISTS `g2_ephemeral_entity` ("));
    assertTrue(statements.get(1).startsWith("CREATE TABLE IF NOT EXISTS `g2_ephemeral_node` ("));
    assertTrue(statements.get(2).startsWith("CREATE TABLE IF NOT EXISTS `g2_ephemeral_node_mark` ("));
    // Column names that contain the default table names are untouched
    assertTrue(
        statements.get(1).contains(
            "ephemeral_node_id  VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY"));
    // So are foreign keys' targets
    assertTrue(
        statements.get(2).contains("REFERENCES `g2_ephemeral_node` (ephemeral_node_id)"), statements.get(2));
    assertFalse(statements.get(2).contains("REFERENCES ephemeral_node "), statements.get(2));
    for (String statement : statements) {
      assertFalse(statement.contains("--"));
      assertFalse(statement.contains(";"));
    }
  }

  @Test
  void rejectsInvalidOrDuplicateNames() {
    for (String bad :
        List.of(
            "",
            "nodes`; DROP TABLE users; --",
            "has space",
            "a.b.c",
            ".nodes",
            "nodes.",
            "x".repeat(65),
            "nodes\u00e9")) {
      assertThrows(
          IllegalArgumentException.class,
          () -> MySqlTables.of("ent", bad, "marks"),
          "should reject '" + bad + "'");
    }
    assertThrows(IllegalArgumentException.class, () -> MySqlTables.withPrefix("bad-prefix"));
    assertThrows(IllegalArgumentException.class, () -> MySqlTables.of("t", "T", "marks"));
    assertThrows(NullPointerException.class, () -> MySqlTables.of("ent", null, "marks"));
    // Qualified names and the full allowed character set are fine
    MySqlTables.of("db.ent", "db$1.nodes_2", "x".repeat(64));
  }
}
