package com.flower.ephemra.mysql;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Names of Ephemra's three tables. {@link MySqlEphemraStore} reads and writes the node and mark tables; the entity
 * table is only the base your entity tables extend, which Ephemra never writes. Independent groups of ephemeral nodes
 * can share a database by giving each group its own tables, e.g. {@code MySqlTables.withPrefix("workers_")}. Voting
 * nodes only see, vote on and delete nodes within the same tables.
 *
 * <p>Names are validated, since they are put into SQL: each is a table name, optionally qualified with a database
 * ({@code db.table}), with every part made of letters, digits, {@code _} and {@code $}, at most 64 characters.
 */
public final class MySqlTables {
  public static final String DEFAULT_ENTITY = "ephemeral_entity";
  public static final String DEFAULT_NODE = "ephemeral_node";
  public static final String DEFAULT_MARK = "ephemeral_node_mark";

  private static final Pattern PART = Pattern.compile("[A-Za-z0-9_$]{1,64}");
  private static final String SCHEMA_RESOURCE = "ephemra-schema.sql";
  private static final Pattern CREATE_TABLE =
      Pattern.compile("CREATE TABLE IF NOT EXISTS (\\w+) \\(");
  private static final Pattern REFERENCES = Pattern.compile("REFERENCES (\\w+) \\(");

  // After PART: of() validates with it during class initialization
  /** {@code ephemeral_entity}, {@code ephemeral_node} and {@code ephemeral_node_mark}. */
  public static final MySqlTables DEFAULT = of(DEFAULT_ENTITY, DEFAULT_NODE, DEFAULT_MARK);

  private final String entity;
  private final String node;
  private final String mark;

  private MySqlTables(String entity, String node, String mark) {
    this.entity = entity;
    this.node = node;
    this.mark = mark;
  }

  /**
   * Tables with the given names.
   *
   * @param entity the {@code ephemeral_entity} table
   * @param node the {@code ephemeral_node} table
   * @param mark the {@code ephemeral_node_mark} table
   * @throws IllegalArgumentException if a name is invalid, or two are the same
   */
  public static MySqlTables of(String entity, String node, String mark) {
    validate(entity, "entity");
    validate(node, "node");
    validate(mark, "mark");
    if (Set.of(entity.toLowerCase(), node.toLowerCase(), mark.toLowerCase()).size() != 3) {
      throw new IllegalArgumentException(
          "table names must be distinct: " + entity + ", " + node + ", " + mark);
    }
    return new MySqlTables(entity, node, mark);
  }

  /** The default table names with {@code prefix} prepended, e.g. {@code workers_ephemeral_node}. */
  public static MySqlTables withPrefix(String prefix) {
    return of(prefix + DEFAULT_ENTITY, prefix + DEFAULT_NODE, prefix + DEFAULT_MARK);
  }

  public String entity() {
    return entity;
  }

  public String node() {
    return node;
  }

  public String mark() {
    return mark;
  }

  /**
   * The {@code CREATE TABLE IF NOT EXISTS} statements for these tables, from
   * {@code com/flower/ephemra/mysql/ephemra-schema.sql}. Ephemra doesn't run them itself.
   */
  public List<String> createStatements() {
    String schema;
    try (InputStream in = MySqlTables.class.getResourceAsStream(SCHEMA_RESOURCE)) {
      if (in == null) {
        throw new IllegalStateException(SCHEMA_RESOURCE + " not found");
      }
      schema = new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    StringBuilder noComments = new StringBuilder();
    for (String line : schema.split("\n", -1)) {
      int comment = line.indexOf("--");
      noComments.append(comment >= 0 ? line.substring(0, comment) : line).append('\n');
    }
    List<String> statements = new ArrayList<>();
    for (String statement : noComments.toString().split(";", -1)) {
      if (statement.isBlank()) {
        continue;
      }
      Matcher create = CREATE_TABLE.matcher(statement);
      if (!create.find()) {
        throw new IllegalStateException("unexpected statement in " + SCHEMA_RESOURCE + ": " + statement);
      }
      String renamed =
          statement.substring(0, create.start(1))
              + quote(forDefault(create.group(1)))
              + statement.substring(create.end(1));
      statements.add(
          REFERENCES
              .matcher(renamed)
              .replaceAll(
                  reference ->
                      Matcher.quoteReplacement("REFERENCES " + quote(forDefault(reference.group(1))) + " ("))
              .strip());
    }
    return statements;
  }

  /** Replaces {@code {entity}}, {@code {node}} and {@code {mark}} in {@code template} with quoted table names. */
  String render(String template) {
    return template
        .replace("{entity}", quote(entity))
        .replace("{node}", quote(node))
        .replace("{mark}", quote(mark));
  }

  private String forDefault(String defaultName) {
    switch (defaultName) {
      case DEFAULT_ENTITY:
        return entity;
      case DEFAULT_NODE:
        return node;
      case DEFAULT_MARK:
        return mark;
      default:
        throw new IllegalStateException("unknown table in " + SCHEMA_RESOURCE + ": " + defaultName);
    }
  }

  private static String quote(String name) {
    StringBuilder quoted = new StringBuilder();
    for (String part : name.split("\\.", -1)) {
      if (quoted.length() > 0) {
        quoted.append('.');
      }
      quoted.append('`').append(part).append('`');
    }
    return quoted.toString();
  }

  private static void validate(String name, String which) {
    Objects.requireNonNull(name, which);
    String[] parts = name.split("\\.", -1);
    boolean valid = parts.length <= 2;
    for (String part : parts) {
      valid &= PART.matcher(part).matches();
    }
    if (!valid) {
      throw new IllegalArgumentException(
          "invalid " + which + " table name '" + name + "': expected [db.]table, letters, digits, _ and $");
    }
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof MySqlTables
        && entity.equals(((MySqlTables) o).entity)
        && node.equals(((MySqlTables) o).node)
        && mark.equals(((MySqlTables) o).mark);
  }

  @Override
  public int hashCode() {
    return Objects.hash(entity, node, mark);
  }

  @Override
  public String toString() {
    return "MySqlTables[entity=" + entity + ", node=" + node + ", mark=" + mark + "]";
  }
}
