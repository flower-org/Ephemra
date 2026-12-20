-- Ephemra schema (MySQL / MariaDB / Galera). See docs/design.md#data-model.
-- Timestamps are UTC. These are the default table names; MySqlTables.createStatements() renders this file
-- for other names, e.g. one set of tables per group of ephemeral nodes.
--
-- Ids match exactly, as Java's String.equals does: every id column is utf8mb4_bin, whatever the server's or the
-- database's default collation, which on MySQL 8 and MariaDB ignores case and accents. utf8mb4_bin still ignores
-- trailing spaces, so Ephemra rejects ids that end in one. Columns in your own tables that hold these ids need the
-- same character set and collation; see docs/design.md#identifiers.

-- The base table your entities extend: your own tables keyed by ephemeral_entity_id, with a foreign key to it, hold
-- their state, e.g. a status. Ephemra never reads or writes it: your application creates and retires entities.
-- ephemeral_node.owner_entity_id names one, but has no foreign key: you decide what a node of a missing owner means
CREATE TABLE IF NOT EXISTS ephemeral_entity (
  ephemeral_entity_id VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS ephemeral_node (
  ephemeral_node_id  VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
  owner_entity_id    VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  voting             BOOLEAN     NOT NULL,
  -- The owner's EphemraConfig as JSON, written with the instance. Voters judge the instance by the group policy in
  -- it, and never delete an instance whose policy they can't read (docs/design.md#group-policy).
  -- Nullable: rows of writers that predate it have none. utf8mb4 whatever the database's default, so it's stored
  -- exactly; its delete hook versions are ASCII as well, so voters compare what the owner required (EPH-36). Added
  -- to an existing table by ALTER TABLE ephemeral_node ADD COLUMN config TEXT CHARACTER SET utf8mb4 NULL AFTER voting
  config             TEXT CHARACTER SET utf8mb4 NULL,
  heartbeat_version  BIGINT      NOT NULL,
  last_heartbeat_at  DATETIME(3) NOT NULL,
  -- Incremented by MySqlEphemraStore.fence, in the owner's transactions that acquire resources
  fence_count        BIGINT      NOT NULL DEFAULT 0,
  KEY idx_owner (owner_entity_id)
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS ephemeral_node_mark (
  marked_node_id    VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  marker_node_id    VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  observed_version  BIGINT      NOT NULL,
  elapsed_ms        BIGINT      NOT NULL,
  marked_at         DATETIME(3) NOT NULL,
  PRIMARY KEY (marked_node_id, marker_node_id),
  KEY idx_marker (marker_node_id),
  -- A mark exists only with both its nodes; deleting a node deletes its marks in the same transaction
  FOREIGN KEY (marked_node_id) REFERENCES ephemeral_node (ephemeral_node_id),
  FOREIGN KEY (marker_node_id) REFERENCES ephemeral_node (ephemeral_node_id)
) ENGINE = InnoDB;
