-- Ephemra schema (MySQL / MariaDB / Galera). See docs/design.md#data-model.
-- Timestamps are UTC. These are the default table names; MySqlTables.createStatements() renders this file
-- for other names, e.g. one set of tables per group of ephemeral nodes.

CREATE TABLE IF NOT EXISTS ephemeral_entity (
  ephemeral_entity_id VARCHAR(64) NOT NULL PRIMARY KEY,
  status              VARCHAR(32) NULL,
  -- Incremented by every insert and delete of the entity's nodes, in their transactions, so membership changes
  -- serialize on this row; see InsertHook
  membership_version  BIGINT      NOT NULL DEFAULT 0
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS ephemeral_node (
  ephemeral_node_id  VARCHAR(64) NOT NULL PRIMARY KEY,
  owner_entity_id    VARCHAR(64) NOT NULL,
  voting             BOOLEAN     NOT NULL,
  heartbeat_version  BIGINT      NOT NULL,
  last_heartbeat_at  DATETIME(3) NOT NULL,
  -- Incremented by MySqlEphemraStore.fence, in the owner's transactions that acquire resources
  fence_count        BIGINT      NOT NULL DEFAULT 0,
  KEY idx_owner (owner_entity_id)
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS ephemeral_node_mark (
  marked_node_id    VARCHAR(64) NOT NULL,
  marker_node_id    VARCHAR(64) NOT NULL,
  observed_version  BIGINT      NOT NULL,
  elapsed_ms        BIGINT      NOT NULL,
  marked_at         DATETIME(3) NOT NULL,
  PRIMARY KEY (marked_node_id, marker_node_id),
  KEY idx_marker (marker_node_id),
  -- A mark exists only with both its nodes; deleting a node deletes its marks in the same transaction
  FOREIGN KEY (marked_node_id) REFERENCES ephemeral_node (ephemeral_node_id),
  FOREIGN KEY (marker_node_id) REFERENCES ephemeral_node (ephemeral_node_id)
) ENGINE = InnoDB;
