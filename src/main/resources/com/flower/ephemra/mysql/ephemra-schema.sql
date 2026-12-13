-- Ephemra schema (MySQL / MariaDB / Galera). See docs/design.md#data-model.
-- Timestamps are UTC. These are the default table names; MySqlTables.createStatements() renders this file
-- for other names, e.g. one set of tables per group of ephemeral nodes.

CREATE TABLE IF NOT EXISTS ephemeral_entity (
  ephemeral_entity_id VARCHAR(64) NOT NULL PRIMARY KEY,
  status              VARCHAR(32) NULL
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS ephemeral_node (
  ephemeral_node_id  VARCHAR(64) NOT NULL PRIMARY KEY,
  owner_entity_id    VARCHAR(64) NOT NULL,
  kind               ENUM('NODE', 'HOLDER') NOT NULL,
  heartbeat_version  BIGINT      NOT NULL,
  last_heartbeat_at  DATETIME(3) NOT NULL,
  status             ENUM('ACTIVE', 'EXPIRED') NOT NULL,
  expired_at         DATETIME(3) NULL,
  expired_by         VARCHAR(64) NULL,
  KEY idx_owner (owner_entity_id),
  KEY idx_status (status, expired_at)
) ENGINE = InnoDB;

CREATE TABLE IF NOT EXISTS ephemeral_node_mark (
  marked_node_id    VARCHAR(64) NOT NULL,
  marker_entity_id  VARCHAR(64) NOT NULL,
  observed_version  BIGINT      NOT NULL,
  elapsed_ms        BIGINT      NOT NULL,
  marked_at         DATETIME(3) NOT NULL,
  PRIMARY KEY (marked_node_id, marker_entity_id)
) ENGINE = InnoDB;
