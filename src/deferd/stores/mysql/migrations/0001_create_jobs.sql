-- The jobs table. {table} is replaced with the configured table name.
-- Statements are separated by semicolons.


CREATE TABLE IF NOT EXISTS {table} (
  id                BINARY(16)   NOT NULL PRIMARY KEY,
  app_name         VARCHAR(64)  NOT NULL,
  handler           VARCHAR(255) NOT NULL,
  payload           JSON         NOT NULL,
  durability        VARCHAR(64)  NOT NULL,
  state             VARCHAR(16)  NOT NULL,
  version           BIGINT       NOT NULL,
  attempt           INT          NOT NULL,
  max_attempts      INT          NOT NULL,
  timeout_us        BIGINT       NOT NULL,
  original_due_at   DATETIME(6)  NOT NULL,
  due_at            DATETIME(6)  NOT NULL,
  expires_at        DATETIME(6)  NULL,
  owner_member      VARCHAR(253) NULL,
  owner_incarnation BINARY(16)   NULL,
  last_error        TEXT         NULL,
  created_at        DATETIME(6)  NOT NULL,
  updated_at        DATETIME(6)  NOT NULL,
  retain_us         BIGINT       NULL,
  purge_at          DATETIME(6)  NULL,
  KEY idx_owner (app_name, owner_member, owner_incarnation, state),
  KEY idx_purge (app_name, purge_at)
);
