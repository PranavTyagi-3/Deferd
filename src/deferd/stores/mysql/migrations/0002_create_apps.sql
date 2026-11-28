-- Which application uses an app_name. Shared by every jobs table of the database, so it has a
-- fixed name; {table} is not used here. Statements are separated by semicolons.


CREATE TABLE IF NOT EXISTS deferd_apps (
  app_name    VARCHAR(64)  NOT NULL PRIMARY KEY,
  fingerprint VARCHAR(512) NOT NULL,
  description VARCHAR(512) NOT NULL,
  first_seen  DATETIME(6)  NOT NULL,
  last_seen   DATETIME(6)  NOT NULL
);
