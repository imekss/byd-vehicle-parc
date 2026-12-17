-- Bronze: every snapshot in the landing volume, as received.
--
-- Each table is rebuilt from all files on every run. The extract replaces a
-- day's file when it is rerun, and a streaming table would not pick up a
-- replaced file. At about 22,000 rows per day a full read stays cheap, and
-- bronze always equals the landing zone.
--
-- No source column is renamed, typed or dropped here. inferColumnTypes => false
-- keeps every source column a string.
--
-- snapshot_date is taken from the file path (.../snapshot_date=2026-12-17/...).
-- read_files can derive it from the folder name by itself, but selecting that
-- column next to _metadata crashed the pipeline when tested (executor exit
-- code 134; on a SQL warehouse "malloc() failed to allocate ... bytes for
-- shared buffer"). partitionColumns => '' turns the folder-name column off.

USE SCHEMA IDENTIFIER(:bronze_schema);

CREATE OR REFRESH MATERIALIZED VIEW vehicles_raw
COMMENT 'All daily snapshots of the brand''s vehicles from the RDW register, one row per vehicle and snapshot date.'
AS
SELECT
  *,
  CAST(regexp_extract(_metadata.file_path, 'snapshot_date=([0-9-]+)', 1) AS DATE) AS snapshot_date,
  _metadata.file_path              AS source_file,
  _metadata.file_modification_time AS source_file_modified_at
FROM read_files(
  :landing_path || '/vehicles',
  format => 'json',
  inferColumnTypes => false,
  partitionColumns => ''
);

CREATE OR REFRESH MATERIALIZED VIEW fuel_raw
COMMENT 'All daily snapshots of the fuel rows of those vehicles, one row per vehicle, fuel and snapshot date.'
AS
SELECT
  *,
  CAST(regexp_extract(_metadata.file_path, 'snapshot_date=([0-9-]+)', 1) AS DATE) AS snapshot_date,
  _metadata.file_path              AS source_file,
  _metadata.file_modification_time AS source_file_modified_at
FROM read_files(
  :landing_path || '/fuel',
  format => 'json',
  inferColumnTypes => false,
  partitionColumns => ''
);

-- The manifest is written by the extract itself, so its columns are known and
-- typed here. It carries its own snapshot_date field.
CREATE OR REFRESH MATERIALIZED VIEW extract_manifests
COMMENT 'One row per snapshot date: what the API counted and what the extract wrote.'
AS
SELECT
  CAST(snapshot_date AS DATE)                AS snapshot_date,
  brand,
  CAST(extracted_at AS TIMESTAMP)            AS extracted_at,
  CAST(source_refreshed_at AS TIMESTAMP)     AS source_refreshed_at,
  CAST(vehicles_api_count AS BIGINT)         AS vehicles_api_count,
  CAST(vehicles_rows_written AS BIGINT)      AS vehicles_rows_written,
  CAST(fuel_rows_written AS BIGINT)          AS fuel_rows_written,
  CAST(vehicles_without_fuel_rows AS BIGINT) AS vehicles_without_fuel_rows,
  CAST(duration_seconds AS DOUBLE)           AS duration_seconds,
  _metadata.file_path                        AS source_file
FROM read_files(
  :landing_path || '/manifests',
  format => 'json',
  multiLine => true,
  inferColumnTypes => false,
  partitionColumns => ''
);
