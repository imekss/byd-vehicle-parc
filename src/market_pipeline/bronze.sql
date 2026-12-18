-- Market bronze: the snapshots of every brand in reference/brand_groups.csv,
-- as received.
--
-- Same rules as the bronze of the BYD pipeline: each table is rebuilt from all
-- files on every run, and no source column is renamed, typed or dropped. The
-- market landing volume only keeps recent snapshots, so the tables stay small.
--
-- The extract runs with --system-fields here, so each vehicle row also carries
-- the fields the API keeps about the row itself. Their names start with a
-- colon: `:id`, `:created_at`, `:updated_at` and `:version`.
--
-- partitionColumns => '' is set for the reason given in src/pipeline/bronze.sql.

USE SCHEMA IDENTIFIER(:bronze_schema);

CREATE OR REFRESH MATERIALIZED VIEW market_vehicles_raw
COMMENT 'Recent daily snapshots of the vehicles of all compared brands from the RDW register, one row per vehicle and snapshot date.'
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

CREATE OR REFRESH MATERIALIZED VIEW market_fuel_raw
COMMENT 'Recent daily snapshots of the fuel rows of those vehicles, one row per vehicle, fuel and snapshot date.'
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

CREATE OR REFRESH MATERIALIZED VIEW market_extract_manifests
COMMENT 'One row per snapshot date: what the API counted and what the extract wrote, for all compared brands together.'
AS
SELECT
  CAST(snapshot_date AS DATE)                AS snapshot_date,
  brand                                      AS brands,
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
