-- Market silver: the passenger cars of every compared brand in the latest
-- snapshot, cleaned, with the brand they belong to.
--
-- Kept at brand level on purpose: there is no model mapping for the other
-- brands. The powertrain, date and age rules are the ones of the BYD pipeline
-- (src/pipeline/silver.sql), so the brands are measured the same way.

USE SCHEMA IDENTIFIER(:silver_schema);


-- Inputs from bronze -------------------------------------------------------------
-- Each bronze table is named once, in the FROM of a temporary view, for the
-- reason given in src/pipeline/silver.sql.

CREATE TEMPORARY VIEW market_bronze_vehicles AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.market_vehicles_raw');

CREATE TEMPORARY VIEW market_bronze_fuel AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.market_fuel_raw');


-- Brand groups ------------------------------------------------------------------
-- Maintained by hand in reference/brand_groups.csv and copied to the volume.
-- Several values of the register's brand column can belong to one brand:
-- TESLA and TESLA MOTORS are both Tesla.

CREATE OR REFRESH MATERIALIZED VIEW market_brand_groups (
  CONSTRAINT brand_is_filled EXPECT (brand IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Maps each value of the brand column in the register to the brand it belongs to.'
AS
SELECT
  merk,
  brand
FROM read_files(
  :landing_path || '/reference/brand_groups.csv',
  format => 'csv',
  header => true,
  inferColumnTypes => false,
  partitionColumns => ''
);


-- Current cars of all brands ------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW market_vehicles_current (
  CONSTRAINT kenteken_not_null EXPECT (kenteken IS NOT NULL) ON VIOLATION FAIL UPDATE,
  -- A car without a brand would silently drop out of every comparison.
  CONSTRAINT brand_is_known EXPECT (brand IS NOT NULL) ON VIOLATION FAIL UPDATE,
  -- The next one only warns.
  CONSTRAINT first_registration_not_in_future EXPECT (first_registration_date IS NULL OR first_registration_date <= snapshot_date)
)
COMMENT 'Passenger cars of all compared brands in the latest snapshot, one row per licence plate, with brand, powertrain, typed dates and age.'
AS
WITH latest_snapshot AS (
  SELECT max(snapshot_date) AS snapshot_date
  FROM market_bronze_vehicles
),

cars AS (
  SELECT v.*
  FROM market_bronze_vehicles AS v
  JOIN latest_snapshot USING (snapshot_date)
  WHERE v.voertuigsoort = 'Personenauto'
),

-- One row per vehicle with the list of its fuels.
fuels AS (
  SELECT
    f.kenteken,
    array_sort(collect_set(f.brandstof_omschrijving)) AS fuel_types
  FROM market_bronze_fuel AS f
  JOIN latest_snapshot USING (snapshot_date)
  GROUP BY f.kenteken
)

SELECT
  c.kenteken,
  g.brand,
  c.merk,
  c.handelsbenaming,

  -- Same rule as in the BYD pipeline. OTHER holds cars without a plug, for
  -- example petrol cars and hybrids that cannot be charged.
  CASE
    WHEN array_contains(f.fuel_types, 'Elektriciteit') AND size(f.fuel_types) = 1 THEN 'BEV'
    WHEN array_contains(f.fuel_types, 'Elektriciteit')                            THEN 'PHEV'
    ELSE 'OTHER'
  END                                                                  AS powertrain,
  f.fuel_types,

  try_to_date(c.datum_eerste_toelating, 'yyyyMMdd')                    AS first_registration_date,
  try_to_date(c.datum_eerste_tenaamstelling_in_nederland, 'yyyyMMdd')  AS first_registration_nl_date,

  coalesce(c.export_indicator = 'Ja', false)                           AS is_exported,

  -- Whole years since the first registration anywhere, as of the snapshot date.
  CAST(floor(months_between(c.snapshot_date, try_to_date(c.datum_eerste_toelating, 'yyyyMMdd')) / 12) AS INT)
                                                                       AS age_years,

  -- When the API created this row and last changed it.
  CAST(c.`:created_at` AS TIMESTAMP)                                   AS row_created_at,
  CAST(c.`:updated_at` AS TIMESTAMP)                                   AS row_updated_at,

  c.snapshot_date
FROM cars AS c
LEFT JOIN fuels AS f
  ON f.kenteken = c.kenteken
LEFT JOIN market_brand_groups AS g
  ON g.merk = c.merk;


-- The update fails when a licence plate appears twice. PRIVATE keeps this
-- helper out of the catalog.
CREATE OR REFRESH PRIVATE MATERIALIZED VIEW market_vehicles_current_plate_check (
  CONSTRAINT kenteken_is_unique EXPECT (row_count = 1) ON VIOLATION FAIL UPDATE
)
AS
SELECT
  kenteken,
  count(*) AS row_count
FROM market_vehicles_current
GROUP BY kenteken;
