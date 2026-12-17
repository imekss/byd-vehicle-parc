-- Silver: the current passenger car parc, cleaned, and what changed between
-- one snapshot and the next.

USE SCHEMA IDENTIFIER(:silver_schema);


-- Inputs from bronze -------------------------------------------------------------
-- The schema names differ between the dev and prod targets, so bronze tables
-- are named through IDENTIFIER() with pipeline parameters. The catalog must be
-- part of the name: a table named through IDENTIFIER() is not looked up in the
-- pipeline's default catalog.
--
-- Each bronze table is named once, here, in the FROM of a temporary view. The
-- pipeline does not see IDENTIFIER() inside a WITH block as a dependency: it
-- would then build silver without waiting for bronze. The queries below use
-- the view names. A temporary view exists only inside the pipeline.

CREATE TEMPORARY VIEW bronze_vehicles AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.vehicles_raw');

CREATE TEMPORARY VIEW bronze_fuel AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.fuel_raw');


-- Model mapping ---------------------------------------------------------------
-- Maintained by hand in reference/model_mapping.csv and copied to the volume.
-- The raw name must match exactly, including double spaces.

CREATE OR REFRESH MATERIALIZED VIEW model_mapping (
  CONSTRAINT model_is_filled EXPECT (model IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Maps the free-text commercial name in the register to a model and a model variant.'
AS
SELECT
  handelsbenaming_raw,
  model,
  model_variant
FROM read_files(
  :landing_path || '/reference/model_mapping.csv',
  format => 'csv',
  header => true,
  inferColumnTypes => false,
  partitionColumns => ''
);


-- Current parc ----------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW vehicles_current (
  CONSTRAINT kenteken_not_null EXPECT (kenteken IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT brand_is_byd EXPECT (merk = 'BYD') ON VIOLATION FAIL UPDATE,
  -- The next three only warn. Their counts go to the data quality table in gold.
  CONSTRAINT first_registration_not_in_future EXPECT (first_registration_date IS NULL OR first_registration_date <= snapshot_date),
  CONSTRAINT model_is_mapped EXPECT (model <> 'UNMAPPED'),
  CONSTRAINT powertrain_is_known EXPECT (powertrain IN ('BEV', 'PHEV'))
)
COMMENT 'Passenger cars in the latest snapshot, one row per licence plate, with typed columns, model, powertrain and age.'
AS
WITH latest_snapshot AS (
  SELECT max(snapshot_date) AS snapshot_date
  FROM bronze_vehicles
),

cars AS (
  SELECT v.*
  FROM bronze_vehicles AS v
  JOIN latest_snapshot USING (snapshot_date)
  WHERE v.voertuigsoort = 'Personenauto'
),

-- One row per vehicle with the list of its fuels. A plug-in hybrid has two
-- fuel rows (Elektriciteit and Benzine), a battery-electric car has one.
fuels AS (
  SELECT
    f.kenteken,
    array_sort(collect_set(f.brandstof_omschrijving)) AS fuel_types
  FROM bronze_fuel AS f
  JOIN latest_snapshot USING (snapshot_date)
  GROUP BY f.kenteken
)

SELECT
  c.kenteken,
  c.merk,
  c.handelsbenaming,
  coalesce(m.model, 'UNMAPPED')                                        AS model,
  m.model_variant,

  -- Powertrain comes from the fuel rows, not from the engine fields: a few
  -- battery-electric cars have a cylinder count filled in by mistake.
  CASE
    WHEN array_contains(f.fuel_types, 'Elektriciteit') AND size(f.fuel_types) = 1 THEN 'BEV'
    WHEN array_contains(f.fuel_types, 'Elektriciteit')                            THEN 'PHEV'
    ELSE 'OTHER'
  END                                                                  AS powertrain,
  f.fuel_types,

  -- Dates arrive as text 'yyyyMMdd'. A value that is not a date becomes NULL.
  try_to_date(c.datum_eerste_toelating, 'yyyyMMdd')                    AS first_registration_date,
  try_to_date(c.datum_eerste_tenaamstelling_in_nederland, 'yyyyMMdd')  AS first_registration_nl_date,
  try_to_date(c.vervaldatum_apk, 'yyyyMMdd')                           AS inspection_due_date,

  try_cast(c.catalogusprijs AS INT)                                    AS list_price_eur,
  try_cast(c.aantal_cilinders AS INT)                                  AS cylinders,
  try_cast(c.cilinderinhoud AS INT)                                    AS engine_displacement_cc,

  coalesce(c.export_indicator = 'Ja', false)                           AS is_exported,
  coalesce(c.taxi_indicator = 'Ja', false)                             AS is_taxi,

  c.type                                                               AS type_code,
  c.variant                                                            AS variant_code,
  c.uitvoering                                                         AS version_code,

  -- Whole years since the first registration anywhere, as of the snapshot date.
  CAST(floor(months_between(c.snapshot_date, try_to_date(c.datum_eerste_toelating, 'yyyyMMdd')) / 12) AS INT)
                                                                       AS age_years,
  c.snapshot_date
FROM cars AS c
LEFT JOIN fuels AS f
  ON f.kenteken = c.kenteken
LEFT JOIN model_mapping AS m
  ON m.handelsbenaming_raw = c.handelsbenaming;


-- A row-level expectation cannot check uniqueness, so the plates are counted
-- here and the update fails when one appears twice. PRIVATE keeps this helper
-- out of the catalog.
CREATE OR REFRESH PRIVATE MATERIALIZED VIEW vehicles_current_plate_check (
  CONSTRAINT kenteken_is_unique EXPECT (row_count = 1) ON VIOLATION FAIL UPDATE
)
AS
SELECT
  kenteken,
  count(*) AS row_count
FROM vehicles_current
GROUP BY kenteken;


-- Changes between snapshots -----------------------------------------------------
-- Every snapshot is compared with the one before it, so the table keeps the
-- full history of changes. The first snapshot has nothing to compare with and
-- produces no rows.

CREATE OR REFRESH MATERIALIZED VIEW vehicle_changes
COMMENT 'Passenger cars that are new, removed or changed compared with the previous snapshot. One row per snapshot date and licence plate.'
AS
WITH cars AS (
  SELECT
    snapshot_date,
    kenteken,
    handelsbenaming,
    datum_eerste_toelating,
    datum_eerste_tenaamstelling_in_nederland,
    datum_tenaamstelling,
    vervaldatum_apk,
    catalogusprijs,
    export_indicator,
    taxi_indicator
  FROM bronze_vehicles
  WHERE voertuigsoort = 'Personenauto'
),

snapshots AS (
  SELECT
    snapshot_date,
    lag(snapshot_date) OVER (ORDER BY snapshot_date) AS previous_snapshot_date
  FROM (SELECT DISTINCT snapshot_date FROM cars)
),

-- The cars of each snapshot, and next to them the cars of the snapshot before.
-- Both carry the same snapshot_date so they can be joined plate by plate.
current_cars AS (
  SELECT s.snapshot_date, s.previous_snapshot_date, c.* EXCEPT (snapshot_date)
  FROM snapshots AS s
  JOIN cars AS c ON c.snapshot_date = s.snapshot_date
  WHERE s.previous_snapshot_date IS NOT NULL
),

previous_cars AS (
  SELECT s.snapshot_date, s.previous_snapshot_date, c.* EXCEPT (snapshot_date)
  FROM snapshots AS s
  JOIN cars AS c ON c.snapshot_date = s.previous_snapshot_date
),

compared AS (
  SELECT
    coalesce(cur.snapshot_date, prev.snapshot_date)                   AS snapshot_date,
    coalesce(cur.previous_snapshot_date, prev.previous_snapshot_date) AS previous_snapshot_date,
    coalesce(cur.kenteken, prev.kenteken)                             AS kenteken,
    CASE
      WHEN prev.kenteken IS NULL THEN 'NEW'
      WHEN cur.kenteken IS NULL  THEN 'REMOVED'
      ELSE 'CHANGED'
    END                                                               AS change_type,
    -- <=> treats two NULLs as equal, so an empty field that stays empty is no change.
    array_compact(array(
      CASE WHEN NOT (cur.handelsbenaming <=> prev.handelsbenaming) THEN 'handelsbenaming' END,
      CASE WHEN NOT (cur.datum_eerste_toelating <=> prev.datum_eerste_toelating) THEN 'datum_eerste_toelating' END,
      CASE WHEN NOT (cur.datum_eerste_tenaamstelling_in_nederland <=> prev.datum_eerste_tenaamstelling_in_nederland) THEN 'datum_eerste_tenaamstelling_in_nederland' END,
      CASE WHEN NOT (cur.datum_tenaamstelling <=> prev.datum_tenaamstelling) THEN 'datum_tenaamstelling' END,
      CASE WHEN NOT (cur.vervaldatum_apk <=> prev.vervaldatum_apk) THEN 'vervaldatum_apk' END,
      CASE WHEN NOT (cur.catalogusprijs <=> prev.catalogusprijs) THEN 'catalogusprijs' END,
      CASE WHEN NOT (cur.export_indicator <=> prev.export_indicator) THEN 'export_indicator' END,
      CASE WHEN NOT (cur.taxi_indicator <=> prev.taxi_indicator) THEN 'taxi_indicator' END
    ))                                                                AS changed_columns
  FROM current_cars AS cur
  FULL OUTER JOIN previous_cars AS prev
    ON  prev.snapshot_date = cur.snapshot_date
    AND prev.kenteken = cur.kenteken
)

SELECT
  snapshot_date,
  previous_snapshot_date,
  kenteken,
  change_type,
  -- For a new or removed car every column differs, so the list is left empty.
  CASE WHEN change_type = 'CHANGED' THEN changed_columns ELSE array() END AS changed_columns
FROM compared
WHERE change_type <> 'CHANGED'
   OR size(changed_columns) > 0;
