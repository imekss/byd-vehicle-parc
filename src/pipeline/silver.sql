-- Silver: the current passenger car parc, cleaned.
--
-- The schema names differ between the dev and prod targets, so bronze tables
-- are read through IDENTIFIER() with pipeline parameters. The catalog must be
-- part of the name: a table named through IDENTIFIER() is not looked up in the
-- pipeline's default catalog.

USE SCHEMA IDENTIFIER(:silver_schema);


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
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.vehicles_raw')
),

cars AS (
  SELECT v.*
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.vehicles_raw') AS v
  JOIN latest_snapshot USING (snapshot_date)
  WHERE v.voertuigsoort = 'Personenauto'
),

-- One row per vehicle with the list of its fuels. A plug-in hybrid has two
-- fuel rows (Elektriciteit and Benzine), a battery-electric car has one.
fuels AS (
  SELECT
    f.kenteken,
    array_sort(collect_set(f.brandstof_omschrijving)) AS fuel_types
  FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.fuel_raw') AS f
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

