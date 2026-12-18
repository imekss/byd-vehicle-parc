-- Market gold: BYD next to the other brands in reference/brand_groups.csv.
--
-- Two definitions are used, on purpose:
--   * Parc today and its age: the active parc, as in the BYD marts. Passenger
--     cars that have not been exported.
--   * New registrations per month: every passenger car, exported or not. A car
--     that has left the country was still sold here. Brands differ a lot in how
--     many of their cars were exported, so leaving those out would understate
--     the past of some brands much more than of others.
--
-- Known limit: a car that was scrapped or removed from the register is in
-- neither count.

USE SCHEMA IDENTIFIER(:gold_schema);


-- Inputs ------------------------------------------------------------------------
-- Each table from another layer is named once, in the FROM of a temporary view,
-- for the reason given in src/pipeline/gold.sql.

CREATE TEMPORARY VIEW market_cars AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.market_vehicles_current');

CREATE TEMPORARY VIEW market_loaded_vehicles AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.market_vehicles_raw');

CREATE TEMPORARY VIEW market_extract_log AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.market_extract_manifests');

-- The bronze table of the BYD pipeline. It is only read here, to compare counts.
CREATE TEMPORARY VIEW byd_loaded_vehicles AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.vehicles_raw');


-- How large is each brand's parc today, and how is it powered? ---------------------

CREATE OR REFRESH MATERIALIZED VIEW market_parc_by_brand
COMMENT 'Per brand and powertrain: cars in the active parc, the share of each powertrain within the brand, and the cars that were exported.'
AS
SELECT
  brand,
  powertrain,
  count_if(NOT is_exported)                                             AS active_cars,
  -- try_divide gives NULL instead of an error when a brand has no active car.
  round(try_divide(count_if(NOT is_exported) * 100.0,
                   sum(count_if(NOT is_exported)) OVER (PARTITION BY brand)), 1) AS pct_of_brand,
  count_if(is_exported)                                                 AS exported_cars
FROM market_cars
GROUP BY brand, powertrain;


-- Who is selling, month by month? ---------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW market_registrations_by_month
COMMENT 'Per month and brand: passenger cars first registered in the Netherlands that month, exported cars included, and the brand''s share among the compared brands.'
AS
WITH registrations AS (
  SELECT
    brand,
    CAST(date_trunc('MONTH', first_registration_nl_date) AS DATE) AS month,
    count(*)                                                      AS new_registrations
  FROM market_cars
  WHERE first_registration_nl_date IS NOT NULL
  GROUP BY brand, CAST(date_trunc('MONTH', first_registration_nl_date) AS DATE)
),

snapshot AS (
  SELECT CAST(date_trunc('MONTH', max(snapshot_date)) AS DATE) AS month
  FROM market_cars
),

brand_period AS (
  SELECT
    r.brand,
    min(r.month) AS first_month,
    max(s.month) AS last_month
  FROM registrations AS r
  CROSS JOIN snapshot AS s
  GROUP BY r.brand
),

-- Every month from a brand's first registration up to the snapshot month, so
-- a month without registrations shows as zero instead of a gap.
brand_months AS (
  SELECT
    brand,
    explode(sequence(first_month, last_month, INTERVAL 1 MONTH)) AS month
  FROM brand_period
)

SELECT
  bm.month,
  bm.brand,
  coalesce(r.new_registrations, 0) AS new_registrations,
  -- Share among the brands in the brand groups file. It is not a market share:
  -- the rest of the market is not loaded. Empty in a month in which none of
  -- the brands registered a car.
  round(try_divide(coalesce(r.new_registrations, 0) * 100.0,
                   sum(coalesce(r.new_registrations, 0)) OVER (PARTITION BY bm.month)), 1) AS pct_of_compared_brands,
  -- The month of the snapshot is not over yet, and registration dates of
  -- recent cars still arrive in the register after the car itself.
  bm.month = s.month               AS is_provisional
FROM brand_months AS bm
CROSS JOIN snapshot AS s
LEFT JOIN registrations AS r
  ON  r.brand = bm.brand
  AND r.month = bm.month;


-- How old is each brand's parc? -----------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW market_age_profile
COMMENT 'Active parc by brand, powertrain and age band. Age is whole years since the first registration anywhere.'
AS
SELECT
  brand,
  powertrain,
  CASE
    WHEN age_years IS NULL THEN 'unknown'
    WHEN age_years <= 1    THEN '0-1 years'
    WHEN age_years <= 3    THEN '2-3 years'
    WHEN age_years <= 5    THEN '4-5 years'
    ELSE '6+ years'
  END AS age_band,
  -- For sorting the bands in a chart.
  CASE
    WHEN age_years IS NULL THEN 5
    WHEN age_years <= 1    THEN 1
    WHEN age_years <= 3    THEN 2
    WHEN age_years <= 5    THEN 3
    ELSE 4
  END AS age_band_order,
  count(*) AS cars
FROM market_cars
WHERE NOT is_exported
GROUP BY ALL;


-- Can today's comparison be trusted? ------------------------------------------------
-- One row per snapshot date in the market landing volume.

CREATE OR REFRESH MATERIALIZED VIEW market_data_quality_daily
COMMENT 'One row per snapshot date: what the API counted for all compared brands, what was loaded, and whether BYD has the same number of vehicles here as in the BYD pipeline.'
AS
WITH loaded AS (
  SELECT
    snapshot_date,
    count(*)                                                        AS rows_loaded,
    count_if(voertuigsoort = 'Personenauto')                        AS passenger_cars,
    count_if(voertuigsoort = 'Personenauto' AND export_indicator = 'Ja')
                                                                    AS exported_cars,
    count_if(voertuigsoort = 'Personenauto' AND datum_eerste_tenaamstelling_in_nederland IS NULL)
                                                                    AS cars_missing_nl_registration_date,
    count_if(merk = 'BYD')                                          AS byd_vehicles
  FROM market_loaded_vehicles
  GROUP BY snapshot_date
),

byd AS (
  SELECT
    snapshot_date,
    count(*) AS byd_vehicles
  FROM byd_loaded_vehicles
  GROUP BY snapshot_date
)

SELECT
  l.snapshot_date,
  x.source_refreshed_at,
  -- True when RDW had not refreshed the register on the snapshot date.
  CAST(x.source_refreshed_at AS DATE) < l.snapshot_date AS source_is_stale,
  x.vehicles_api_count                                  AS api_count,
  l.rows_loaded,
  x.vehicles_api_count = l.rows_loaded                  AS counts_match,
  l.passenger_cars,
  l.exported_cars,
  l.cars_missing_nl_registration_date,
  -- BYD is loaded twice a day: by the BYD pipeline and here. The two counts
  -- should be equal. They can differ when RDW refreshed the register between
  -- the two extracts. Empty when the BYD pipeline has no snapshot of that date.
  l.byd_vehicles,
  b.byd_vehicles                                        AS byd_vehicles_in_byd_pipeline,
  l.byd_vehicles = b.byd_vehicles                       AS byd_counts_match
FROM loaded AS l
LEFT JOIN market_extract_log AS x
  ON x.snapshot_date = l.snapshot_date
LEFT JOIN byd AS b
  ON b.snapshot_date = l.snapshot_date;


-- Reconciliation -------------------------------------------------------------------
-- Each mart must add up to the cars it was built from. The update fails when a
-- total is off. PRIVATE keeps this helper out of the catalog.

CREATE OR REFRESH PRIVATE MATERIALIZED VIEW market_reconciliation_check (
  CONSTRAINT mart_total_equals_silver EXPECT (mart_total = silver_total) ON VIOLATION FAIL UPDATE
)
AS
SELECT
  'market_parc_by_brand' AS mart,
  (SELECT sum(active_cars + exported_cars) FROM market_parc_by_brand) AS mart_total,
  (SELECT count(*) FROM market_cars)                                  AS silver_total
UNION ALL
SELECT
  'market_registrations_by_month',
  (SELECT sum(new_registrations) FROM market_registrations_by_month),
  (SELECT count(*) FROM market_cars WHERE first_registration_nl_date IS NOT NULL)
UNION ALL
SELECT
  'market_age_profile',
  (SELECT sum(cars) FROM market_age_profile),
  (SELECT count(*) FROM market_cars WHERE NOT is_exported);
