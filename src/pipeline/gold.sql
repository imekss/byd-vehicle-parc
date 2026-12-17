-- Gold: four tables for an aftersales planner, and one that says whether
-- today's numbers can be trusted.
--
-- Known limit: the register only shows the cars that are in it today. Monthly
-- history is rebuilt from their registration dates, so a car that was exported
-- disappears from every month, including the months in which it was still here.

USE SCHEMA IDENTIFIER(:gold_schema);


-- Inputs from bronze and silver ---------------------------------------------------
-- Each table from another layer is named once, here, in the FROM of a temporary
-- view, and the queries below use the view names. The pipeline does not see
-- IDENTIFIER() inside a WITH block as a dependency: it would then build gold
-- without waiting for the layer below. A temporary view exists only inside the
-- pipeline.

CREATE TEMPORARY VIEW loaded_vehicles AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.vehicles_raw');

CREATE TEMPORARY VIEW extract_log AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :bronze_schema || '.extract_manifests');

CREATE TEMPORARY VIEW mapping AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.model_mapping');

CREATE TEMPORARY VIEW daily_changes AS
SELECT * FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vehicle_changes');


-- Active parc -------------------------------------------------------------------
-- The one definition every mart below uses: passenger cars that have not been
-- exported.

CREATE TEMPORARY VIEW active_parc AS
SELECT *
FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vehicles_current')
WHERE NOT is_exported;


-- How fast is the parc growing, and in which models? ------------------------------

CREATE OR REFRESH MATERIALIZED VIEW parc_by_model_month
COMMENT 'Per month and model: cars first registered in the Netherlands that month, and the running parc size. Active parc only.'
AS
WITH registrations AS (
  SELECT
    model,
    CAST(date_trunc('MONTH', first_registration_nl_date) AS DATE) AS month,
    count(*)                                                      AS new_registrations
  FROM active_parc
  WHERE first_registration_nl_date IS NOT NULL
  GROUP BY model, CAST(date_trunc('MONTH', first_registration_nl_date) AS DATE)
),

snapshot AS (
  SELECT CAST(date_trunc('MONTH', max(snapshot_date)) AS DATE) AS month
  FROM active_parc
),

model_period AS (
  SELECT
    r.model,
    min(r.month) AS first_month,
    max(s.month) AS last_month
  FROM registrations AS r
  CROSS JOIN snapshot AS s
  GROUP BY r.model
),

-- Every month from a model's first registration up to the snapshot month, so
-- the running total has no gaps in months without registrations.
model_months AS (
  SELECT
    model,
    explode(sequence(first_month, last_month, INTERVAL 1 MONTH)) AS month
  FROM model_period
)

SELECT
  mm.month,
  mm.model,
  coalesce(r.new_registrations, 0) AS new_registrations,
  sum(coalesce(r.new_registrations, 0)) OVER (PARTITION BY mm.model ORDER BY mm.month) AS parc_size
FROM model_months AS mm
LEFT JOIN registrations AS r
  ON  r.model = mm.model
  AND r.month = mm.month;


-- How many cars are at the age where wear parts are replaced? ---------------------

CREATE OR REFRESH MATERIALIZED VIEW parc_age_profile
COMMENT 'Active parc by model, powertrain and age band. Age is whole years since the first registration anywhere.'
AS
SELECT
  model,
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
FROM active_parc
GROUP BY ALL;


-- When does workshop load arrive? --------------------------------------------------
-- The periodic inspection (APK) is due four years after first registration and
-- then more often. Cars whose date has already passed stay in their real month,
-- so overdue inspections remain visible.

CREATE OR REFRESH MATERIALIZED VIEW inspections_due_by_month
COMMENT 'Active parc by the month in which the periodic inspection is due, model and powertrain. Cars without an inspection date are left out.'
AS
SELECT
  CAST(date_trunc('MONTH', inspection_due_date) AS DATE) AS due_month,
  model,
  powertrain,
  count(*) AS cars
FROM active_parc
WHERE inspection_due_date IS NOT NULL
GROUP BY ALL;


-- How much of the parc also needs engine service parts? ---------------------------

CREATE OR REFRESH MATERIALIZED VIEW powertrain_mix
COMMENT 'Active parc by model and powertrain, with the share of each powertrain within the model.'
AS
SELECT
  model,
  powertrain,
  count(*)                                                              AS cars,
  round(count(*) * 100.0 / sum(count(*)) OVER (PARTITION BY model), 1)  AS pct_of_model
FROM active_parc
GROUP BY model, powertrain;


-- Can today's numbers be trusted? --------------------------------------------------
-- One row per snapshot date, computed from bronze so that every past day keeps
-- its row.

CREATE OR REFRESH MATERIALIZED VIEW data_quality_daily
COMMENT 'One row per snapshot date: what the API counted, what was loaded, and the counts a planner should look at before trusting the marts.'
AS
WITH loaded AS (
  SELECT
    v.snapshot_date,
    count(*)                                                AS rows_loaded,
    count_if(v.voertuigsoort = 'Personenauto')              AS passenger_cars,
    count_if(v.voertuigsoort = 'Personenauto' AND v.export_indicator = 'Ja')
                                                            AS exported_cars,
    count_if(v.voertuigsoort = 'Personenauto' AND m.handelsbenaming_raw IS NULL)
                                                            AS cars_with_unmapped_model,
    count(DISTINCT CASE WHEN v.voertuigsoort = 'Personenauto' AND m.handelsbenaming_raw IS NULL
                        THEN v.handelsbenaming END)         AS unmapped_model_names,
    count_if(v.voertuigsoort = 'Personenauto' AND v.datum_eerste_tenaamstelling_in_nederland IS NULL)
                                                            AS cars_missing_nl_registration_date,
    count_if(v.voertuigsoort = 'Personenauto' AND v.vervaldatum_apk IS NULL)
                                                            AS cars_missing_inspection_date
  FROM loaded_vehicles AS v
  LEFT JOIN mapping AS m
    ON m.handelsbenaming_raw = v.handelsbenaming
  GROUP BY v.snapshot_date
),

changes AS (
  SELECT
    snapshot_date,
    count_if(change_type = 'NEW')     AS new_plates,
    count_if(change_type = 'REMOVED') AS removed_plates,
    count_if(change_type = 'CHANGED') AS changed_plates
  FROM daily_changes
  GROUP BY snapshot_date
),

days AS (
  SELECT
    *,
    lag(snapshot_date) OVER (ORDER BY snapshot_date) AS previous_snapshot_date
  FROM loaded
)

SELECT
  d.snapshot_date,
  x.source_refreshed_at,
  -- True when RDW had not refreshed the register on the snapshot date.
  CAST(x.source_refreshed_at AS DATE) < d.snapshot_date AS source_is_stale,
  x.vehicles_api_count                                  AS api_count,
  d.rows_loaded,
  x.vehicles_api_count = d.rows_loaded                  AS counts_match,
  d.passenger_cars,
  d.exported_cars,
  d.unmapped_model_names,
  d.cars_with_unmapped_model,
  d.cars_missing_nl_registration_date,
  d.cars_missing_inspection_date,
  d.previous_snapshot_date,
  -- Empty on the first snapshot, which has no previous day to compare with.
  CASE WHEN d.previous_snapshot_date IS NOT NULL THEN coalesce(c.new_plates, 0) END     AS new_plates,
  CASE WHEN d.previous_snapshot_date IS NOT NULL THEN coalesce(c.removed_plates, 0) END AS removed_plates,
  CASE WHEN d.previous_snapshot_date IS NOT NULL THEN coalesce(c.changed_plates, 0) END AS changed_plates
FROM days AS d
LEFT JOIN extract_log AS x
  ON x.snapshot_date = d.snapshot_date
LEFT JOIN changes AS c
  ON c.snapshot_date = d.snapshot_date;


-- Reconciliation -------------------------------------------------------------------
-- Each mart must add up to the active parc it was built from. The update fails
-- when a total is off. PRIVATE keeps this helper out of the catalog.

CREATE OR REFRESH PRIVATE MATERIALIZED VIEW gold_reconciliation_check (
  CONSTRAINT mart_total_equals_silver EXPECT (mart_total = silver_total) ON VIOLATION FAIL UPDATE
)
AS
SELECT
  'parc_age_profile' AS mart,
  (SELECT sum(cars) FROM parc_age_profile) AS mart_total,
  (SELECT count(*) FROM active_parc)       AS silver_total
UNION ALL
SELECT
  'powertrain_mix',
  (SELECT sum(cars) FROM powertrain_mix),
  (SELECT count(*) FROM active_parc)
UNION ALL
SELECT
  'inspections_due_by_month',
  (SELECT sum(cars) FROM inspections_due_by_month),
  (SELECT count(*) FROM active_parc WHERE inspection_due_date IS NOT NULL)
UNION ALL
SELECT
  'parc_by_model_month',
  (SELECT sum(new_registrations) FROM parc_by_model_month),
  (SELECT count(*) FROM active_parc WHERE first_registration_nl_date IS NOT NULL);
