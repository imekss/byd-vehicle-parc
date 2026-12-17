-- Gold: four tables for an aftersales planner.
--
-- Known limit: the register only shows the cars that are in it today. Monthly
-- history is rebuilt from their registration dates, so a car that was exported
-- disappears from every month, including the months in which it was still here.

USE SCHEMA IDENTIFIER(:gold_schema);


-- Active parc -------------------------------------------------------------------
-- The one definition every mart below uses: passenger cars that have not been
-- exported. A temporary view exists only inside the pipeline.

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

