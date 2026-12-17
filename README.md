# BYD vehicle parc in the Netherlands

A daily data pipeline on the open data of RDW, the Dutch vehicle register.
It takes a full snapshot of every vehicle registered under the brand BYD and
turns it into a small set of tables for aftersales planning: how fast the parc
grows, how old it is, when inspections are due, and how much of it also has a
combustion engine.

It runs on Databricks, is deployed with a Databricks Asset Bundle, and works on
Databricks Free Edition.

## What it answers

| Gold table | Question |
|---|---|
| `parc_by_model_month` | How fast is the parc growing, and in which models? |
| `parc_age_profile` | How many cars are at the age where wear parts are replaced? |
| `inspections_due_by_month` | When does workshop load arrive? |
| `powertrain_mix` | How much of the parc also needs engine service parts? |
| `data_quality_daily` | Can today's numbers be trusted? |

The active parc is every passenger car that has not been exported. All four
planning tables use that one definition. Current figures are on the dashboard
`BYD vehicle parc`, which reads the gold tables; this README does not repeat
them.

## How it works

```
RDW API --> extract --> volume --> bronze --> silver --> gold --> dashboard
            (Python)    (files)    |---- one pipeline, SQL ----|
```

One job runs every day at 11:00 Europe/Amsterdam, after RDW's morning refresh.

1. **Extract** (`src/extract/rdw_extract.py`). Fetches every vehicle of the
   brand and the fuel rows of those vehicles, and compares the result with the
   API's own count. Rows are written as the API returns them, one folder per
   day. Nothing is written unless the checks pass.
2. **Mapping** (`src/extract/publish_mapping.py`). Copies
   `reference/model_mapping.csv` to the volume. The register holds model names
   as free text; this file maps each raw name to a model and a variant.
3. **Pipeline** (`src/pipeline/*.sql`). A Lakeflow declarative pipeline in SQL.
   - Bronze: the raw rows of every snapshot, all columns as text.
   - Silver: `vehicles_current` (the latest snapshot, typed and cleaned, one
     row per plate), `vehicle_changes` (what was new, removed or changed
     between one snapshot and the next) and `model_mapping`.
   - Gold: the tables above.

If the extract fails, the pipeline does not run, and the job sends an email.

## Data quality checks

- The extract fails when the rows fetched differ from the API count, when a
  plate appears twice, or when the API returns nothing.
- The pipeline update fails when a plate is missing, a vehicle is not of the
  expected brand, a plate appears twice in `vehicles_current`, a mapping row
  has no model, or a gold table does not add up to the silver table it was
  built from.
- Unmapped model names, unknown powertrains and registration dates in the
  future are counted, not rejected. They show in the pipeline's data quality
  tab; unmapped model names are also counted per day in `data_quality_daily`.
- `data_quality_daily` also records whether RDW had refreshed the register on
  the snapshot date.

## Stack

| Part | Tool |
|---|---|
| Extract | Python, `requests` |
| Landing files | Unity Catalog volume |
| Bronze, silver, gold | Lakeflow declarative pipeline, SQL, serverless |
| Schedule and alert | Databricks job |
| Deployment | Databricks Asset Bundle, targets `dev` and `prod` |
| Tests and CI | pytest, GitHub Actions |

## Repository layout

```
databricks.yml             the bundle: variables and the two targets
resources/                 schemas and volume, pipeline, job, dashboard
src/extract/               the extract and the mapping copy
src/pipeline/              bronze.sql, silver.sql, gold.sql
src/dashboard/             the dashboard definition
reference/                 model_mapping.csv
tests/                     unit tests, no network needed
```

## Run it yourself

You need a Databricks workspace with Unity Catalog and serverless compute, and
the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install)
logged in to it.

1. Create the catalog once, in the SQL editor:

   ```sql
   CREATE CATALOG IF NOT EXISTS byd_parc;
   ```

2. Deploy the development target and run the job:

   ```bash
   databricks bundle deploy -t dev
   databricks bundle run -t dev byd_parc_daily
   ```

The tables appear in `byd_parc.dev_<your user>_bronze`, `_silver` and `_gold`,
and the dashboard under your name. In `dev` the schedule is paused and no
email is sent.

The `prod` target writes to `bronze`, `silver` and `gold`, runs on the schedule
and sends the failure email. It can only be deployed from the `main` branch:

```bash
databricks bundle deploy -t prod
```

Three variables can be overridden with `--var`:

| Variable | Default | Use |
|---|---|---|
| `catalog` | `byd_parc` | Catalog that holds every schema |
| `alert_email` | the user who deploys | Receives the failure email in `prod` |
| `warehouse_id` | the warehouse named `Serverless Starter Warehouse` | Runs the dashboard queries |

### Tests and a local extract

```bash
python -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest
.venv/bin/python src/extract/rdw_extract.py --output-dir data/landing
```

The tests use no network. The last command calls the RDW API and writes one
snapshot to `data/landing`, which Git ignores.

## Decisions

- **A full snapshot every day, no incremental load.** A plate that leaves the
  register can only be found by comparing two full lists, and the whole brand
  is fetched in well under a minute, so an incremental load would save
  nothing. Keeping every snapshot is also what makes `vehicle_changes`
  possible.
- **Raw first, typed later.** The extract writes rows exactly as the API
  returns them, and bronze keeps every column as text. Dates and numbers are
  parsed in silver. A value in an unexpected format then cannot break the
  load into bronze, and silver can be rebuilt from the files at any time.
- **Bronze is rebuilt from the files on every run.** A second run on the same
  day replaces that day's files. A rebuild always reflects the files as they
  are; a streaming load would not pick up a replaced file.
- **Business rules live in SQL.** Python only fetches and checks the data.
  Everything a planner could disagree with (what counts as the active parc,
  how a powertrain is derived, which date defines age) is in `silver.sql` and
  `gold.sql`.
- **One definition of the active parc.** Passenger cars that have not been
  exported. It is written once in `gold.sql` and every planning table reads
  it, so two tables cannot disagree about the total.
- **Two dates, on purpose.** Age counts from the first registration anywhere,
  because wear follows the age of the car. Parc growth counts from the first
  registration in the Netherlands, because that is when the car joined the
  Dutch parc.
- **Powertrain comes from the fuel rows.** Electricity only is a
  battery-electric car; electricity and another fuel is a plug-in hybrid.
  Anything else is labelled `OTHER` and counted, not guessed.
- **The model mapping is a file in Git.** The register holds model names as
  free text. The mapping is small, changes rarely and deserves a review, so it
  is a CSV changed through pull requests. Names are matched exactly; a name
  that is not in the file becomes `UNMAPPED` and is counted, never dropped.
- **Fail on wrong numbers, count what needs a look.** The run stops when the
  result would be wrong: a missing or duplicate plate, a count that does not
  match the API, a gold table that does not add up to silver. It keeps going,
  and counts, when a person should decide: an unmapped name, an unknown
  powertrain.
- **Dev and prod in one workspace.** They are kept apart by schema name, and
  `prod` can only be deployed from `main`. The schedule runs and the failure
  email is sent in `prod` only.
- **Kept small on purpose.** One extract script, one pipeline, one job. No
  second orchestrator and no separate transformation tool: the job and the
  pipeline already do both.

## Limits

- **History is rebuilt, not observed.** `parc_by_model_month` is computed from
  the registration dates of the cars in the register today. A car that was
  exported is missing from every past month, including the months in which it
  was still in the Netherlands. Observed history starts with the first
  snapshot.
- **Registered is not the same as on the road.** The register does not say
  whether a car is driven, where it is serviced or by whom. "Not exported" is
  the closest available definition of the active parc.
- **The inspection date is a due date, not a workshop visit.** It is the date
  by which the periodic inspection must be done. It moves when the car is
  inspected, and the inspection can be done at any garage.
- **Cars without a date drop out of the table that needs it.** No Dutch
  registration date: not in `parc_by_model_month`. No inspection date: not in
  `inspections_due_by_month`. No first registration date: age band `unknown`.
  `data_quality_daily` counts the first two every day.
- **RDW does not refresh every day.** On such a day the snapshot shows the
  register as of its last refresh. `data_quality_daily.source_is_stale` marks
  it.
- **A missed day cannot be fetched later.** The API only serves the register
  as it is now. If a run fails and is not repeated the same day, that snapshot
  is gone, and `vehicle_changes` attributes two days of changes to the next
  one.
- **Only the brand field is used.** Vehicles are fetched when their brand is
  exactly `BYD`. A few Denza cars are registered under that brand and appear
  as their own models.
- **New model names need a person.** A name that is not in the mapping shows
  as `UNMAPPED` until the file is updated. The count is in
  `data_quality_daily`.
- **`vehicle_changes` watches eight fields**, among them the registration
  dates, the inspection date, the list price and the export flag. A change in
  any other field is not recorded.
- **The SQL has no unit tests.** The Python is tested without network. The
  SQL is checked by the pipeline's expectations on every run, on real data.
- **One account.** The job runs as the user who deployed it, not as a service
  principal, and CI does not validate the bundle yet.

## Data source

[RDW open data](https://opendata.rdw.nl), published as public domain:

- [Gekentekende voertuigen](https://opendata.rdw.nl/d/m9d7-ebf2), the
  registered vehicles
- [Gekentekende voertuigen brandstof](https://opendata.rdw.nl/d/8ys7-d773),
  their fuels

## AI assistance

Built with Claude Code as a coding assistant. The design, the decisions, the
business rules and the review are mine.

## License

[MIT](LICENSE)
