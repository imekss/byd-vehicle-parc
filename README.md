# BYD vehicle parc in the Netherlands

A daily data pipeline on the open data of RDW, the Dutch vehicle register.
It takes a full snapshot of every vehicle registered under the brand BYD and
turns it into a small set of tables for aftersales planning: how fast the parc
grows, how old it is, when inspections are due, and how much of it also has a
combustion engine.

A second, separate pipeline puts BYD next to a few other brands, to show
where BYD stands and what its aftersales load may look like in a few years.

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
`BYD vehicle parc`, which reads the gold tables; the text of this README does
not repeat them.

![The dashboard BYD vehicle parc](docs/byd-dashboard.png)

*The top of the dashboard on 18 December 2026.*

### BYD next to other brands

| Gold table | Question |
|---|---|
| `market_registrations_by_month` | Who is selling, and is BYD gaining on the others? |
| `market_age_profile` | Whose cars are old enough to need workshop work? |
| `market_parc_by_brand` | How large is each brand's parc, and how is it powered? |
| `market_data_quality_daily` | Can today's comparison be trusted? |

The brands are listed in `reference/brand_groups.csv`: BYD, Tesla, Lynk & Co
and Leapmotor. The file also joins spellings of one brand: the register holds
Tesla as `TESLA` and as `TESLA MOTORS`. Adding a brand is one line in that
file. The dashboard `BYD and other brands` reads these tables.

![The dashboard BYD and other brands](docs/brand-comparison-dashboard.png)

*The top of the comparison dashboard on 18 December 2026.*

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

The brand comparison is a second job, at 11:30, with a pipeline of its own
(`src/market_pipeline/*.sql`) and its own landing volume. It uses the same
extract script, started with the brand groups file instead of one brand. Its
tables carry the prefix `market_` in the same three schemas. It keeps the 14
most recent snapshots and removes older ones
(`src/extract/remove_old_snapshots.py`). The BYD job does not depend on it: if
the comparison fails, the BYD tables are still built.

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
- In the brand comparison, the extract also fails when a brand in the file has
  no vehicles in the register, for example after a typing error. The pipeline
  update fails when a plate is missing or appears twice, a car or a row of
  the brand file has no brand, or a market table does not add up to the
  silver table it was built from.
- BYD is loaded by both jobs. `market_data_quality_daily` compares the two
  counts per snapshot date.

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
resources/                 schemas and volumes, pipelines, jobs, dashboards
src/extract/               the extract, the reference file copy, the snapshot clean-up
src/pipeline/              BYD: bronze.sql, silver.sql, gold.sql
src/market_pipeline/       brand comparison: bronze.sql, silver.sql, gold.sql
src/dashboard/             the two dashboard definitions
reference/                 model_mapping.csv, brand_groups.csv
docs/                      the pictures in this README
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

   The brand comparison is a job of its own and takes about six minutes:

   ```bash
   databricks bundle run -t dev market_daily
   ```

The tables appear in `byd_parc.dev_<your user>_bronze`, `_silver` and `_gold`,
and the dashboards under your name. In `dev` the schedules are paused and no
email is sent.

The `prod` target writes to `bronze`, `silver` and `gold`, runs on the
schedules and sends the failure emails. It can only be deployed from the `main` branch:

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
snapshot to `data/landing`, which Git ignores. Add
`--brands-file reference/brand_groups.csv` to fetch every brand in that file
instead of BYD alone.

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
- **The brand comparison is separate from the BYD pipeline.** It has its own
  job, pipeline, landing volume and tables. The BYD pipeline was not changed
  to make room for it, and a problem with another brand's data cannot stop
  the BYD tables. The price is that the powertrain and age rules exist in two
  SQL files.
- **Brands are compared at brand level.** There is no model mapping for the
  other brands. Mapping their free-text model names by hand would be most of
  the work and is not needed for the questions above.
- **In the comparison, new registrations include exported cars.** A car that
  left the country was still sold here. Brands differ a lot in how many of
  their cars were exported, so counting only the active parc would understate
  the past sales of some brands much more than of others. Parc size and age
  still use the active parc.
- **Full snapshots there too, for now.** The comparison loads about ten times
  as many vehicles as BYD alone, which still takes only minutes. An
  incremental load would need the API's row update time to be reliable, and
  would not see a plate that left the register. The extract therefore stores
  that update time with every row of the comparison, so its reliability can
  be checked against real day-to-day changes before anything depends on it.
- **Kept small on purpose.** One extract script, and one job and one pipeline
  per subject. No second orchestrator and no separate transformation tool:
  the jobs and the pipelines already do both.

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
- **The comparison shows shares among the listed brands, not market share.**
  The rest of the Dutch market is not loaded. The column is named
  `pct_of_compared_brands` for that reason.
- **The comparison has no history of its own.** It keeps 14 snapshots, enough
  to compare days, and rebuilds every month from registration dates. A car
  that was scrapped or removed from the register is in no month.
- **The current month is incomplete.** The registration date of a new car
  often arrives in the register after the car itself. `market_registrations_by_month` marks
  the month of the snapshot as provisional, and the dashboard leaves it out.
- **The comparison dashboard names its brands.** Its three counters are about
  BYD, and the chart colours are set for the four brands in the file. A brand
  added to the file has no colour set for it yet.
- **A published dashboard can show earlier figures.** Databricks caches the
  query results; the refresh button on the dashboard reloads them.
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
