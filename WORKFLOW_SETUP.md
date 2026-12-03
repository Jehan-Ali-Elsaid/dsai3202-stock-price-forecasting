# Stock project: prepare, validate and publish

This package adapts the executed stock pipeline into three independently scheduled notebook tasks.
Each stage reads a saved handoff; no Python variables or DataFrames need to survive between tasks.
The existing `silver` notebook, the one-task job and all earlier publication evidence remain intact.
All configured storage is in `stockforcasting60100358`.

## Files

| File | Role | Job task? |
| --- | --- | --- |
| `00_common.py` | Shared stock contract, transformations and stage functions | No |
| `01_prepare.py` | Snapshot/reuse input, clean into provisional candidates and save rejects/profile | Yes: prepare |
| `02_validate.py` | Read the saved handoff, check rules and save the gate verdict | Yes: validate |
| `03_publish.py` | Require the passing gate, publish outputs and compare a replay | Yes: publish |
| `04_inspect.py` | Read saved success, replay and controlled-failure evidence | No |
| `stock-workflow.job.template.json` | Prepared three-task job configuration | Replace the compute placeholder before API use |
| `validation.json` | Source identity and local test scope/results | Evidence about preparation, not a live Azure run |

The shared notebook only defines functions and prints a loaded message. Do not add it or the
inspector as job tasks. Each task loads `00_common` with a relative `%run`, so keep all five
notebooks in the same Workspace folder.

## 1. Keep the source version honest

Put the extracted source/configuration files in the existing repository:
`https://github.com/Jehan-Ali-Elsaid/dsai3202-stock-price-forecasting`.
A directory such as `workflows/stocks_v3/` keeps this workflow distinct from historical sources.
Upload the extracted files, not only the ZIP. Review and commit them, then copy the full
40-character commit for the job's `code_version`. The committed template can retain its example
draft value; the actual job export must record the value used for the execution.

If you use the Ubuntu checkout, its local name may still be `~/DSAI3202_Stock_Phase1`.
Check its destination with `git -C ~/DSAI3202_Stock_Phase1 remote -v`; the folder's name does not
determine the GitHub repository. Do not overwrite unrelated local edits.

For an initial development run only, the explicit label
`DRAFT-stock-workflow-v3-2026-12-03` is accepted. It is not a commit. Using a new code version
changes the contract identity; do not relabel old reports with a later commit. Prefer committing
before the three assessed experiments to avoid repeating them for provenance later.

## 2. Import the five notebook sources

1. In Workspace → Users → `60100358@udst.edu.qa` → `DSAI3202_Phase1`, create a folder named
   **`Stock_Workflow`**.
2. Import the five top-level `.py` notebook files into that folder. Do not import `tests/` as
   notebook tasks. Keep the notebook names `00_common`, `01_prepare`, `02_validate`, `03_publish`,
   and `04_inspect`.
3. Attach your existing approved compute to `00_common`, and run it once. It should only print
   `Stock workflow definitions loaded...`; it does not process or publish data.

These are new workflow notebooks. Keep the original `silver` and `stock_pipeline_job` notebooks
as historical evidence. Do not replace an old job's task sources while retaining its old configuration
as if it described the new workflow.

## 3. Create the three-task job

Create a job named **`DSAI3202 Stock Phase 1 - Three Tasks`** with these Notebook tasks:

| Task | Notebook | Depends on | Run if |
| --- | --- | --- | --- |
| prepare | `Stock_Workflow/01_prepare` | none | All succeeded/default |
| validate | `Stock_Workflow/02_validate` | prepare | All succeeded |
| publish | `Stock_Workflow/03_publish` | validate | All succeeded |

For every task use **the existing approved compute used for your stock processing**. Replace the
default `Job_cluster` selection with existing all-purpose compute; do not create another cluster.
Leave task-specific parameters empty. Set retries to **0**, job maximum concurrent runs to **1**,
and leave schedules/triggers unset. Keep ADF writers stopped while creating the first input snapshot.

Add these **job-level parameters**, which are automatically passed to all three notebooks:

| Key | Default for first full run |
| --- | --- |
| lake | stockforcasting60100358 |
| catalog | dsai3202_databricks |
| schema | s_60100358 |
| run_id | `{{job.run_id}}` — type the braces |
| scenario | full |
| compare_to | leave empty |
| code_version | actual 40-character commit; use the current explicit draft only for development |
| max_reject_fraction | 0.10 |
| max_price | leave empty |
| price_policy_note | leave empty |
| register_tables | true |

The `lake` value is fixed to the stock account by validation. A stale draft, unresolved run-ID
placeholder, wrong account or invalid cap stops the task. Do not add the older review-specific
parameters. If using the JSON template via CLI/API, replace all three compute-ID placeholders
and confirm the notebook paths before creating the job.

## 4. Run the three experiments

### A. Successful end-to-end workflow

Run the new job with the first-run values. Expect all three tasks to succeed. Save the **Job run ID**
from the run page. In this workflow it is also the `run_id` used in the folders; it is not the Job ID
or a task run ID.

The first run reads the full original ADF partitioned input, retains a snapshot, performs cleaning,
validates candidates and publishes new private outputs. It does **not** use the old one-task
short-circuit reuse branch. With unchanged data, cutoff and price policy, the expected accounting is
34,646,258 input = 33,446,410 accepted + 1,199,848 rejected; inspect the actual recorded counts.

The work can take several minutes and uses additional storage for the retained input and candidates.
It verifies the new handoffs and dependency graph. Earlier `78bebbb15298...` outputs and tables are
neither overwritten nor deleted.

### B. Replay with full-value comparison

Use **Run now with different parameters**. Set `compare_to` to experiment A's successful **new
three-task Job run ID**. Keep `scenario=full`, the same code version and all cleaning/registration
settings unchanged. Keep `run_id={{job.run_id}}` so the new run has new folders.

Preparation reads A's retained input without making another full raw snapshot. It still recomputes
cleaning and writes a new candidate. Publication rebuilds Silver/features into new run folders and
compares every column in both directions with `exceptAll`, including duplicate multiplicity.
Expect `comparison.json` to contain `same_input_version`, `same_silver` and `same_features` all true,
followed by `SAME CONTENT` in the output.

This is a new successful publication with new run-based paths/output version, not status `reused`.
Equal counts alone do not pass the comparison. Do not use the earlier timestamp-style pipeline IDs
as `compare_to`; their reports use a different workflow layout.

### C. Controlled invalid stock input

Use **Run now with different parameters** again. Set `scenario=quality_test` and `compare_to` to
A's successful workflow run ID. Keep the code version and contract settings identical.

Preparation creates a separate four-record stock fixture and saves its candidate/reject handoff:
missing Close, inconsistent OHLC, negative Volume, and missing Ticker. Expected accounting is
4 input = 0 accepted + 4 rejected. **Prepare succeeds**, **validate fails**, and **publish does not run**
(the UI may show Upstream failed or Excluded).

The gate saves `gate.json` before raising `QUALITY GATE FAILED`. Expected failed rules include
`accepted_nonempty` and `reject_fraction`. An error is the expected test outcome. No test Silver,
features, catalog or success marker should exist. Provisional candidate/rejected files and failure
evidence are expected and are not published model outputs.

Verify the default job setting is still `scenario=full`. A one-run override should not become the
default. Do not loosen rules, rerun all experiments repeatedly, or repair a run with existing folders.
After a genuine bug is fixed, start a fresh job run with a new ID.

## 5. Inspect and save the evidence

Open `04_inspect` and attach the same existing compute. Run its shared-code cell and widget-creation
cell. In the widget panel enter the real workflow `run_id` and matching `scenario`. For a failed test,
also set `compare_to` to its successful baseline. Use the job's code version if changing it from the
default draft. Run the final inspection cell.

- First success: a passing gate and published success report.
- Replay: `SAME CONTENT` backed by the saved full-value comparison.
- Failed test: `BLOCKED SAFELY` after checking no test publication, baseline catalog/version/inventories,
  baseline Silver against its retained candidate, and baseline features against features recomputed
  from that candidate. The full-content checks can take minutes but do not write data.

Reports are under:

```
curated/stock_phase1/project_data/workflow_v3/<scenario>/runs/<JOB_RUN_ID>/
```

Download `input.json`, `profile.json`, `gate.json`, `eda.json`, `coverage.json`, `catalog.json`,
`comparison.json`, `success.json` and both SVG plots from successful runs. For the failed test,
keep `input.json`, `profile.json`, `gate.json`, the rejection evidence and `validate.error.json`.
The earlier publication snapshot captured before the test is in its `input.json`.

Save the graph showing failed validate and blocked publish, and the inspector's verification output.
Export the **actual** job configuration as `stock-workflow.job.export.json` or `.yaml` and preserve the
notebook source. The supplied template is not proof of the real task paths, compute or parameters.

Keep these actual results in the project repository, linked from its report. Record the new run IDs,
exact source/output versions, row accounting, full-population EDA, feature missingness and leakage
risks. A single-source stock project does not require an invented metadata join or a duplicate gold
dataset; the versioned curated feature output is the modeling handoff.

## Storage and cost choice

| Container | New workflow contents |
| --- | --- |
| raw | Existing original CSV remains unchanged |
| processed | `stock_phase1/workflow_v3/<scenario>/runs/<id>/input`, provisional `candidate`, and published `silver` Delta |
| curated | `stock_phase1/project_data/workflow_v3/<scenario>/runs/<id>/rejected`, features, reports and plots |

New external table names include the workflow run ID, and their locations/counts are verified when
created. Use the table names recorded in `success.json`; do not assume the older table names now
refer to new outputs. There is no mutable latest-output pointer and no output overwrite.

The input snapshot costs additional storage but provides reproducibility. A comparison run reuses
that snapshot, avoiding another raw-input copy; it recomputes candidate/Silver/features to demonstrate
value equivalence. Retain the baseline snapshot while any comparison references it. Keep all evidence
needed for marking. Cleanup should be deliberate, after evaluation; no automatic deletion or VACUUM
is included. Terminate idle compute after active work, and keep jobs unscheduled unless required.

## Validation limits and AI-use record

The source cleaning, feature, fixture, JSON, inventory, profiling and plotting functions were reused
from the executed stock notebook; see `validation.json` for function identity and local tests.
The new stage orchestration and contract use a new workflow revision. The original negative-price
and final-date explanations remain hypotheses. The cutoff is recorded as a precaution, without
asserting that the extraction time or publisher adjustment mechanism is known.

Local synthetic tests exercise Spark rows, handoffs, independent validation, content/duplicate
comparisons, feature timing and publication guards. Tests of publication control flow use a
Parquet substitute for the Delta read/write interface; they do not test real Delta transactions,
Unity Catalog permissions or Databricks scheduler behavior. Those require the new Azure runs.
The local test runtime is Spark 4.0.1/Python 3.12; the existing approved Azure runtime previously
reported Spark 4.1.0/Python 3.12.3/Matplotlib 3.10.0. Do not install test PySpark over Databricks' runtime.

Add this specific AI request to the project's AI-use log: separate the executed stock pipeline into
prepare/validate/publish tasks with retained handoffs, replay full-value comparisons and a controlled
failure; returned five project notebooks, a job template, tests and setup instructions. Record your
review, Git commit, chosen compute/parameters and actual Azure results. This package preparation
does not constitute a deployed or successfully executed three-task Azure job.
