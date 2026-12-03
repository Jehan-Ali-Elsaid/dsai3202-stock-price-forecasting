# Stock price forecasting - Phase 1

**DSAI3202 Fall 2026 | Jehan Ali Elsaid | Student ID 60100358**

I built and ran a data foundation for daily stock-close forecasting using **34,646,258 records**. The latest Azure Data Factory workflow reads the original CSV from my stock lake and writes Parquet into year folders in the same account. I verified the full-run row counts, read back a 1962 partition, measured the benefit of the layout, and traced extreme prices to the original CSV.

The earlier Databricks cleaning, quality-gate and feature runs remain documented as historical results. Their outputs are in the former lab lake; publishing new cleaned data and features entirely in the stock lake is not yet complete. No forecasting model has been trained or evaluated in this phase.

## Project and hypothesis

My task is regression on daily **Close**, using a stock's current opening price and strictly earlier observations. The working prediction time is after the market opens and before that day's close. My working hypothesis is that these inputs will reduce mean absolute error (MAE) compared with **predicted Close = current Open** on a chronological holdout.

This makes the earlier stock-decision proposal testable without claiming trading profitability. The planned comparison uses earlier dates for training, a subsequent validation period and a later test period, with the model and baseline evaluated on identical rows. Preprocessing must be fitted on training data only. The remaining positive-price anomalies and historical-adjustment questions must be addressed before interpreting model errors. Approval of any refinement beyond the original topic should be recorded with the course submission.

## Dataset and architecture

I used Jake Wright's public [9000+ Tickers of Stock Market Data (Full History)](https://www.kaggle.com/datasets/jakewright/9000-tickers-of-stock-market-data-full-history), release 2. The selected uncompressed file, `all_stock_data.csv`, contains **34,646,258 data records** and **3,512,208,588 bytes**. The full selected source was ingested and processed; no modeling sample has been used.

The original CSV was preserved under a content-addressed raw path. Its SHA-256 is:

```text
f29b6abf161eeb97832f1d7ae918e7fe3b67c54334a342710bdb5c48ccb45f98
```

The initial ingestion verified the Azure copy and recorded unchanged raw metadata on a repeat upload. On November 28, I rechecked the local original against the same hash and scanned all records; [the hash check](evidence/azure/source-recheck.txt) and [source-record investigation](evidence/azure/source-extremes-check.json) preserve the results. Refresh is a manual batch for a selected publisher release. A new release requires its own identity, hash and raw path; the current source remains preserved.

| Fields | Actual partitioned staging schema | Clean schema used by the earlier Databricks pipeline |
| --- | --- | --- |
| `Date`, `Ticker` | String, string | Date, string; key `(ticker, date)` |
| `Open`, `High`, `Low`, `Close` | Strings | Double; Close becomes the label |
| `Volume`, `Dividends`, `Stock_Splits` | Strings | Double |
| `trade_year` | Int32 | Routing/partition metadata |

`Stock Splits` is the original CSV column; the destination name is `Stock_Splits`. ADF derives `trade_year` and a routing helper, `output_folder`, from Date. The actual Parquet readback contains the nine original fields plus `trade_year`; `output_folder` supplies the directory. A preview initially suggested date/numeric types, but the saved-file schema showed strings. I recorded that staging schema and checked that its dates parse, leaving validated type conversion to the cleaning stage.

```mermaid
flowchart TD
    K["Public Kaggle CSV"] --> V["Azure VM and AzCopy: hash and ingestion"]
    V --> R["Stock ADLS Gen2: original raw CSV"]
    R --> A["Azure Data Factory: derive year, rename and write"]
    A --> P["Stock processed: year-partitioned Parquet"]
    P --> I["Azure VM and PyArrow: readback and source audit"]
    P -. "Stock-lake publication pending" .-> D["Azure Databricks: prepare, validate, publish"]
    D -.-> S["Stock processed: clean Delta"]
    D -.-> C["Stock curated: catalog, reports and features"]
```

The current account is **`stockforcasting60100358`**, in resource group **`rg-dsai3202-jahan-60100358`**, Qatar Central.

| Container and project path | Content and status |
| --- | --- |
| `raw/stock_phase1/releases/<CSV_SHA>/all_stock_data.csv` | Preserved original source |
| `processed/stock_phase1/copy_trials/run-01/` | First Copy exercise; a second run also targeted this location |
| `processed/stock_phase1/copy_trials/run-02/` | Separate parameterized Copy exercise |
| `processed/stock_phase1/stocks/release-2/trade_year=YYYY/` | Full partitioned staging output; **63 year folders, 89 Parquet files** |
| `processed/stock_phase1/silver/` | Intended stock-lake clean-data destination; publication pending |
| `curated/stock_phase1/project_data/` | Intended stock-lake reports, metadata and features destination; publication pending |

`<CSV_SHA>` is the full hash above. `release-2` identifies the source release and the recorded ADF run identifies this execution. This directory layout does not itself provide an overwrite-prevention guard.

The earlier [handoff receipt](evidence/azure/databricks_lab_handoff.json) and [catalog entry](evidence/azure/job-867374748807312/catalog.json) still identify stock-data artifacts in `amazonlake60100358`. These are historical paths, not new stock-account outputs. The dataset was Kaggle stock history throughout; the Amazon Electronics lab dataset was not used.

## Run the pipeline

I configured factory **`adf-stock-60100358`** and ADLS Gen2 linked service **`ls_stock_lake`**, using the factory's system-assigned managed identity. The course setup requires Storage Blob Data Contributor on the stock lake for the factory, and appropriate blob-data permissions for the VM user. The Ubuntu VM uses Azure CLI, its Data Factory extension, AzCopy and Python; readbacks use a separate `.venv-inspect` environment with PyArrow. The data-flow activity reported Spark 3.5 and execution in Qatar Central.

The two published workflows are:

| Workflow | Execution and input settings |
| --- | --- |
| Copy | `pl_ingest_stock_csv`, activity `copy_stock_csv_to_parquet`; `source_file=all_stock_data.csv`; `target_folder=stock_phase1/copy_trials/run-01` or `run-02` |
| Partitioned output | `pl_transform_stocks`, activity `partition_stocks`, data flow `df_stock_partitioned`; source dataset `fname=all_stock_data.csv`; concurrency 1; retry 0; Small compute, 8 cores |

The data flow is **sourceStocks -> deriveYear -> deriveFolder -> selectStockColumns -> sinkStocks**. It derives `trade_year`, builds `stock_phase1/stocks/release-2/trade_year=...`, renames the split column, and uses **Name folder as column data = output_folder** with dataset `ds_stock_partitioned` rooted at `processed`. Clear the folder is disabled.

For a fresh output location, I published the configuration and used **Add trigger -> Trigger now**, then checked the activity in Monitor. The full triggered run reads the complete source; preview row limits do not define its population. Repeating the Copy with `run-02` demonstrates parameterized routing, not idempotence. The current transformation has not demonstrated an automatic safe rerun; existing output must be inspected before another write to the same prefix.

Detailed current settings, fixed-window evidence-export commands and the remaining Databricks migration steps are in [docs/SETUP.md](docs/SETUP.md). The repository's existing `azure/adf/*.json` describes the earlier guarded conversion, and is retained as historical configuration. I subsequently exported the new stock-factory definitions and run records on the VM; those native files still need to be committed. The earlier [ADF export](evidence/azure/adf.pipeline.export.json), [Databricks job export](evidence/azure/databricks-job.yaml), [historical setup](docs/SETUP_HISTORICAL.md), [pipeline source](phase1_pipeline.py), [project contract](project.json) and [dependencies](requirements-local.txt) reproduce the historical implementation. The pipeline source used for its verified runs was commit `33458028d49b505c4108a4a4ced12790ca884695`.

The VM exports are stored under `evidence/azure/stock-factory-exports/` (eight definitions, including `trigger.json`) and `evidence/azure/stock-runs/<run-id>/` (`run.json` and `activities.json` for each of the four runs). These are confirmed saved on the VM, but their complete native contents must be added to GitHub; this documentation package does not reconstruct Azure definitions from summaries.

Stock-lake Databricks access, a verified handoff for the new partitioned input, updated job parameters and new full/reuse/failure evidence remain to be completed. The single-file historical handoff cannot simply be relabelled as verification of a directory of new files.

## Results and features

### Current stock-lake ADF runs

| Run | ID | Observed result |
| --- | --- | --- |
| Copy to `run-01` | `d60ca1ce-451f-41d2-883d-8d3a8eb534fb` | 34,646,258 rows read/copied; one file; 320 seconds |
| Repeated Copy to `run-01` | `dd3fcb62-0636-4d36-98e0-c6fe1d766773` | Same row count and file size reported; 300 seconds. This was initially mislabelled `run-02`, then corrected after inspecting the parameters |
| Actual Copy to `run-02` | `5ee0b101-38df-40f8-b2fe-04a65931065d` | **Succeeded; 34,646,258 rows read and copied**; parameters confirm `target_folder=stock_phase1/copy_trials/run-02` |
| Full partitioned transformation | `a7ad42d5-00a4-4b01-9d6a-674e2f20a7f2` | **34,646,258 source rows = 34,646,258 sink rows**; 1,860,151,566 Parquet bytes written |

The [current-run summary](evidence/reported/2026-11-28/stock-pipeline-summary.json) transcribes the supplied activity outputs and corrected run IDs. These summaries are distinguished from direct Azure exports in [the provenance note](evidence/reported/2026-11-28/provenance.json). The Copy outputs reported `VerificationResult=NotVerified`; matching row counts do not establish cell-by-cell equality. The current run-02 monitoring output confirms its row counts and destination; its duration and byte metrics are not inferred from a different run. The data flow's 27 Spark processing partitions are separate from its 63 year folders. `Purview: NotReported` is consistent with using equivalent metadata under the brief rather than claiming Purview integration.

### Readback and layout measurements

I downloaded the complete **1962 partition**, one file of **386,297 bytes**. It contained **7,497 rows**. Required columns were present, every stored Date parsed, and every checked Date/trade_year agreed with 1962. The initial native-date assertion failed because the stored dates were strings; the corrected check documents the schema and validates parsing rather than changing the data. This partition check supplements the full-run row counts; it is not full-data semantic validation.

The full staging output contains **89 files in 63 folders, from 1962 through 2024**. For 2013, two files contain **1,133,426 rows** and **68,145,721 bytes**. Reading only Close produced:

| 2013 statistic | Value |
| --- | ---: |
| Finite Close values | 1,133,416 |
| Missing Close values | 10 |
| Invalid/nonfinite Close values | 0 |
| Nonpositive Close values, included in the mean | 5,589 |
| Mean of finite Close values | -1.2165180994825092 x 10^22 |
| Minimum Close | -8.210044423351318 x 10^25 |
| Maximum Close | 3,628,799,885,312 |
| Compressed Close-column payload | 14,688,437 bytes |

The population is the entire **uncleaned 2013 staging partition**, not a sample and not the accepted population below. The negative mean is a diagnostic of extreme values, not a meaningful market-price comparison. The [layout/readback summary](evidence/reported/2026-11-28/layout-and-readback.json) preserves the measurements.

### Investigation of 1.51 x 10^28

I verified the original CSV's SHA-256 and scanned all **34,646,258 source records**. The maximum finite raw Close was **1.5072897744279783 x 10^28**, found for **PTPIF on 2010-10-26**, at data record **13,350,028**. The scan found **208 numeric matches** to this value; the saved examples are PTPIF records. I did not infer that all 208 matches belong to one ticker from those examples alone.

I also compared two 2013 records against the processed Parquet:

| Ticker and date | Original CSV Close | Comparison |
| --- | --- | --- |
| PTPIF, 2013-01-02 | `-8.210044423351318e+25` | Numerically equal to Parquet `-8.210044423351318E25` |
| TOPS, 2013-07-29 | `3628799885312.0` | Numerically equal to Parquet `3.628799885312E12` |

The [source comparison](evidence/azure/source-extremes-check.json) establishes that these anomalies were already present in the original CSV. For the two selected 2013 values, scientific-notation formatting changed but the numeric value was preserved. This does not verify their economic meaning or the correctness of other fields and rows. The cause has not been established; adjustment practices or publisher correctness must be checked before making an attribution.

The earlier quality contract rejects nonpositive prices but has no upper-price plausibility rule, allowing very large positive finite values to pass if other checks succeed. Source provenance is now verified, while the treatment of unverified positive extremes remains open. I have not silently replaced values, removed a ticker, imposed an arbitrary cap or claimed that this issue is fixed. Any revised policy must state its rationale, row impact and new versions. [docs/EXTREME_CLOSE_REVIEW.md](docs/EXTREME_CLOSE_REVIEW.md) records the investigation and limits.

### Historical Databricks cleaning, quality and catalog

These results belong to the **earlier deployment in `amazonlake60100358`**. They have not been relabelled as stock-lake results.

| Experiment | Evidence | Observed result |
| --- | --- | --- |
| Raw ingestion rerun | [Before](evidence/azure/raw_before_rerun.json), [after](evidence/azure/raw_after_rerun.json), [verification log](evidence/azure/raw_upload_rerun.log) | Same raw path, ETag, modified time and byte count; source hash matched |
| Guarded ADF rerun | [Activity output](evidence/azure/adf_csv_to_parquet_rerun_output.json) | Existing output found; conversion skipped |
| Full prepare/validate/publish | [867374748807312](evidence/azure/job-867374748807312/run.json), [quality](evidence/azure/job-867374748807312/quality.json) | **34,646,258 input = 33,451,152 accepted + 1,195,106 rejected**; 3.45% rejected |
| Safe Databricks rerun | [2326475523307](evidence/azure/job-2326475523307/run.json) | Reused the original output version |
| Separate quality fixture | [849984634809090](evidence/azure/job-849984634809090/run.json), [gate](evidence/azure/job-849984634809090/gate.json) | Four input records rejected; validation failed; publish skipped |

The job checks missing values, types, keys, price positivity, OHLC consistency and duplicates, retaining rejection reasons. Its provisional gate stops publication for zero accepted rows or a rejection fraction above **10%**. Exact duplicates retain one copy; conflicting normalized records for the same key are quarantined. Passing that contract does not establish economic price plausibility.

Input version was `557cee81744d3f3e75987d974d703488af0fe3c4cb1ee89bb97789404314f5c4`; output version was `e35752aaf4631de76015ac358c1f8c3d96d3ac2314c23c7e2935a3ce7d7137fa`. The [catalog entry](evidence/azure/job-867374748807312/catalog.json) records column types, keys, assumptions, code/input/output versions, reports and exact clean/feature/quarantine paths. This is the equivalent metadata structure permitted by Phase 1; automatic Unity Catalog lineage is not claimed for these file-based writes.

### Historical accepted-population EDA and features

The historical [EDA report](evidence/azure/job-867374748807312/eda.json) covers all **33,451,152 accepted rows**, across **9,311 tickers** and **15,819 dates**, from **1962-01-02 to 2024-11-04**. This is distinct from the current uncleaned staging population.

![Accepted stock records by year, historical full run](evidence/plots/rows_per_year.png)

Later years contribute substantially more records to pooled results. The final year ends on November 4 and is incomplete. Chronological and ticker-group evaluation is therefore important.

![Close quantile summary, historical accepted population](evidence/plots/close_distribution.png)

Median Close was approximately **11.55**, with the middle 50% between **3.77 and 29.23**. The figure shows five approximate quantiles, not reconstructed histogram frequencies. The reported upper endpoint is now traced to the original CSV, while its economic validity remains unresolved. Pooled Open-Close correlation rounded to **1.0** and cannot be treated as forecasting performance. The report also recorded **4,537,809 zero-volume rows** and **4,055,707 closes outside approximate IQR fences**. [analysis/plot_results.py](analysis/plot_results.py) reproduces the figures from that saved EDA.

The historical job published `features_v1` at the catalog's recorded path. It used this small feature set:

| Feature | Type | Source and definition | Availability at prediction time |
| --- | --- | --- | --- |
| `open_price` | Double | Current session's Open | Once the session opens |
| `previous_close` | Double | Previous accepted Close for the ticker | After that earlier session closes |
| `mean_close_previous_5` | Double | Mean of five strictly earlier accepted closes | After the five earlier sessions close |
| `previous_range_fraction` | Double | Previous accepted `(High - Low) / Close` | After the earlier session closes |
| `log_previous_volume` | Double | `log(1 + previous accepted Volume)` | After the earlier session closes |

Current Close is the label. Same-day High, Low, total Volume, Dividends and Stock Splits are excluded from predictors because their prediction-time availability is not established. The previous-close, previous-range and log-previous-volume features each had 9,311 missing values; the five-observation mean had 46,515. Earlier accepted rows may skip holidays, missing records or quarantined observations. Model/baseline comparisons must handle these gaps consistently. Historical adjustments, currencies, exchanges and ticker reuse require further review to prevent leakage or misleading cross-ticker interpretation.

## Resource use and contributions

The measured year-partitioned output is **1,860,151,566 bytes**, **47.04% smaller** than the raw CSV. The Copy exercise wrote **2,182,524,492 bytes**, a different layout/encoding result. I do not attribute the entire size difference to partitioning alone.

For a year-filtered workload, the 2013 folder represents only **3.66%** of the stored Parquet bytes, so selecting it skips **96.34%** of file bytes outside that year. This supports choosing a low-cardinality year layout for chronological exploration rather than a directory for every ticker/date combination. The Close column's compressed payload was **14,688,437 bytes**. These column-chunk bytes exclude other read overhead and do not represent measured network traffic: the manual download transferred all **68,145,721 bytes** in the two 2013 files.

The full transformation reported approximately **0.877 core-hours**, with execution in Qatar Central. Core-hours and Copy DIU-hours are usage quantities, not currency costs. In the historical Databricks runs, notebook-stage time fell from **185.256 seconds** for the full run to **4.074 seconds** for reuse; those timings exclude cluster startup and scheduling.

I, Jehan Ali Elsaid, configured and ran the Azure resources, checked source hashes and run metrics, corrected parameter/path mistakes, completed readbacks and layout measurements, and executed the source-anomaly investigation. ChatGPT supplied code drafts, commands and documentation assistance; Databricks Genie Code supplied the Spark Connect diagnosis. I reviewed/applied changes and verified their reported behavior. The [pipeline walkthrough](docs/PIPELINE_WALKTHROUGH.md) supports explaining the implementation at the presentation.

I adapted Lab 3 for ADLS ingestion, Lab 4 for parameterized Copy and year-partitioned ADF processing, Lab 5 for cleaning/Delta, Lab 6 for prepare/validate/publish and controlled failure, and Lab 7 for versioned features. The stock schema, ticker/date key, OHLC rules and point-in-time features replace the labs' review-specific fields and logic. The supplied guides are exported as [lab-5-student.txt](references/labs/lab-5-student.txt) and [lab-6-student.txt](references/labs/lab-6-student.txt), with [source filenames and adaptations](references/labs/README.md). These are repository-relative files rather than private ChatGPT links.

Cleanup consists of turning Data flow debug off, leaving any schedule stopped, terminating unneeded Databricks compute and deallocating the VM after saving evidence. Existing sources and results are retained for grading. I verified `tr_daily_stocks` is **Stopped** and attached to `pl_transform_stocks`. The new stock-lake Databricks handoff and publication remain unverified. The instructor needs repository access and authorized Azure access to the recorded paths. The final documentation commit must be identified after these files are committed; this revision does not invent a submitted commit.

## Lab 6 — Stock Pipeline and Quality Gate

The stock forecasting pipeline runs as three dependent Databricks
tasks: `prepare → validate → publish`.

- **Prepare:** retains the input, applies stock-cleaning rules, and
  saves provisional accepted records, rejected records and a profile.
- **Validate:** checks schema, row accounting, stock rules,
  ticker/date uniqueness and the rejection threshold.
- **Publish:** requires a passing validation result before publishing
  Silver data, features, catalog information and completion evidence.

Each run uses separate output folders. Publication does not overwrite
earlier successful runs.

### Successful baseline

Run `152883097264826` completed all three tasks successfully.

| Measure | Result |
|---|---:|
| Input records | 34,646,258 |
| Accepted records | 33,446,410 |
| Rejected records | 1,199,848 |
| Rejection rate | 3.46% |
| Maximum permitted rejection rate | 10% |
| Invalid accepted records | 0 |
| Duplicate ticker/date keys | 0 |
| Published Silver Delta version | 0 |

Row accounting balanced:

34,646,258 input = 33,446,410 accepted + 1,199,848 rejected.

The pipeline registered the following tables in
`dsai3202_databricks.s_60100358`:

- `stock_silver_v3_152883097264826`
- `stock_features_v2_run_152883097264826`

Evidence:
[Quality gate](evidence/lab6/success/152883097264826/gate.json) |
[Publication report](evidence/lab6/success/152883097264826/success.json)

### Safe rerun and full-content comparison

Run `989130194284943` reused the baseline's retained input and
recomputed the cleaned data and features into new output folders.

The comparison used `exceptAll` in both directions across every
output column. This checks complete row values and duplicate
multiplicity; matching row counts alone would not prove equivalence.

| Comparison | Result |
|---|---|
| Same input version | Passed |
| Same Silver content | Passed |
| Same feature content | Passed |

The inspector reported:

> SAME CONTENT: complete Silver and feature rows compared in both directions.

The rerun has its own output version and paths, while retaining
equivalent Silver and feature content.

Evidence:
[Full-content comparison](evidence/lab6/comparison/989130194284943/comparison.json)

### Controlled bad-input test

Run `751026847144887` used a separate synthetic stock fixture with
four deliberately invalid records:

- Missing Close.
- Inconsistent OHLC prices.
- Missing ticker.
- Negative volume.

The test produced 4 input records, 0 accepted records and 4 rejected
records.

| Task | Observed result |
|---|---|
| Prepare | Succeeded |
| Validate | Failed as intended |
| Publish | Skipped |

Validation stopped the workflow because:

- `accepted_nonempty` failed: no valid records remained.
- `reject_fraction` failed: the rejection rate was 100%, exceeding
  the configured 10% threshold.

The failed job status is the expected outcome of this experiment.
It demonstrates that invalid input cannot proceed to publication.

### Verification that the baseline remained unchanged

After the controlled failure, the inspection notebook verified:

- No test Silver data, features, catalog or success marker existed.
- The baseline's recorded publication state and Delta version
  remained unchanged.
- Baseline Silver content matched its retained accepted candidate.
- Baseline features matched features recomputed from that candidate.

The inspector reported:

> BLOCKED SAFELY: no test publication; baseline metadata/version and complete output contents verified.

Provisional test records and failure reports remain available as
evidence; they are not published modeling outputs.

Evidence:
[Failed quality gate](evidence/lab6/controlled_failure/751026847144887/gate.json)

### Reproducibility

All three experiments recorded the same code version:

`768181948c44f6eb194685bc07f60c53a2259578`

The successful runs recorded:

- Spark: 4.1.0
- Python: 3.12.3
- Matplotlib: 3.10.0
- Storage account: `stockforcasting60100358`

The workflow demonstrates successful publication, repeatable output
content and safe rejection of invalid input. Passing these checks
does not establish economic validity or eliminate modeling risks;
those require the accompanying EDA, feature-availability review and
temporal evaluation.

## AI use

I used **ChatGPT/Codex** and **Databricks Genie Code**. The following entries distinguish requests and verified responses; [docs/AI_USE.md](docs/AI_USE.md) contains the expanded request-level record, including earlier troubleshooting.

| Tool | Request | Response | My changes and verification |
| --- | --- | --- | --- |
| ChatGPT | Adapt Phase 1 and Labs 3-7 to stock data | Pipeline, contract, fixture and initial instructions | Used the stock schema and ran the Azure workflows |
| ChatGPT | Preserve the CSV and demonstrate a raw rerun | Hash-based paths, receipts and metadata comparisons | Verified hashes and unchanged raw metadata in the original ingestion |
| ChatGPT | Build the ADF Copy exercise | Datasets, parameters and mapping | Corrected container boxes, renamed Stock Splits and checked run outputs |
| ChatGPT | Create a separate run-02 | Trigger-parameter guidance | Found two runs had targeted run-01, corrected the record and created actual run-02 |
| ChatGPT | Adapt the year-partitioned data flow | Year/folder expressions, Select rename and sink settings | Published and ran the full flow; checked row counts and year folders |
| ChatGPT | Read back the saved Parquet | PyArrow inspection code | First native-date assumption failed; documented string storage and verified all 7,497 sampled-partition dates parse and match 1962 |
| ChatGPT | Measure year and column selection | Metadata and 2013 Close-query scripts | Measured bytes, row accounting, missing/nonpositive values and extreme Close statistics |
| ChatGPT | Trace extreme values to the original source | Hash check and full CSV scan | Verified 34,646,258 source records, two numeric comparisons and 208 matches to the reported maximum |
| Databricks Genie Code | Diagnose the Spark Connect write failure | Changed three `errorifexists` writes to `error` | Reviewed and committed the matching source and checked the historical successful/reuse/failure runs |
| ChatGPT/Codex | Rewrite the README after feedback | Report-style text, guide exports, plots and evidence explanations | Supplied actual results and corrections; this update keeps source provenance separate from unverified economic validity and pending migration |

AI assistance did not establish the publisher's adjustment policy or validate the extreme prices economically. No positive-extreme exclusion policy or new stock-lake Databricks result is claimed in this revision.
