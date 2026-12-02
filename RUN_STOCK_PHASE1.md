# Run the adapted stock notebook

`01_stock_silver.py` is a self-contained Databricks notebook source adapted from the supplied Lab 5 `01_silver.py`. It replaces the review-specific schema and rules with the stock contract and adds the Phase 1 quality gate, versions, metadata, initial features and plots. It is a new project entry point; it does not overwrite the older `phase1_pipeline.py` or rewrite historical results.

## 1. Resolve access first

The reported `SELECT on any file` error is not repaired by changing code. The course administrator must configure Unity Catalog storage access for the Databricks storage credential/access-connector identity and grant your notebook user suitable access to:

- `abfss://processed@stockforcasting60100358.dfs.core.windows.net/stock_phase1/`
- `abfss://curated@stockforcasting60100358.dfs.core.windows.net/stock_phase1/`

For the direct paths used here, reads need READ FILES and writes need READ FILES plus WRITE FILES on covering external locations. The underlying storage identity must also have the necessary Azure data access. ADF's `b0239281-5f2a-4c91-990c-28fd377bb7b5` identity is not proof of Databricks access. Do not substitute account keys. Optional external-table registration needs additional catalog/schema/external-table privileges; it is off by default because the brief accepts equivalent metadata.

## 2. Import and configure

1. Download `01_stock_silver.py` to your laptop.
2. In Databricks, open Workspace -> Users -> `60100358@udst.edu.qa` -> `DSAI3202_Phase1`.
3. Import -> File -> select `01_stock_silver.py`. Open the imported notebook.
4. Attach the running `dsai3202-lab5-60100358` all-purpose compute.
5. Run the import/parameter cells. Keep these settings:

| Parameter | Value |
| --- | --- |
| catalog | `dsai3202_databricks` |
| schema | `s_60100358` |
| scenario | `full` |
| code_version | Actual commit containing this notebook for the final run; explicit DRAFT revision is permitted for checking only |
| max_reject_fraction | `0.10` (provisional project policy; document refinements) |
| max_price | Blank unless you have justified and documented a reviewed rule |
| price_policy_note | Blank with no cap; required if max_price is set |
| register_tables | `false` initially; JSON catalog metadata is still written |

All lake URLs are fixed to `stockforcasting60100358`. The source is the complete `processed/stock_phase1/stocks/release-2/` prefix, not copy_trials and not the original downloaded Parquet file. Full-input expected rows are 34,646,258. The notebook reads the actual saved string schema, renames/normalizes columns and checks the year metadata.

Run the SHOW EXTERNAL LOCATIONS cell by itself. Then run the separate read-only preview cell. Stop here if permissions fail. Do not keep rerunning the full job while access is unresolved. The new notebook uses Python `spark.sql(...)` for SQL, avoiding the misplaced `%sql` problem.

## 3. Full execution

Run the definition cells in order, then the execution cell. The notebook runs these stages:

1. Read all source files, count the full input, print year counts, and save/reuse a source receipt.
2. Cast and validate types, missing values, dates, partition year, nonnegative optional numerics and OHLC.
3. Keep one exact normalized duplicate; quarantine every valid conflicting-key record. Save rejected records with their first failure, source file and original fields.
4. Check input accounting and the quality gate. Zero accepted rows or rejection fraction above the threshold stops publication.
5. Write a new versioned Delta clean dataset and versioned Parquet features; read them back. Compare the complete clean rows in both directions with exceptAll.
6. Profile all accepted rows, save two real SVG plots, verify input metadata has not changed, and publish a JSON catalog entry last.
7. Save the actual run report. On a gate failure it saves quality/quarantine evidence and raises an error.

The expected input count is known. Accepted/rejected counts are NOT hardcoded: this declared contract differs from the historical implementation, so record the new measured counts rather than copying old Amazon-lake results.

The original raw CSV remains untouched. The source receipt includes its pinned prior SHA-256 and path. The new staging inventory hash covers relative paths, sizes and modification times, not remote Parquet content bytes. This notebook does not claim to repeat the original raw-file SHA verification or ingest another original source copy.

## 4. Safe rerun and controlled failure

After a successful full run, run the execution cell again with exactly the same settings and unchanged source. Expect `status=reused`, the same output version and Delta version, and the original published run ID. It checks saved row counts and the feature file inventory. It does not overwrite clean/features or add another Delta write. This is different from the lab's repeated full-table overwrite/two-version exercise; it satisfies the project's safe-rerun goal through reuse.

For the controlled failure, set `scenario=quality_test`, rerun the parameter cell, then the execution cell. It creates or verifies a physically separate four-row synthetic Parquet input under stock processed/test_inputs. All four should be rejected. The expected raised error contains `No accepted records` and `Reject fraction exceeds threshold`; the saved run status is `quality_failed`. No clean/features/catalog version is published for the failed scenario. Restore `scenario=full` afterward.

Run only one writer at a time. If a run fails after some output was written, no successful completion marker is fabricated. An identical retry stops on the partial outputs; inspect the reported failure and existing paths before any deliberate cleanup. Do not delete raw input or blindly enable overwrite. A new timestamp alone should not bypass the version guard.

## 5. Saved outputs

The report prints exact paths, run IDs and output versions. General layout:

| Container/path under the stock account | Purpose |
| --- | --- |
| processed/stock_phase1/stocks/release-2/ | Existing ADF input; read only |
| processed/stock_phase1/silver/stock_daily/full/versions/OUTPUT_VERSION/clean | Clean Delta, partitioned by trade_year |
| processed/stock_phase1/test_inputs/stock_quality/FIXTURE_VERSION/ | Isolated synthetic input |
| curated/stock_phase1/project_data/stock_daily/SCENARIO/source_receipts/ | Versioned original-source references and staging inventories |
| curated/stock_phase1/project_data/stock_daily/SCENARIO/runs/RUN_ID/ | Rejections, quality, EDA, SVG plots and run.json |
| curated/stock_phase1/project_data/stock_daily/full/versions/OUTPUT_VERSION/features_v2 | Saved initial features |
| curated/stock_phase1/project_data/stock_daily/full/catalog/OUTPUT_VERSION.json | Schema, keys, definitions, assumptions, lineage and versions |

The catalog JSON is the equivalent metadata structure permitted in II.3. If `register_tables=true`, version-specific external tables named `silver_stocks_<version-prefix>` and `stock_features_v2_<version-prefix>` are also registered. Their lake locations are checked. Existing review tables are not modified.

The five predictors are current Open, prior accepted Close, the previous-five accepted Close mean, prior range/Close, and log1p of prior accepted Volume. Current Close is the label. Missing lag history/optional volume remains null and is counted. Current-session High/Low/total Volume/Dividends/Stock_Splits are not predictors. Use chronological evaluation and training-only preprocessing later; this phase does not train a model.

## 6. Extreme-price investigation and figures

The original source check established that 1.5072897744279783e28 exists in the CSV. This does not establish economic validity or its cause. No cap/ticker exclusion is silently applied. The notebook reports input finite Close limits, accepted quantiles, IQR flags, top accepted prices, raw/log Open-Close correlations and the remaining modeling risks. The optional max_price is enforced if supplied with its rationale; default is no cap.

`rows_per_year.svg` and `close_histogram.svg` use every accepted row, with population/count checks. The histogram counts real records in log10 bins over the complete positive accepted range. It is not inferred from quantiles. Only small grouped summaries/top records are collected to the driver; the full table stays in Spark. A passed technical gate is not a declaration that those prices are economically valid.

## 7. Dependencies, automation and evidence

Use the instructor-approved Databricks Runtime with Spark and Delta support. Do not install the local-test PySpark package on the Databricks cluster. Matplotlib is checked before writing; if it is absent, install the provided plotting requirement in a separate notebook cell/environment according to course policy, then rerun the setup.

`requirements-notebook.txt` lists the extra plotting dependency. The run report records Spark and Python versions; the notebook revision/Git code_version identifies source. `requirements-test.txt` is only for optional local testing with Java 17/21.

For automation, use ONE notebook task pointing at this notebook, max concurrent runs 1, retries 0, on approved existing compute. `job.stock-silver.example.json` is a template: replace compute ID and code commit, and verify the imported notebook path before using it. Do not replace the three old prepare/validate/publish tasks with three copies of this full notebook. Retain the old job as historical evidence if needed.

Save the source/HTML-with-outputs exports and the printed JSON reports, manifest, catalog and SVG files. Link the actual measured results from README.md and update the AI-use record. Keep large datasets out of Git. Terminate compute after saving evidence. Creating this adaptation does not demonstrate a successful Azure run; the current storage-access issue must still be resolved.

## Local checks

From the extracted package root, in a separate local Python environment:

```bash
python3 -m venv .venv-stock-tests
.venv-stock-tests/bin/python -m pip install -r requirements-test.txt
.venv-stock-tests/bin/python tests/test_stock_notebook.py
```

These tests use synthetic rows, local Spark and local files, not your course account. See TESTING.md for scope and limitations.
