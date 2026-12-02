# Validation scope

The adapted notebook was tested locally on 2 December 2026 using Python 3.12, PySpark 4.0.1, Java 21 and small synthetic stock inputs. Azure access was not available to this test process. The student's notebook still reports an unresolved Unity Catalog file-read permission error.

Checks exercised real Spark transformations and aggregations:

- Parsing saved string columns into date/double/int, retaining missing optional volume and balancing all rows.
- Exact duplicate removal, quarantine of all conflicting valid keys, and preserved original values/source filename.
- Invalid date, missing ticker/Close, invalid numeric text, NaN/Infinity, negative volume and partition-year mismatch.
- Separate four-row synthetic fixture failing the quality gate.
- Keeping positive source extremes by default and enforcing an explicitly configured maximum (the test maximum is not a recommended project policy).
- Per-ticker lags, five-observation warm-up, missing previous volume, correct labels and invariance of earlier features to a changed future row.
- Histogram/year counts covering every accepted test row; stable version identity and changed identities after code/input/contract changes.
- The execution function through the failing gate, using real local Parquet writes/readbacks and a local filesystem adapter: four saved rejects, a quality_failed run report, and no clean/features/catalog publication.
- Filesystem permission errors propagate instead of being treated as missing paths.
- Both plotting functions produce well-formed SVG from synthetic grouped counts.

Python syntax, Databricks source-cell syntax and the JSON job template were also checked. The package contains no synthetic plots presented as real stock results.

Not tested here: Databricks Spark Connect integration, Azure/Unity Catalog grants, actual cloud writes, Delta save/history/external-table registration, successful full-data publication or cloud safe reuse. The completion-marker reuse branch requires verification on the approved Databricks Runtime after permissions are fixed. The checks do not establish economic validity of the source prices. No full-source accepted/rejected counts, cloud run IDs, production histograms or runtime/cost measurements are invented.

Use the full/reuse/quality_test sequence in RUN_STOCK_PHASE1.md to collect those remaining results. Keep the original input and historical evidence intact.
