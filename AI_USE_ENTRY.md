# Additional AI-use entry for the Phase 1 adaptation

| Tool | Request | Response | Student changes and verification |
| --- | --- | --- | --- |
| ChatGPT / Codex | Adjust the supplied Lab 5 01_silver.py to my stock project and Phase 1 brief. | Returned 01_stock_silver.py, stock-only settings, safe parsing/stock rules, row accounting and quarantine, quality gate, multi-file receipt and output versioning, isolated failure fixture, initial features, full-population EDA/plots, JSON catalog, run guide, job template and local functional tests. | Complete this after review: record any rule/parameter edits, actual source-code commit, permission setup, successful/reuse/failure run IDs, measured counts, output versions, and any further fixes. These Azure runs have not been performed by the assistant. |

Attribution: the supplied UDST DSAI3202 Lab 5 `01_silver.py` provided the structure for complete-input reading, declared cleaning, audit rejects, Delta, rerun checks and reports. The adaptation replaces review keys/text/ratings/helpful-array rules with ticker/date/OHLC/numeric validation and prediction-time features. The review UPDATE/RESTORE demo was removed because it is not required by the Phase 1 brief. AI assistance and source reuse should be described separately.

Assistant verification used real local Spark on small synthetic inputs. It is not evidence that the student ran the complete stock-lake workflow. Review the code and be prepared to explain the rules, duplicate policy, first-failure accounting, metadata-vs-content hashes, completion marker, gate, feature windows and remaining price-validity risks.
