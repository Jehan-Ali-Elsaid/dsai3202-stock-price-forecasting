# Stock Forecasting — Feature Registration

## Source and snapshot

The feature snapshot comes from successful pipeline run
`152883097264826` in `stockforcasting60100358`.

- Rows: 33,446,410
- Parquet files: 1,056
- Entity: `StockTicker:1`
- Entity index: `ticker` (string)
- Timestamp: `event_ts`, stored as UTC microseconds

Snapshot preparation checked all source/output schemas, per-file
row counts and date-to-timestamp roundtrips. It preserved the
published source and wrote a separate snapshot.

## Registered versions

| Feature set | Predictors |
|---|---|
| `stock_features:1` | `open_price` |
| `stock_features:2` | `open_price`, `previous_close`, `mean_close_previous_5`, `previous_range_fraction`, `log_previous_volume` |

Both versions reference the same retained snapshot. Version 1
defines the Open-only baseline; version 2 adds historical predictors.
Their registration does not establish improved model accuracy.

## Feature availability and leakage review

Prediction is intended to occur after the current session opens.

- `open_price` becomes available after opening.
- Historical predictors use strictly earlier accepted sessions.
- The five-session mean requires five earlier accepted closes.
- `label` is current-session Close and is excluded from predictors.
- Current-session final High, Low and Volume are excluded.
- Missing historical features require a documented modeling policy;
  learned preprocessing must be fitted on training data only.
- Use chronological evaluation.

`event_ts` marks the trading date at midnight UTC. It is a daily
index, not a verified market-opening or feature-arrival timestamp.
Registration alone does not prove intraday point-in-time correctness.

Extreme accepted prices and source-adjustment assumptions still
require review before training.

## Evidence

- [Snapshot manifest](evidence/stock-snapshot.json)
- [Stock entity](evidence/StockTicker.v1.json)
- [Version 1 registration](evidence/stock_features.v1.json)
- [Version 1 predictors](evidence/stock_features.v1.features.json)
- [Version 2 registration](evidence/stock_features.v2.json)
- [Version 2 predictors](evidence/stock_features.v2.features.json)

Preparation code is in `scripts/`; entity and feature-set
definitions are in `spec/`. Large Parquet data remains in Azure.

## AI use

AI assistance supported the stock-specific scripts, YAML definitions,
troubleshooting and documentation. Verification included snapshot
schema/count checks, registered predictor lists and JSON exports.
