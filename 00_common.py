# Databricks notebook source
# MAGIC %md
# MAGIC # Stock workflow — shared contract and functions
# MAGIC All tasks load this notebook. It defines code and paths; it does not execute processing.
# MAGIC Storage is restricted by configuration to `stockforcasting60100358`.
# MAGIC Historical outputs from the earlier stock pipeline remain untouched.

# COMMAND ----------

import hashlib
import io
import json
import math
import re
import sys
import time
import uuid
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import functions as F, Window

REVISION = "stock-silver-phase1-v2-2026-12-02-stock-lake"
LAKE = "stockforcasting60100358"  # Stock lake: raw, processed and curated (grants confirmed 2026-12-02).
RAW_LAKE = "stockforcasting60100358"  # Preserved original CSV and original ADF output.
CSV_SHA256 = "f29b6abf161eeb97832f1d7ae918e7fe3b67c54334a342710bdb5c48ccb45f98"
SOURCE_URL = "https://www.kaggle.com/datasets/jakewright/9000-tickers-of-stock-market-data-full-history"
SOURCE_ROWS = 34_646_258
SOURCE_BYTES = 3_512_208_588
# TODO: confirm in ADF Monitor that this run wrote stocks/release-2/ (89 files). Not yet verified:
# the handoff receipt's run 2f2598ba-e1ba-11f1-9bcb-70a8a53d4b1a belongs to the bronze_csv output.
ADF_RUN_ID = "a7ad42d5-00a4-4b01-9d6a-674e2f20a7f2"
PROCESSED = f"abfss://processed@{LAKE}.dfs.core.windows.net/stock_phase1"
CURATED = f"abfss://curated@{LAKE}.dfs.core.windows.net/stock_phase1/project_data"
SOURCE_PATH = f"{PROCESSED}/stocks/release-2/"
RAW_PATH = f"abfss://raw@{RAW_LAKE}.dfs.core.windows.net/stock_phase1/releases/{CSV_SHA256}/all_stock_data.csv"
ADF_ORIGIN_PATH = f"abfss://processed@{RAW_LAKE}.dfs.core.windows.net/stock_phase1/stocks/release-2/"
# Read the original ADF output directly from the stock lake (SOURCE_PATH == ADF_ORIGIN_PATH).
# No staging copy is involved, so the copy check is skipped (it only runs when LAKE != RAW_LAKE).
STAGING_COPY = None
assert LAKE == RAW_LAKE and SOURCE_PATH == ADF_ORIGIN_PATH, "Input must be the original ADF output."
# Precautionary cutoff: low final-date coverage and volume suggest an incomplete session.
# The extraction time and cause are unverified; later dates are quarantined by policy.
LAST_COMPLETE_DATE = "2024-11-01"
FIRST_YEAR, LAST_YEAR = 1962, 2024  # Release year range; used by the cleaning rule and the contract.
SOURCE_FIELDS = ["Date", "Ticker", "Open", "High", "Low", "Close", "Volume", "Dividends", "Stock_Splits"]
NUMERIC = ["open", "high", "low", "close", "volume", "dividends", "stock_splits"]
KEY = ["ticker", "date"]
SILVER_COLUMNS = ["date", "ticker"] + NUMERIC + ["trade_year"]
FEATURE_SPEC = [
    {"name": "open_price", "type": "double", "source": ["open"],
     "definition": "Current trading session opening price; also the baseline prediction.",
     "available_at": "After this session opens, before its close."},
    {"name": "previous_close", "type": "double", "source": ["close"],
     "definition": "Previous accepted close for the same ticker.", "available_at": "After that earlier session closes."},
    {"name": "mean_close_previous_5", "type": "double", "source": ["close"],
     "definition": "Mean of exactly five strictly earlier accepted closes; otherwise null.",
     "available_at": "After the five earlier sessions close."},
    {"name": "previous_range_fraction", "type": "double", "source": ["high", "low", "close"],
     "definition": "Previous accepted session (High - Low) / Close.", "available_at": "After that earlier session closes."},
    {"name": "log_previous_volume", "type": "double", "source": ["volume"],
     "definition": "log(1 + previous accepted Volume); null for unavailable volume.",
     "available_at": "After that earlier session closes."},
]
FEATURE_JUSTIFICATIONS = [
    "Sets the current price level and a directly comparable Open-only baseline.",
    "Captures the latest earlier accepted price level without using the current label.",
    "Summarizes recent price level across five earlier accepted sessions.",
    "Measures earlier intraday range relative to its closing price.",
    "Compresses the scale of earlier trading volume while retaining missingness.",
]
assert len(FEATURE_JUSTIFICATIONS) == len(FEATURE_SPEC), "Each feature needs exactly one justification."
for feature, justification in zip(FEATURE_SPEC, FEATURE_JUSTIFICATIONS):
    feature["justification"] = justification

JSON_READ_LIMIT = 4 * 1024 * 1024

def canonical_hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False, default=str).encode()).hexdigest()

def utc_now():
    return datetime.now(timezone.utc).isoformat()

def plain(value):
    """JSON-safe Spark summaries; do not emit non-standard NaN/Infinity JSON."""
    if hasattr(value, "asDict"):  # Spark Row is a tuple subclass; keep its field names.
        return plain(value.asDict(recursive=True))
    if isinstance(value, dict):
        return {str(k): plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value

def path_exists(utils, path):
    try:
        utils.fs.ls(path)
        return True
    except Exception as error:
        message = str(error)
        if any(token in message for token in ["FileNotFoundException", "PATH_NOT_FOUND",
                                              "Path does not exist", "The specified path does not exist"]):
            return False
        raise  # Never treat a permission/network failure as a missing object.

def read_json(utils, path):
    size = utils.fs.ls(path)[0].size
    if size > JSON_READ_LIMIT:
        raise RuntimeError(f"{path} is {size:,} bytes; read_json only reads up to {JSON_READ_LIMIT:,}.")
    return json.loads(utils.fs.head(path, JSON_READ_LIMIT))

def write_json(utils, path, document):
    utils.fs.put(
        path,
        json.dumps(
            plain(document),
            indent=2,
            sort_keys=True,
            allow_nan=False,
            default=str
        ) + "\n",
        overwrite=False
    )

def inventory(utils, root):
    """Small recursive listing. This hashes metadata, not file contents."""
    prefix = root.rstrip("/") + "/"
    pending, result = [prefix], []
    while pending:
        for item in utils.fs.ls(pending.pop()):
            if item.name.endswith("/"):
                if not item.name.startswith(("_", ".")):
                    pending.append(item.path)
            elif item.name.lower().endswith(".parquet") and not item.name.startswith(("_", ".")):
                if not item.path.startswith(prefix):
                    raise RuntimeError("A listed file is outside the configured input prefix.")
                result.append({"relative_path": item.path[len(prefix):], "bytes": int(item.size),
                               "modified_epoch_ms": int(item.modificationTime)})
    if not result:
        raise RuntimeError(f"No Parquet files found at {root}")
    return sorted(result, key=lambda row: row["relative_path"])

def clean_stocks(frame, max_price=None):
    required_headers = set(SOURCE_FIELDS + ["trade_year", "_source_file"])
    if not required_headers.issubset(frame.columns):
        raise ValueError(f"Missing stock input fields: {sorted(required_headers - set(frame.columns))}")
    if len({name.casefold() for name in frame.columns}) != len(frame.columns):
        raise ValueError("Duplicate/case-conflicting source column names.")
    raw_columns = SOURCE_FIELDS + ["trade_year"]
    raw = frame.select(
        F.to_json(F.struct(*[F.col(c) for c in raw_columns]),
                  {"ignoreNullFields": "false"}).alias("_raw_json"),
        "_source_file",
        *[F.col(c).cast("string").alias("_raw_" + c.lower()) for c in raw_columns],
    )
    expressions, flags = [], []
    for source, target in [("Date", "date"), ("Ticker", "ticker")] + list(zip(SOURCE_FIELDS[2:], NUMERIC)):
        raw_name = "_raw_" + source.lower()
        text = F.trim(F.col(raw_name))
        absent = text.isNull() | (text == "")
        kind = "string" if target == "ticker" else "date" if target == "date" else "double"
        parsed = text if kind == "string" else F.expr(f"try_cast(trim(`{raw_name}`) AS {kind})")
        invalid = parsed.isNull()
        if kind == "double":
            invalid = invalid | F.isnan(parsed) | (F.abs(parsed) == float("inf"))
        expressions.append(parsed.alias(target))
        flags += [absent.alias("_missing_" + target),
                  F.coalesce(~absent & invalid, F.lit(False)).alias("_invalid_" + target)]
    typed = raw.select("_raw_json", "_source_file", *expressions, *flags,
                       F.expr("try_cast(trim(_raw_trade_year) AS double)").alias("_source_year_number"))
    typed = typed.withColumn("trade_year", F.year("date"))
    reason = (F.when(F.col("_missing_ticker"), "missing_ticker")
              .when(F.col("_missing_date"), "missing_date")
              .when(F.col("_invalid_date"), "invalid_date")
              .when(~F.col("trade_year").between(FIRST_YEAR, LAST_YEAR), "date_outside_release_years")
              .when(F.col("date") > F.lit(LAST_COMPLETE_DATE).cast("date"), "incomplete_session")
              .when(F.col("_source_year_number").isNull() |
                    F.isnan("_source_year_number") |
                    (F.col("_source_year_number") != F.col("trade_year")), "partition_year_mismatch"))
    for name in NUMERIC:
        if name in {"open", "high", "low", "close"}:
            reason = reason.when(F.col("_missing_" + name), "missing_" + name)
        reason = reason.when(F.col("_invalid_" + name), "invalid_" + name)
    for name in ["volume", "dividends", "stock_splits"]:
        reason = reason.when(F.col(name) < 0, "negative_" + name)
    price = [F.col(c) for c in ["open", "high", "low", "close"]]
    tolerance = F.greatest(F.abs("high"), F.abs("low"), F.lit(1.0)) * F.lit(1e-6)
    reason = reason.when(F.least(*price) <= 0, "nonpositive_price")
    reason = reason.when((F.col("high") < F.col("low")) |
                         (F.greatest("open", "close") > F.col("high") + tolerance) |
                         (F.least("open", "close") < F.col("low") - tolerance), "inconsistent_ohlc")
    if max_price is not None:
        reason = reason.when(F.greatest(*price) > float(max_price), "price_above_reviewed_max")
    labeled = typed.withColumn("reject_reason", reason.otherwise(F.lit(None).cast("string")))
    valid = labeled.where(F.col("reject_reason").isNull())
    payload = F.to_json(F.struct(*[F.col(c) for c in SILVER_COLUMNS]), {"ignoreNullFields": "false"})
    keyed = valid.withColumn("_payload", payload)
    window = Window.partitionBy(*KEY)
    ordered = window.orderBy("_payload", "_source_file", "_raw_json")
    keyed = (keyed.withColumn("_min_payload", F.min("_payload").over(window))
             .withColumn("_max_payload", F.max("_payload").over(window))
             .withColumn("_rank", F.row_number().over(ordered)))
    valid = keyed.withColumn("reject_reason",
        F.when(F.col("_min_payload") != F.col("_max_payload"), "conflicting_key")
         .when(F.col("_rank") > 1, "exact_duplicate")
         .otherwise(F.lit(None).cast("string")))
    return labeled.where(F.col("reject_reason").isNotNull()).unionByName(valid.select(*labeled.columns))

def quality_failures(rows_in, accepted, expected_rows, reject_limit):
    failures = []
    if rows_in != expected_rows:
        failures.append(f"Input has {rows_in} rows; expected {expected_rows}.")
    if accepted == 0:
        failures.append("No accepted records")
    if rows_in and (rows_in - accepted) / rows_in > reject_limit:
        failures.append("Reject fraction exceeds threshold")
    return failures

def make_features(accepted):
    history = Window.partitionBy("ticker").orderBy("date")
    five = history.rowsBetween(-5, -1)
    previous = F.lag("close").over(history)
    return accepted.select(
        "ticker", "date", "trade_year", F.col("open").alias("open_price"),
        previous.alias("previous_close"),
        F.when(F.count("close").over(five) == 5, F.avg("close").over(five)).alias("mean_close_previous_5"),
        ((F.lag("high").over(history) - F.lag("low").over(history)) / previous).alias("previous_range_fraction"),
        F.log1p(F.lag("volume").over(history)).alias("log_previous_volume"),
        F.col("close").alias("label"),
    )

def bad_fixture(spark_session):
    schema = ", ".join(f"`{c}` STRING" for c in SOURCE_FIELDS) + ", trade_year INT"
    base = ["2024-01-02", "TEST", "100", "103", "99", "102", "1000", "0", "0", 2024]
    rows = []
    for index in range(4):
        row = base.copy()
        row[1] = f"TEST{index}"
        rows.append(row)
    rows[0][5] = None                 # missing target
    rows[1][3] = "98"                 # High below Low
    rows[2][6] = "-10"                # negative Volume
    rows[3][1] = ""                   # missing key
    return spark_session.createDataFrame([tuple(row) for row in rows], schema)

def profile_stocks(accepted):
    probabilities = [0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0]
    fields = [F.count("*").alias("rows"), F.min("date").alias("first_date"),
              F.max("date").alias("last_date"), F.countDistinct("ticker").alias("tickers"),
              F.countDistinct("date").alias("distinct_dates"),
              F.sum(F.when(F.col("volume") == 0, 1).otherwise(0)).alias("zero_volume_rows"),
              F.corr("open", "close").alias("open_close_pearson"),
              F.corr(F.log("open"), F.log("close")).alias("log_open_log_close_pearson")]
    for name in NUMERIC:
        fields += [F.count(name).alias(name + "_non_null"),
                   F.percentile_approx(name, probabilities, 10000).alias(name + "_quantiles")]
    summary = accepted.agg(*fields).first().asDict()
    numeric = {name: {"non_null": summary.pop(name + "_non_null"),
                      "approx_quantiles": dict(zip(map(str, probabilities), summary.pop(name + "_quantiles")))}
               for name in NUMERIC}
    q1, q3 = numeric["close"]["approx_quantiles"]["0.25"], numeric["close"]["approx_quantiles"]["0.75"]
    fences = [q1 - 1.5 * (q3 - q1), q3 + 1.5 * (q3 - q1)]
    outliers = accepted.where((F.col("close") < fences[0]) | (F.col("close") > fences[1])).count()
    years = [r.asDict() for r in accepted.groupBy("trade_year").count().orderBy("trade_year").collect()]
    histogram = [r.asDict() for r in accepted.select(F.floor(F.log10("close")).cast("int").alias("log10_bin"))
                 .groupBy("log10_bin").count().orderBy("log10_bin").collect()]
    assert sum(row["count"] for row in years) == summary["rows"]
    assert sum(row["count"] for row in histogram) == summary["rows"]
    extremes = [r.asDict() for r in accepted.orderBy(F.desc("close"), "ticker", "date")
                .select("ticker", "date", "open", "high", "low", "close").limit(20).collect()]
    return plain({"population": "all accepted rows for this exact run; no sampling",
                  "sampled": False, "coverage": summary, "numeric": numeric, "rows_by_year": years,
                  "positive_close_histogram": {"scale": "log10", "bin_width": 1,
                                               "bins": histogram, "counted_rows": summary["rows"]},
                  "close_iqr_outliers": outliers, "close_iqr_fences": fences,
                  "largest_20_accepted_closes": extremes,
                  "risks": ["Positive finite prices are not economically verified.",
                            "Pooled correlations and outliers can be dominated by source extremes.",
                            "IQR flags are descriptive and do not automatically remove observations.",
                            "Check currency, exchange, historical adjustments and ticker reuse before modeling."]})

def save_plots(utils, eda, plot_root):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import FuncFormatter

    paths = {}
    for kind in ["rows_per_year", "close_histogram"]:
        figure, axis = plt.subplots(figsize=(10, 4.8))
        if kind == "rows_per_year":
            data = eda["rows_by_year"]
            axis.bar([r["trade_year"] for r in data], [r["count"] for r in data], color="#22577A")
            axis.set(title="Accepted stock records by year", xlabel="Trading year", ylabel="Records")
        else:
            data = {r["log10_bin"]: r["count"] for r in eda["positive_close_histogram"]["bins"]}
            bins = list(range(min(data), max(data) + 1))
            axis.bar(bins, [data.get(b, 0) for b in bins], width=1, align="edge",
                     color="#76558F", edgecolor="white")
            axis.set(title="Close distribution — all accepted rows", xlabel="log10(Close), source units", ylabel="Records")
        axis.yaxis.set_major_formatter(FuncFormatter(lambda value, pos: f"{value:,.0f}"))
        axis.grid(axis="y", alpha=0.2)
        axis.set_axisbelow(True)
        figure.text(0.1, -0.025, f"Population: all {eda['coverage']['rows']:,} accepted records. "
                    "No sample; no hidden axis clipping. Economic validity remains under review.", fontsize=8)
        stream = io.StringIO()
        figure.savefig(stream, format="svg", bbox_inches="tight")
        if "display" in globals():
            display(figure)
        plt.close(figure)
        path = f"{plot_root}/{kind}.svg"
        utils.fs.mkdirs(plot_root)
        utils.fs.put(path, stream.getvalue(), overwrite=False)
        paths[kind] = path
    return paths

CORE_FUNCTION_SHA256 = "76a4287f97f59e9a9dd4869cc3f5bd40bb419763c407a2fc22e0f5d73f2aac14"

"""Three-task stock workflow; appended to the tested shared definitions by the builder."""

WORKFLOW_REVISION = "stock-workflow-v3-2026-12-03"
WORKFLOW_ROOT = "workflow_v3"
EXPECTED_CLEAN_TYPES = {"date": "date", "ticker": "string", "trade_year": "int",
                        **{name: "double" for name in NUMERIC}}
WORKFLOW_PARAMETERS = [
    ("lake", "stockforcasting60100358"),
    ("catalog", "dsai3202_databricks"),
    ("schema", "s_60100358"),
    ("run_id", ""),
    ("scenario", "full"),
    ("compare_to", ""),
    ("code_version", "DRAFT-" + WORKFLOW_REVISION),
    ("max_reject_fraction", "0.10"),
    ("max_price", ""),
    ("price_policy_note", ""),
    ("register_tables", "true"),
]


def config_from_values(values):
    """Pure parameter validation and paths. Job run IDs are shared by all three tasks."""
    c = {key: str(values.get(key, default)).strip() for key, default in WORKFLOW_PARAMETERS}
    if c["lake"] != "stockforcasting60100358":
        raise ValueError("Use stockforcasting60100358; this workflow never uses another storage account.")
    for name in ["catalog", "schema"]:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", c[name]):
            raise ValueError(f"Invalid {name}.")
    if c["catalog"] == "hive_metastore":
        raise ValueError("Use the assigned Unity Catalog catalog.")
    pattern = r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}"
    if not re.fullmatch(pattern, c["run_id"]):
        raise ValueError("Set run_id to {{job.run_id}} on the job; it must resolve to a real run ID.")
    if c["scenario"] not in {"full", "quality_test"}:
        raise ValueError("scenario must be full or quality_test.")
    if c["compare_to"] and (not re.fullmatch(pattern, c["compare_to"]) or c["compare_to"] == c["run_id"]):
        raise ValueError("compare_to must identify a different, successful workflow run.")
    if c["scenario"] == "quality_test" and not c["compare_to"]:
        raise ValueError("The controlled test needs a successful full workflow run in compare_to.")
    if c["code_version"].startswith("DRAFT-"):
        if c["code_version"] != "DRAFT-" + WORKFLOW_REVISION:
            raise ValueError("Stale draft code_version; use the current explicit draft or the actual Git commit.")
    elif not re.fullmatch(r"[0-9a-fA-F]{40}", c["code_version"]):
        raise ValueError("code_version must be the actual 40-character Git commit or the current explicit draft.")
    c["max_reject_fraction"] = float(c["max_reject_fraction"])
    if not 0 <= c["max_reject_fraction"] <= 1:
        raise ValueError("max_reject_fraction must be between zero and one.")
    c["max_price"] = float(c["max_price"]) if c["max_price"] else None
    if c["max_price"] is not None:
        if not math.isfinite(c["max_price"]) or c["max_price"] <= 0 or not c["price_policy_note"]:
            raise ValueError("An optional price cap must be finite, positive and justified.")
    if c["register_tables"].lower() not in {"true", "false"}:
        raise ValueError("register_tables must be true or false.")
    c["register_tables"] = c["register_tables"].lower() == "true"
    processed = f"abfss://processed@{c['lake']}.dfs.core.windows.net/stock_phase1"
    curated = f"abfss://curated@{c['lake']}.dfs.core.windows.net/stock_phase1/project_data"
    c["work"] = f"{processed}/{WORKFLOW_ROOT}/{c['scenario']}/runs/{c['run_id']}"
    c["out"] = f"{curated}/{WORKFLOW_ROOT}/{c['scenario']}/runs/{c['run_id']}"
    c["full_runs"] = f"{curated}/{WORKFLOW_ROOT}/full/runs"
    c["silver_path"] = f"{c['work']}/silver"
    c["features_path"] = f"{c['out']}/features_v2"
    c["candidate_path"] = f"{c['work']}/candidate"
    c["rejected_path"] = f"{c['out']}/rejected"
    c["contract"] = workflow_contract(c)
    c["contract_sha256"] = canonical_hash(c["contract"])
    return c


def stock_config(utils):
    for name, default in WORKFLOW_PARAMETERS:
        utils.widgets.text(name, default)
    return config_from_values({name: utils.widgets.get(name) for name, _ in WORKFLOW_PARAMETERS})


def workflow_contract(c):
    return {
        "workflow_revision": WORKFLOW_REVISION, "core_function_sha256": CORE_FUNCTION_SHA256,
        "first_year": FIRST_YEAR, "last_year": LAST_YEAR,
        "last_complete_date": LAST_COMPLETE_DATE,
        "final_date_policy": "Precautionary exclusion after the cutoff; an incomplete session is suspected, not established.",
        "key": KEY, "clean_types": EXPECTED_CLEAN_TYPES,
        "required_prices": ["open", "high", "low", "close"], "ohlc_relative_tolerance": 1e-6,
        "duplicate_policy": "Keep one exact normalized key; reject every conflicting otherwise-valid key.",
        "max_reject_fraction": c["max_reject_fraction"], "max_price": c["max_price"],
        "price_policy_note": c["price_policy_note"],
        "missing_policy": "Reject absent key/OHLC; retain absent optional numeric values; never impute the label.",
        "features": FEATURE_SPEC, "feature_version": "features_v2",
        "registration": {"enabled": c["register_tables"], "catalog": c["catalog"], "schema": c["schema"]},
    }


def same_content(left, right):
    """Every row and duplicate, both directions. Neither row order nor partition layout matters."""
    if set(left.columns) != set(right.columns):
        return False
    columns = sorted(left.columns)
    a, b = left.select(*columns), right.select(*columns)
    if a.schema.simpleString() != b.schema.simpleString():
        return False
    return a.exceptAll(b).limit(1).count() == 0 and b.exceptAll(a).limit(1).count() == 0


def delta_version(spark_session, path):
    if "`" in path:
        raise ValueError("Invalid Delta path.")
    return int(spark_session.sql(f"DESCRIBE HISTORY delta.`{path}`").first()["version"])


def inventory_hash(utils, path):
    return canonical_hash(inventory(utils, path))


def publication_state(spark_session, utils, success):
    """Metadata/version evidence; full value comparisons are separate and explicitly reported."""
    locations = {}
    for name, table in success.get("tables", {}).items():
        details = spark_session.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
        location = next((r["data_type"] for r in details if r["col_name"].strip().lower() == "location"), "")
        expected = success["silver_path"] if name.startswith("stock_silver_v3_") else success["features_path"]
        if location.rstrip("/") != expected.rstrip("/"):
            raise RuntimeError("A baseline registered table points to another location.")
        locations[name] = location.rstrip("/")
    return {
        "run_id": success["run_id"], "output_version": success["output_version"],
        "success_sha256": canonical_hash(success),
        "catalog_sha256": canonical_hash(read_json(utils, success["catalog_path"])),
        "silver_delta_version": delta_version(spark_session, success["silver_path"]),
        "features_inventory_sha256": inventory_hash(utils, success["features_path"]),
        "candidate_inventory_sha256": inventory_hash(utils, success["candidate_path"]),
        "registered_table_locations": locations,
    }


def baseline_records(spark_session, utils, c):
    base = f"{c['full_runs']}/{c['compare_to']}"
    success = read_json(utils, f"{base}/success.json")
    manifest = read_json(utils, f"{base}/input.json")
    if success.get("status") != "published" or success["scenario"] != "full":
        raise RuntimeError("compare_to is not a successfully published full workflow run.")
    if success["run_id"] != c["compare_to"] or manifest["run_id"] != c["compare_to"]:
        raise RuntimeError("Baseline evidence belongs to another run.")
    if manifest["contract_sha256"] != c["contract_sha256"] or manifest["code_version"] != c["code_version"]:
        raise RuntimeError("Baseline code or contract differs. A replay requires the same code and rules.")
    if publication_state(spark_session, utils, success)["silver_delta_version"] != success["silver_delta_version"]:
        raise RuntimeError("Baseline Silver Delta version changed.")
    if inventory_hash(utils, success["features_path"]) != success["feature_inventory_sha256"]:
        raise RuntimeError("Baseline feature inventory changed.")
    return success, manifest


def prepared_manifest(utils, c):
    manifest = read_json(utils, f"{c['out']}/input.json")
    if (manifest["run_id"] != c["run_id"] or manifest["scenario"] != c["scenario"]
            or manifest["contract_sha256"] != c["contract_sha256"]
            or manifest["code_version"] != c["code_version"]):
        raise RuntimeError("Task parameters differ from the preparation handoff.")
    for path_key, inventory_key in [("input_path", "input_inventory_sha256"),
                                    ("candidate_path", "candidate_inventory_sha256"),
                                    ("rejected_path", "rejected_inventory_sha256")]:
        if inventory_hash(utils, manifest[path_key]) != manifest[inventory_key]:
            raise RuntimeError(f"The prepared {path_key} changed between tasks.")
    return manifest


def profile_input(frame):
    """Full raw snapshot population, not a sample or the later accepted population."""
    parsed_date = F.expr("try_cast(`Date` AS date)")
    close = F.expr("try_cast(`Close` AS double)")
    finite = close.isNotNull() & ~F.isnan(close) & (F.abs(close) != float("inf"))
    stats = frame.agg(
        F.count("*").alias("rows"), F.min(parsed_date).alias("first_date"),
        F.max(parsed_date).alias("last_date"), F.countDistinct("Ticker").alias("tickers"),
        F.count(F.when(finite, 1)).alias("finite_close_rows"),
        F.min(F.when(finite, close)).alias("minimum_finite_close"),
        F.max(F.when(finite, close)).alias("maximum_finite_close"),
        *[F.sum(F.when(F.col(name).isNull() | (F.trim(F.col(name).cast("string")) == ""), 1)
                  .otherwise(0)).alias("missing_" + name) for name in SOURCE_FIELDS],
    ).first().asDict()
    years = [r.asDict() for r in frame.groupBy("trade_year").count().orderBy("trade_year").collect()]
    if sum(r["count"] for r in years) != stats["rows"]:
        raise RuntimeError("Input year accounting does not balance.")
    return plain({"population": "all retained input records; no sample", "sampled": False,
                  "summary": stats, "rows_by_year": years})


def prepare_stock_run(spark_session, utils, c):
    started = time.perf_counter()
    started_utc = utc_now()
    spark_session.conf.set("spark.sql.session.timeZone", "UTC")
    if path_exists(utils, c["work"]) or path_exists(utils, c["out"]):
        raise RuntimeError("This workflow run already has files. Start a fresh job run; do not repair or overwrite it.")
    import matplotlib  # Fail before writes if publication's plotting dependency is unavailable.
    baseline_success = baseline_manifest = before_test = None
    if c["compare_to"]:
        baseline_success, baseline_manifest = baseline_records(spark_session, utils, c)
        if c["scenario"] == "quality_test":
            before_test = publication_state(spark_session, utils, baseline_success)

    if c["scenario"] == "quality_test":
        source = bad_fixture(spark_session).withColumn("_source_file", F.lit("urn:stock:synthetic-four-record-fixture"))
        expected = 4
        origin = {"kind": "separate_synthetic_stock_fixture", "expected_rows": 4,
                  "mutations": ["missing_close", "inconsistent_ohlc", "negative_volume", "missing_ticker"]}
    elif baseline_manifest is not None:
        input_path = baseline_manifest["input_path"]
        if inventory_hash(utils, input_path) != baseline_manifest["input_inventory_sha256"]:
            raise RuntimeError("The retained comparison input changed.")
        source = spark_session.read.parquet(input_path)
        expected = baseline_manifest["expected_rows"]
        origin = baseline_manifest["source_identity"]
    else:
        before_source = inventory(utils, SOURCE_PATH)
        source = spark_session.read.parquet(SOURCE_PATH).select(
            *[F.col(name) for name in SOURCE_FIELDS + ["trade_year"]],
            F.col("_metadata.file_path").alias("_source_file"))
        expected = SOURCE_ROWS
        origin = {"source_url": SOURCE_URL, "source_release": 2, "raw_path": RAW_PATH,
                  "original_csv_sha256": CSV_SHA256, "original_csv_bytes": SOURCE_BYTES,
                  "hash_verification": "Pinned from the original receipt; not recomputed by this workflow.",
                  "adf_input_path": SOURCE_PATH, "adf_run_id": ADF_RUN_ID,
                  "adf_inventory_sha256": canonical_hash(before_source)}

    rows_in = source.count()
    if rows_in != expected:
        raise RuntimeError(f"Input row count differs: {rows_in:,}, expected {expected:,}.")
    if c["scenario"] == "full" and baseline_manifest is not None:
        # The immutable baseline snapshot is reused; this avoids another full raw-input copy.
        saved = source
    else:
        input_path = f"{c['work']}/input"
        source.write.mode("error").parquet(input_path)
        saved = spark_session.read.parquet(input_path)
        if saved.count() != expected:
            raise RuntimeError("Retained input copy has the wrong row count.")
        if c["scenario"] == "full" and canonical_hash(inventory(utils, SOURCE_PATH)) != canonical_hash(before_source):
            raise RuntimeError("ADF input changed during snapshot preparation.")

    classified = clean_stocks(saved, c["max_price"]).persist(StorageLevel.DISK_ONLY)
    try:
        counts = {r["reject_reason"]: r["count"] for r in classified.groupBy("reject_reason").count().collect()}
        accepted_count = counts.pop(None, 0)
        rejected_count = sum(counts.values())
        if rows_in != accepted_count + rejected_count:
            raise RuntimeError("Cleaning row accounting does not balance.")
        accepted = classified.where(F.col("reject_reason").isNull()).select(*SILVER_COLUMNS)
        rejected = classified.where(F.col("reject_reason").isNotNull()).select(
            "ticker", "date", "reject_reason", "_source_file", "_raw_json")
        accepted.write.mode("error").parquet(c["candidate_path"])
        rejected.write.mode("error").parquet(c["rejected_path"])
        if (spark_session.read.parquet(c["candidate_path"]).count() != accepted_count
                or spark_session.read.parquet(c["rejected_path"]).count() != rejected_count):
            raise RuntimeError("Prepared candidate/reject readback counts differ.")
        profile = profile_input(saved)
        write_json(utils, f"{c['out']}/profile.json", profile)
        input_inventory = inventory_hash(utils, input_path)
        input_version = canonical_hash({"source_identity": origin, "snapshot_inventory_sha256": input_inventory})
        if baseline_manifest is not None and c["scenario"] == "full" and input_version != baseline_manifest["input_version"]:
            raise RuntimeError("Replay did not use the baseline's exact retained input identity.")
        manifest = {
            "run_id": c["run_id"], "scenario": c["scenario"], "compare_to": c["compare_to"],
            "started_utc": started_utc, "workflow_revision": WORKFLOW_REVISION,
            "code_version": c["code_version"], "contract": c["contract"],
            "contract_sha256": c["contract_sha256"], "source_identity": origin,
            "input_version": input_version, "input_path": input_path,
            "input_inventory_sha256": input_inventory,
            "expected_rows": expected, "row_counts": {"input": rows_in, "accepted": accepted_count, "rejected": rejected_count},
            "reject_reason_counts": counts, "candidate_path": c["candidate_path"],
            "candidate_inventory_sha256": inventory_hash(utils, c["candidate_path"]),
            "rejected_path": c["rejected_path"],
            "rejected_inventory_sha256": inventory_hash(utils, c["rejected_path"]),
            "publication_before_test": before_test,
            "prepare_seconds": round(time.perf_counter() - started, 3),
            "environment": {"spark": spark_session.version, "python": sys.version.split()[0],
                            "matplotlib": matplotlib.__version__},
            "inventory_hash_scope": "Names, sizes and modification times; not file-content hashes.",
        }
        write_json(utils, f"{c['out']}/input.json", manifest)
        print(json.dumps(plain(profile), indent=2))
        print("PREPARED:", c["run_id"], manifest["row_counts"])
        print("HANDOFF:", f"{c['out']}/input.json")
        return manifest
    finally:
        classified.unpersist()


def accepted_rule_violations(frame, maximum):
    price = [F.col(name) for name in ["open", "high", "low", "close"]]
    finite = F.lit(True)
    for name in ["open", "high", "low", "close"]:
        finite = finite & F.col(name).isNotNull() & ~F.isnan(name) & (F.abs(F.col(name)) != float("inf"))
    for name in ["volume", "dividends", "stock_splits"]:
        finite = finite & (F.col(name).isNull() | (~F.isnan(name) & (F.abs(F.col(name)) != float("inf")) & (F.col(name) >= 0)))
    tolerance = F.greatest(F.abs("high"), F.abs("low"), F.lit(1.0)) * F.lit(1e-6)
    valid = (F.col("ticker").isNotNull() & (F.length(F.trim("ticker")) > 0)
             & F.col("date").isNotNull() & F.year("date").between(FIRST_YEAR, LAST_YEAR)
             & (F.col("date") <= F.lit(LAST_COMPLETE_DATE).cast("date"))
             & (F.col("trade_year") == F.year("date")) & finite
             & (F.least(*price) > 0) & (F.col("high") >= F.col("low"))
             & (F.greatest("open", "close") <= F.col("high") + tolerance)
             & (F.least("open", "close") >= F.col("low") - tolerance))
    if maximum is not None:
        valid = valid & (F.greatest(*price) <= maximum)
    return frame.where(~F.coalesce(valid, F.lit(False))).count()


def validate_stock_run(spark_session, utils, c):
    started = time.perf_counter()
    manifest = prepared_manifest(utils, c)
    raw = spark_session.read.parquet(manifest["input_path"])
    accepted = spark_session.read.parquet(manifest["candidate_path"])
    rejected = spark_session.read.parquet(manifest["rejected_path"])
    counts = {"input": raw.count(), "accepted": accepted.count(), "rejected": rejected.count()}
    rules = []
    def record(name, policy, passed, detail):
        rules.append({"rule": name, "policy": policy, "passed": bool(passed), "detail": plain(detail)})
    actual_types = dict(accepted.dtypes)
    schema_errors = [f"{name}: expected {kind}, got {actual_types.get(name, 'MISSING')}"
                     for name, kind in EXPECTED_CLEAN_TYPES.items() if actual_types.get(name) != kind]
    record("schema", "fail", not schema_errors, schema_errors)
    record("input_count", "fail", counts["input"] == manifest["expected_rows"], counts)
    record("row_accounting", "fail", counts == manifest["row_counts"]
           and counts["input"] == counts["accepted"] + counts["rejected"], counts)
    record("accepted_nonempty", "fail", counts["accepted"] > 0, {"accepted": counts["accepted"]})
    fraction = counts["rejected"] / max(counts["input"], 1)
    record("reject_fraction", "quarantine", fraction <= c["max_reject_fraction"],
           {"fraction": fraction, "maximum": c["max_reject_fraction"]})
    if not schema_errors:
        invalid = accepted_rule_violations(accepted, c["max_price"])
        duplicates = accepted.groupBy(*KEY).count().where(F.col("count") > 1).count()
        record("accepted_stock_rules", "fail", invalid == 0, {"invalid_rows": invalid})
        record("unique_ticker_date", "fail", duplicates == 0, {"duplicate_keys": duplicates})
        missing = accepted.agg(*[F.count(F.when(F.col(name).isNull(), 1)).alias(name)
                                  for name in ["volume", "dividends", "stock_splits"]]).first().asDict()
        record("missing_optional_values", "warn", not any(missing.values()), missing)
    reasons = {r["reject_reason"]: r["count"] for r in rejected.groupBy("reject_reason").count().collect()}
    record("reject_reason_accounting", "fail", reasons == manifest["reject_reason_counts"], reasons)
    failed = [r["rule"] for r in rules if not r["passed"] and r["policy"] != "warn"]
    if c["scenario"] == "quality_test" and not failed:
        failed.append("controlled_fixture_unexpectedly_passed")
    gate = {"run_id": c["run_id"], "scenario": c["scenario"], "passed": not failed,
            "failed_rules": failed, "rules": rules, "row_counts": counts,
            "contract_sha256": c["contract_sha256"], "input_version": manifest["input_version"],
            "validate_seconds": round(time.perf_counter() - started, 3), "checked_utc": utc_now()}
    write_json(utils, f"{c['out']}/gate.json", gate)
    print(json.dumps(plain(gate), indent=2))
    if failed:
        raise RuntimeError("QUALITY GATE FAILED: " + ", ".join(failed))
    print("QUALITY GATE PASSED:", c["run_id"])
    return gate


def coverage_by_year(before, after):
    left = before.groupBy("trade_year").agg(F.count("*").alias("before"))
    right = after.groupBy("trade_year").agg(F.count("*").alias("after"))
    return [r.asDict() for r in left.join(right, "trade_year", "left").fillna(0, ["after"])
            .withColumn("retained_pct", F.round(F.lit(100.0) * F.col("after") / F.col("before"), 4))
            .orderBy("trade_year").collect()]


def publish_stock_run(spark_session, utils, c):
    started = time.perf_counter()
    manifest = prepared_manifest(utils, c)
    gate = read_json(utils, f"{c['out']}/gate.json")
    if (c["scenario"] != "full" or not gate["passed"] or gate["run_id"] != c["run_id"]
            or gate["contract_sha256"] != c["contract_sha256"]
            or gate["input_version"] != manifest["input_version"]):
        raise RuntimeError("No matching passing gate for a full run. Publication is blocked.")
    accepted = spark_session.read.parquet(manifest["candidate_path"]).select(*SILVER_COLUMNS)
    if accepted.count() != gate["row_counts"]["accepted"]:
        raise RuntimeError("Candidate count differs from the validated handoff.")
    if any(path_exists(utils, path) for path in [c["silver_path"], c["features_path"],
                                                 f"{c['out']}/catalog.json", f"{c['out']}/success.json"]):
        raise RuntimeError("Publication outputs already exist for this run. Start a fresh run.")
    accepted.write.format("delta").mode("error").partitionBy("trade_year").save(c["silver_path"])
    silver = spark_session.read.format("delta").load(c["silver_path"])
    if not same_content(accepted, silver):
        raise RuntimeError("Silver readback differs from the validated candidate.")
    features = make_features(silver)
    features.write.mode("error").partitionBy("trade_year").parquet(c["features_path"])
    saved_features = spark_session.read.parquet(c["features_path"])
    if not same_content(features, saved_features) or saved_features.count() != gate["row_counts"]["accepted"]:
        raise RuntimeError("Feature readback differs or feature row accounting failed.")
    finite_failure = saved_features.where(F.greatest(*[
        F.when(F.col(f["name"]).isNotNull() & (F.isnan(f["name"]) |
               (F.abs(f["name"]) == float("inf"))), 1).otherwise(0) for f in FEATURE_SPEC]) > 0).limit(1).count()
    if finite_failure:
        raise RuntimeError("Derived features contain a nonfinite value.")

    comparison = {"run_id": c["run_id"], "baseline_run": c["compare_to"], "checked": bool(c["compare_to"])}
    if c["compare_to"]:
        baseline, base_manifest = baseline_records(spark_session, utils, c)
        comparison.update(
            same_input_version=manifest["input_version"] == base_manifest["input_version"],
            same_silver=same_content(silver, spark_session.read.format("delta").option(
                "versionAsOf", baseline["silver_delta_version"]).load(baseline["silver_path"])),
            same_features=same_content(saved_features, spark_session.read.parquet(baseline["features_path"])),
            method="exceptAll in both directions over all columns, including duplicates",
        )
    write_json(utils, f"{c['out']}/comparison.json", comparison)
    if c["compare_to"] and not all(comparison[key] for key in ["same_input_version", "same_silver", "same_features"]):
        raise RuntimeError("Full-content replay comparison failed. No completion marker is published.")

    eda = profile_stocks(silver)
    eda["feature_missing_counts"] = saved_features.agg(*[
        F.count(F.when(F.col(f["name"]).isNull(), 1)).alias(f["name"]) for f in FEATURE_SPEC]).first().asDict()
    write_json(utils, f"{c['out']}/eda.json", eda)
    coverage = {"population": "All retained raw input and all accepted Silver records; no sample",
                "rows_by_year": coverage_by_year(spark_session.read.parquet(manifest["input_path"]), silver)}
    write_json(utils, f"{c['out']}/coverage.json", coverage)
    plots = save_plots(utils, eda, f"{c['out']}/plots")
    tables = {}
    if c["register_tables"]:
        suffix = c["run_id"].replace("-", "_")
        for name, fmt, path in [(f"stock_silver_v3_{suffix}", "DELTA", c["silver_path"]),
                                (f"stock_features_v2_run_{suffix}", "PARQUET", c["features_path"])]:
            table = f"`{c['catalog']}`.`{c['schema']}`.`{name}`"
            spark_session.sql(f"CREATE TABLE IF NOT EXISTS {table} USING {fmt} LOCATION '{path}'")
            details = spark_session.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
            location = next((r["data_type"] for r in details if r["col_name"].strip().lower() == "location"), "")
            if location.rstrip("/") != path.rstrip("/"):
                raise RuntimeError("An existing table points to another output.")
            if spark_session.table(table).count() != gate["row_counts"]["accepted"]:
                raise RuntimeError("A registered table does not expose all accepted rows.")
            tables[name] = table
    version = delta_version(spark_session, c["silver_path"])
    output_version = canonical_hash({"workflow": WORKFLOW_REVISION, "run_id": c["run_id"],
                                    "contract": c["contract_sha256"], "code_version": c["code_version"],
                                    "input_version": manifest["input_version"]})
    # Recheck saved handoffs after the potentially long publish computation.
    prepared_manifest(utils, c)
    catalog = {"dataset": "stock_daily", "workflow_revision": WORKFLOW_REVISION,
               "run_id": c["run_id"], "output_version": output_version,
               "source_receipt": f"{c['out']}/input.json", "input_version": manifest["input_version"],
               "code_version": c["code_version"], "contract_sha256": c["contract_sha256"],
               "schema": silver.schema.jsonValue(), "feature_schema": saved_features.schema.jsonValue(),
               "key": KEY, "target": "close", "feature_label": "label", "features": FEATURE_SPEC,
               "row_counts": gate["row_counts"], "silver_delta_version": version, "tables": tables,
               "outputs": {"silver": c["silver_path"], "features": c["features_path"], "rejected": c["rejected_path"]},
               "plots": plots, "economic_validity_verified": False,
               "risks": ["Price currency/adjustment policy and ticker continuity require review.",
                         "Only earlier accepted sessions enter lagged features; calendar sessions may be missing.",
                         "Use temporal evaluation and train-only learned preprocessing.",
                         "Final-date cutoff is precautionary; source extraction time is unverified."]}
    write_json(utils, f"{c['out']}/catalog.json", catalog)
    success = {"run_id": c["run_id"], "scenario": "full", "status": "published",
               "workflow_revision": WORKFLOW_REVISION, "code_version": c["code_version"],
               "contract_sha256": c["contract_sha256"], "input_version": manifest["input_version"],
               "output_version": output_version, "row_counts": gate["row_counts"],
               "candidate_path": manifest["candidate_path"], "silver_path": c["silver_path"],
               "features_path": c["features_path"], "rejected_path": c["rejected_path"],
               "catalog_path": f"{c['out']}/catalog.json", "silver_delta_version": version,
               "feature_inventory_sha256": inventory_hash(utils, c["features_path"]),
               "comparison": comparison, "tables": tables, "plots": plots,
               "publish_seconds": round(time.perf_counter() - started, 3),
               "pipeline_elapsed_seconds": round((datetime.now(timezone.utc) - datetime.fromisoformat(manifest["started_utc"])).total_seconds(), 3),
               "completed_utc": utc_now(), "environment": manifest["environment"]}
    write_json(utils, f"{c['out']}/success.json", success)  # Completion marker: always last.
    print(json.dumps(plain(success), indent=2))
    print("PUBLISHED:", c["run_id"])
    if c["compare_to"]:
        print("SAME CONTENT: Silver and features match", c["compare_to"])
    return success


def run_workflow_stage(spark_session, utils, c, stage):
    functions = {"prepare": prepare_stock_run, "validate": validate_stock_run, "publish": publish_stock_run}
    if stage not in functions:
        raise ValueError("Unknown stage.")
    try:
        return functions[stage](spark_session, utils, c)
    except Exception as error:
        try:
            path = f"{c['out']}/{stage}.error.json"
            if not path_exists(utils, path):
                write_json(utils, path, {"run_id": c["run_id"], "stage": stage, "scenario": c["scenario"],
                                         "error": str(error)[:4000], "failed_utc": utc_now()})
        except Exception as report_error:
            print("Could not save stage error:", str(report_error)[:1000])
        raise  # Scheduler must see failure; never return success after an exception.


def inspect_stock_run(spark_session, utils, c):
    manifest = read_json(utils, f"{c['out']}/input.json")
    gate = read_json(utils, f"{c['out']}/gate.json")
    print("RUN:", c["run_id"], "SCENARIO:", manifest["scenario"])
    print(json.dumps(plain(gate), indent=2))
    if manifest["scenario"] == "quality_test":
        if gate["passed"] or gate["row_counts"] != {"input": 4, "accepted": 0, "rejected": 4}:
            raise RuntimeError("The controlled fixture was not blocked as expected.")
        for path in [c["silver_path"], c["features_path"], f"{c['out']}/catalog.json", f"{c['out']}/success.json"]:
            if path_exists(utils, path):
                raise RuntimeError("Unexpected test publication.")
        before = manifest["publication_before_test"]
        baseline = read_json(utils, f"{c['full_runs']}/{manifest['compare_to']}/success.json")
        if publication_state(spark_session, utils, baseline) != before:
            raise RuntimeError("The earlier publication metadata or Delta version changed.")
        candidate = spark_session.read.parquet(baseline["candidate_path"])
        if not same_content(candidate, spark_session.read.format("delta").load(baseline["silver_path"])):
            raise RuntimeError("Earlier Silver content differs from its retained candidate.")
        if not same_content(make_features(candidate), spark_session.read.parquet(baseline["features_path"])):
            raise RuntimeError("Earlier features differ from features recomputed from the retained candidate.")
        print("BLOCKED SAFELY: no test publication; baseline metadata/version and complete output contents verified.")
        return {"test_run": c["run_id"], "baseline_run": manifest["compare_to"], "blocked_safely": True}
    success = read_json(utils, f"{c['out']}/success.json")
    comparison = read_json(utils, f"{c['out']}/comparison.json")
    if not gate["passed"] or success["row_counts"] != gate["row_counts"]:
        raise RuntimeError("Success evidence does not match a passing gate.")
    if manifest["compare_to"] and not all(comparison.get(k) for k in ["same_input_version", "same_silver", "same_features"]):
        raise RuntimeError("Replay comparison did not pass.")
    print(json.dumps(plain(success), indent=2))
    if manifest["compare_to"]:
        print("SAME CONTENT: complete Silver and feature rows compared in both directions.")
    return success


# COMMAND ----------

print("Stock workflow definitions loaded. Processing starts only in a task notebook.")