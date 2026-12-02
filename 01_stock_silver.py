# Databricks notebook source
# MAGIC %md
# MAGIC # Stock data foundation — Phase 1
# MAGIC Adapted from the supplied Lab 5 `01_silver.py`: full-input read, declared
# MAGIC cleaning rules, row accounting, saved rejects, Delta and rerun checks.
# MAGIC This project adds a quality gate, an isolated bad-input scenario, lineage,
# MAGIC full-population summaries/plots and prediction-time stock features.
# MAGIC All new cloud files stay in **stockforcasting60100358**.
# MAGIC Run cells in order. First resolve the reported Unity Catalog access error:
# MAGIC direct paths need governed locations and READ FILES / WRITE FILES as appropriate.
# MAGIC Changing Python does not grant permissions. Use the existing course compute.
# MAGIC Keep ADF debug/schedules stopped and use only one writer for this project.

# COMMAND ----------

# 1. Imports and the source contract. This cell does not read or write Azure files.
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

REVISION = "stock-silver-phase1-v2-2026-12-02"
LAKE = "stockforcasting60100358"
CSV_SHA256 = "f29b6abf161eeb97832f1d7ae918e7fe3b67c54334a342710bdb5c48ccb45f98"
SOURCE_URL = "https://www.kaggle.com/datasets/jakewright/9000-tickers-of-stock-market-data-full-history"
SOURCE_ROWS = 34_646_258
SOURCE_BYTES = 3_512_208_588
ADF_RUN_ID = "a7ad42d5-00a4-4b01-9d6a-674e2f20a7f2"
PROCESSED = f"abfss://processed@{LAKE}.dfs.core.windows.net/stock_phase1"
CURATED = f"abfss://curated@{LAKE}.dfs.core.windows.net/stock_phase1/project_data"
SOURCE_PATH = f"{PROCESSED}/stocks/release-2/"
RAW_PATH = f"abfss://raw@{LAKE}.dfs.core.windows.net/stock_phase1/releases/{CSV_SHA256}/all_stock_data.csv"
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
for feature, justification in zip(FEATURE_SPEC, [
    "Sets the current price level and a directly comparable Open-only baseline.",
    "Captures the latest earlier accepted price level without using the current label.",
    "Summarizes recent price level across five earlier accepted sessions.",
    "Measures earlier intraday range relative to its closing price.",
    "Compresses the scale of earlier trading volume while retaining missingness.",
]):
    feature["justification"] = justification


def canonical_hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False, default=str).encode()).hexdigest()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def plain(value):
    """JSON-safe Spark summaries; do not emit non-standard NaN/Infinity JSON."""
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
    return json.loads(utils.fs.head(path, 4 * 1024 * 1024))


def write_json(utils, path, document):
    utils.fs.mkdirs(path.rsplit("/", 1)[0])
    utils.fs.put(path, json.dumps(plain(document), indent=2, sort_keys=True,
                                allow_nan=False) + "\n", overwrite=False)


def inventory(utils, root):
    """Small recursive listing. This hashes metadata, not file contents."""
    prefix = root.rstrip("/") + "/"
    pending, result = [prefix], []
    while pending:
        for item in utils.fs.ls(pending.pop()):
            if item.name.endswith("/"):
                if not item.name.startswith(("_", ".")):
                    pending.append(item.path)
            elif item.name.lower().endswith(".parquet"):
                if not item.path.startswith(prefix):
                    raise RuntimeError("A listed file is outside the configured input prefix.")
                result.append({"relative_path": item.path[len(prefix):], "bytes": int(item.size),
                               "modified_epoch_ms": int(item.modificationTime)})
    if not result:
        raise RuntimeError(f"No Parquet files found at {root}")
    return sorted(result, key=lambda row: row["relative_path"])

# COMMAND ----------

# 2. Project parameters. The revision label is a draft; use the actual Git commit
# containing this notebook for an assessed/final run after committing it.
if "dbutils" in globals():
    for name, default, label in [
        ("catalog", "dsai3202_databricks", "Catalog"),
        ("schema", "s_60100358", "Student schema"),
        ("scenario", "full", "full or quality_test"),
        ("code_version", "DRAFT-" + REVISION, "Git commit or explicit draft revision"),
        ("max_reject_fraction", "0.10", "Stop publication above this fraction"),
        ("max_price", "", "Optional reviewed OHLC maximum; blank = no cap"),
        ("price_policy_note", "", "Required justification if max_price is set"),
        ("register_tables", "false", "Optional Unity Catalog registration"),
    ]:
        dbutils.widgets.text(name, default, label)
    SETTINGS = {name: dbutils.widgets.get(name).strip() for name in [
        "catalog", "schema", "scenario", "code_version", "max_reject_fraction",
        "max_price", "price_policy_note", "register_tables"]}
    assert SETTINGS["scenario"] in {"full", "quality_test"}
    assert SETTINGS["code_version"], "Supply the Git commit or an explicit draft revision."
    assert not SETTINGS["code_version"].startswith(("REPLACE_", "YOUR_")), "Replace the code-version placeholder."
    assert all(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", SETTINGS[n]) for n in ["catalog", "schema"])
    assert SETTINGS["catalog"] != "hive_metastore"
    assert SETTINGS["register_tables"].lower() in {"true", "false"}
    SETTINGS["register_tables"] = SETTINGS["register_tables"].lower() == "true"
    SETTINGS["max_reject_fraction"] = float(SETTINGS["max_reject_fraction"])
    assert 0 <= SETTINGS["max_reject_fraction"] <= 1
    SETTINGS["max_price"] = float(SETTINGS["max_price"]) if SETTINGS["max_price"] else None
    if SETTINGS["max_price"] is not None:
        assert math.isfinite(SETTINGS["max_price"]) and SETTINGS["max_price"] > 0
        assert SETTINGS["price_policy_note"], "Document the evidence/rationale before setting a price cap."
    import matplotlib  # Fail here, before writes, if the runtime lacks the plotting dependency.
    print(json.dumps({"stock_lake": LAKE, "source": SOURCE_PATH, "raw": RAW_PATH,
                      "settings": SETTINGS}, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2.1 Access diagnosis — run this cell separately
# MAGIC The previous SELECT-on-any-file error is a Databricks/Unity Catalog access
# MAGIC issue. ADF's access does not authorize this notebook. The instructor must
# MAGIC configure governed access covering stock processed and curated paths.
# MAGIC Direct path reads require READ FILES; writes require READ FILES and WRITE FILES.
# MAGIC Optional external-table registration also requires the relevant catalog,
# MAGIC schema and external-table creation privileges. No account keys are used here.

# COMMAND ----------

if "dbutils" in globals():
    display(spark.sql("SHOW EXTERNAL LOCATIONS"))

# COMMAND ----------

# 2.2 Read-only preview. No writes and no full pipeline execution in this cell.
if "dbutils" in globals() and SETTINGS["scenario"] == "full":
    preview = spark.read.parquet(SOURCE_PATH)
    preview.printSchema()
    display(preview.limit(5))
    print("Read access confirmed. Full row/year accounting occurs in the execution cell below.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Stock cleaning contract
# MAGIC Input: the complete 1962–2024 partitioned CSV-derived output, not copy_trials.
# MAGIC Parse strings with safe casts. Ticker and date, and all OHLC prices, are required.
# MAGIC Dates must lie in 1962–2024 and match an integral incoming trade_year.
# MAGIC Provided numeric values must be finite. Provided volume/dividends/split ratios
# MAGIC must be nonnegative; missing optional values remain null and are counted.
# MAGIC OHLC prices must be positive and mutually consistent (relative tolerance 1e-6).
# MAGIC One first-failure reason is assigned per row so accounting is exclusive.
# MAGIC Exact normalized duplicate keys retain one copy; conflicting valid keys reject
# MAGIC every conflicting record. Source filename and original field text are preserved.
# MAGIC No arbitrary upper price cap is enabled. The known 1.51e28 source values remain
# MAGIC a modeling risk; optional max_price is enforced only with a recorded rationale.

# COMMAND ----------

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
              .when(~F.col("trade_year").between(1962, 2024), "date_outside_release_years")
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

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Versioning, source receipt and safe reuse
# MAGIC The original CSV and ADF output are read-only inputs to this notebook.
# MAGIC A receipt records the pinned original CSV SHA-256 plus the directory inventory.
# MAGIC The inventory hash identifies paths/sizes/modification times; it is NOT a new
# MAGIC SHA-256 verification of every remote Parquet byte. Initial raw hash verification
# MAGIC remains separate evidence. Stop ADF writers while this notebook runs.
# MAGIC New code/contract/input metadata creates a different output version. A completed
# MAGIC version is reused without rewriting its data. Partial outputs are never overwritten.

# COMMAND ----------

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


def get_input(spark_session, utils, scenario):
    if scenario == "full":
        src = SOURCE_PATH
        source_identity = {"source_url": SOURCE_URL, "source_release": 2, "format": "csv",
                           "original_raw_path": RAW_PATH, "original_sha256": CSV_SHA256,
                           "original_bytes": SOURCE_BYTES, "expected_rows": SOURCE_ROWS,
                           "hash_verification": "Pinned from prior source receipt; not recomputed here."}
    else:
        fixture = bad_fixture(spark_session)
        fixture_id = canonical_hash({"fixture_revision": 1, "definitions": "missing_close;bad_ohlc;negative_volume;missing_ticker"})
        src = f"{PROCESSED}/test_inputs/stock_quality/{fixture_id}/"
        if not path_exists(utils, src):
            fixture.write.mode("error").parquet(src)
        else:
            saved = spark_session.read.parquet(src).select(*fixture.columns)
            if saved.exceptAll(fixture).limit(1).count() or fixture.exceptAll(saved).limit(1).count():
                raise RuntimeError("Existing quality fixture differs. Do not overwrite it.")
        source_identity = {"source_url": "urn:dsai3202:synthetic-stock-quality-test", "format": "parquet",
                           "fixture_version": fixture_id, "expected_rows": 4,
                           "note": "Separate four-row synthetic input; not the Kaggle dataset."}
    snapshot = inventory(utils, src)
    source = (spark_session.read.parquet(src)
              .select("*", F.col("_metadata.file_path").alias("_source_file")))
    return src, source_identity, snapshot, source


def output_identity(settings, source_identity, snapshot):
    contract = {"revision": REVISION, "first_year": 1962, "last_year": 2024,
                "required_prices": ["open", "high", "low", "close"], "ohlc_relative_tolerance": 1e-6,
                "duplicate_policy": "keep_one_exact_normalized;reject_all_conflicting_valid_keys",
                "max_reject_fraction": settings["max_reject_fraction"],
                "max_price": settings["max_price"], "price_policy_note": settings["price_policy_note"],
                "features": FEATURE_SPEC, "feature_version": "features_v2",
                "registration": {"enabled": settings["register_tables"],
                                 "catalog": settings["catalog"], "schema": settings["schema"]},
                "null_policy": "Reject missing key/price; retain missing optional numeric values; never impute label."}
    identity = {"source": source_identity, "staging_inventory_sha256": canonical_hash(snapshot),
                "contract_sha256": canonical_hash(contract), "code_version": settings["code_version"],
                "scenario": settings["scenario"], "clean_format": "delta"}
    return canonical_hash(identity), identity, contract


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

# COMMAND ----------

def run_stock_pipeline(spark_session, utils, settings):
    """One ordered notebook job. A failure raises and prevents publication."""
    started = time.perf_counter()
    spark_session.conf.set("spark.sql.session.timeZone", "UTC")
    scenario = settings["scenario"]
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ-") + uuid.uuid4().hex[:12]
    run_root = f"{CURATED}/stock_daily/{scenario}/runs/{run_id}"
    report = {"run_id": run_id, "scenario": scenario, "started_utc": utc_now(),
              "code_version": settings["code_version"], "notebook_revision": REVISION,
              "environment": {"spark_version": spark_session.version,
                              "python_version": sys.version.split()[0],
                              "matplotlib_version": getattr(sys.modules.get("matplotlib"), "__version__", None)},
              "stock_lake": LAKE, "status": "started", "stage_seconds": {}}
    classified = None
    stage = "read_input"
    stage_start = time.perf_counter()
    try:
        src, source_identity, snapshot, bronze = get_input(spark_session, utils, scenario)
        output_version, identity, contract = output_identity(settings, source_identity, snapshot)
        silver = f"{PROCESSED}/silver/stock_daily/{scenario}/versions/{output_version}/clean"
        features = f"{CURATED}/stock_daily/{scenario}/versions/{output_version}/features_v2"
        marker = f"{CURATED}/stock_daily/{scenario}/catalog/{output_version}.json"
        manifest_path = f"{CURATED}/stock_daily/{scenario}/source_receipts/{canonical_hash(source_identity)}/{canonical_hash(snapshot)}.json"
        report.update(source=src, source_identity=source_identity, input_version=canonical_hash(source_identity),
                      staging_inventory_sha256=canonical_hash(snapshot), output_version=output_version,
                      config_sha256=identity["contract_sha256"], adf_run_id=ADF_RUN_ID if scenario == "full" else None,
                      manifest=manifest_path, catalog=marker, silver_path=silver, features_path=features)
        rows_in = bronze.count()
        print(f"FULL INPUT: {rows_in:,} records; {len(snapshot)} Parquet files")
        print("Source:", src)
        years = bronze.groupBy("trade_year").count().orderBy("trade_year")
        years.show(100, truncate=False)
        if rows_in != source_identity["expected_rows"]:
            raise RuntimeError(f"Input row count {rows_in:,} differs from expected {source_identity['expected_rows']:,}. "
                               "Stop: inspect missing files/repeated ADF writes; do not deduplicate to force a count.")
        receipt = {"source_identity": source_identity, "staging_path": src, "files": snapshot,
                   "staging_inventory_sha256": canonical_hash(snapshot), "observed_rows": rows_in,
                   "inventory_hash_scope": "Sorted path/byte-size/modification-time metadata, not file-content hashes.",
                   "adf_run_id": report["adf_run_id"]}
        if path_exists(utils, manifest_path):
            if read_json(utils, manifest_path) != receipt:
                raise RuntimeError("Existing source receipt differs. Preserved receipt will not be overwritten.")
        else:
            write_json(utils, manifest_path, receipt)
        report["stage_seconds"][stage] = round(time.perf_counter() - stage_start, 3)

        # A completion marker is written only after every required output/readback succeeds.
        if path_exists(utils, marker):
            committed = read_json(utils, marker)
            if committed["identity"] != identity:
                raise RuntimeError("Completion marker identifies a different contract/input.")
            saved = spark_session.read.format("delta").load(silver)
            current_version = int(spark_session.sql(f"DESCRIBE HISTORY delta.`{silver}`").first()["version"])
            if current_version != committed["silver_delta_version"]:
                raise RuntimeError("Published Delta version changed outside this pipeline.")
            if saved.count() != committed["row_counts"]["accepted"]:
                raise RuntimeError("Published clean row count changed.")
            if canonical_hash(inventory(utils, features)) != committed["feature_inventory_sha256"]:
                raise RuntimeError("Published feature file inventory changed.")
            if spark_session.read.parquet(features).count() != committed["row_counts"]["accepted"]:
                raise RuntimeError("Published feature row count changed.")
            if canonical_hash(inventory(utils, src)) != canonical_hash(snapshot):
                raise RuntimeError("Input changed during the reuse check.")
            report.update(status="reused", original_run_id=committed["published_run"],
                          row_counts=committed["row_counts"], silver_delta_version=current_version,
                          data_outputs_rewritten=False, quality=committed["quality"], eda=committed["eda"],
                          plots=committed["plots"], tables=committed.get("tables", {}))
            print("SAFE REUSE: same output version and Delta version; no clean/features were rewritten.")
            return report

        if path_exists(utils, silver) or path_exists(utils, features):
            raise RuntimeError("Uncommitted/partial output already exists for this version. Inspect it before "
                               "any manual cleanup; this notebook will not overwrite it or claim successful reuse.")

        stage, stage_start = "clean_and_validate", time.perf_counter()
        classified = clean_stocks(bronze, settings["max_price"]).persist(StorageLevel.DISK_ONLY)
        counts = {r["reject_reason"]: r["count"] for r in classified.groupBy("reject_reason").count().collect()}
        accepted_count = counts.pop(None, 0)
        rejected_count = sum(counts.values())
        assert rows_in == accepted_count + rejected_count, "Row accounting does not balance."
        accepted = classified.where(F.col("reject_reason").isNull()).select(*SILVER_COLUMNS)
        rejected = classified.where(F.col("reject_reason").isNotNull())
        rejected_path = f"{run_root}/rejected"
        rejected.select("ticker", "date", "reject_reason", "_source_file", "_raw_json") \
            .write.mode("error").parquet(rejected_path)
        assert spark_session.read.parquet(rejected_path).count() == rejected_count
        flags = [c for c in classified.columns if c.startswith(("_missing_", "_invalid_"))]
        missing_invalid = classified.agg(*[F.sum(F.col(c).cast("long")).alias(c) for c in flags]).first().asDict()
        finite_close = F.col("close").isNotNull() & ~F.isnan("close") & (F.abs("close") != float("inf"))
        raw_profile = classified.agg(
            F.count(F.when(finite_close, 1)).alias("finite_close_rows"),
            F.min(F.when(finite_close, F.col("close"))).alias("minimum_finite_input_close"),
            F.max(F.when(finite_close, F.col("close"))).alias("maximum_finite_input_close"),
            F.count(F.when(finite_close & (F.col("close") <= 0), 1)).alias("nonpositive_input_close_rows"),
        ).first().asDict()
        failures = quality_failures(rows_in, accepted_count, source_identity["expected_rows"], settings["max_reject_fraction"])
        if scenario == "quality_test" and not failures:
            failures.append("Controlled fixture unexpectedly passed its quality gate.")
        row_counts = {"input": rows_in, "accepted": accepted_count, "rejected": rejected_count}
        quality = {"run_id": run_id, "row_counts": row_counts, "reject_reason_counts": counts,
                   "reject_fraction": rejected_count / rows_in if rows_in else None,
                   "missing_invalid_counts": missing_invalid, "full_input_close_profile": raw_profile,
                   "contract": contract, "failures": failures,
                   "reason_policy": "Exclusive first failure; duplicate checks apply only to otherwise valid rows."}
        quality_path = f"{run_root}/quality.json"
        write_json(utils, quality_path, quality)
        report.update(row_counts=row_counts, quality=quality_path, rejected_path=rejected_path, failures=failures)
        report["stage_seconds"][stage] = round(time.perf_counter() - stage_start, 3)
        print(f"BALANCED: {rows_in:,} = {accepted_count:,} accepted + {rejected_count:,} rejected")
        print(json.dumps(plain(quality), indent=2))
        if failures:
            report["status"] = "quality_failed"
            raise RuntimeError("; ".join(failures))  # No clean, features or catalog publication.

        stage, stage_start = "save_delta_and_features", time.perf_counter()
        accepted.write.mode("error").format("delta").partitionBy("trade_year").save(silver)
        saved = spark_session.read.format("delta").load(silver).select(*SILVER_COLUMNS)
        assert saved.count() == accepted_count
        # Compare complete values, including multiplicity, not only counts or a preview.
        assert not saved.exceptAll(accepted).limit(1).count()
        assert not accepted.exceptAll(saved).limit(1).count()
        delta_version = int(spark_session.sql(f"DESCRIBE HISTORY delta.`{silver}`").first()["version"])
        make_features(saved).write.mode("error").partitionBy("trade_year").parquet(features)
        feature_data = spark_session.read.parquet(features)
        assert feature_data.count() == accepted_count
        feature_missing = feature_data.agg(*[F.count(F.when(F.col(f["name"]).isNull(), 1)).alias(f["name"])
                                             for f in FEATURE_SPEC]).first().asDict()
        feature_finite_failures = feature_data.where(F.greatest(*[
            F.when(F.col(f["name"]).isNotNull() & (F.isnan(f["name"]) | (F.abs(f["name"]) == float("inf"))), 1)
             .otherwise(0) for f in FEATURE_SPEC]) > 0).limit(1).count()
        if feature_finite_failures:
            raise RuntimeError("A derived feature is nonfinite. Stop publication and review price/volume extremes.")
        report["stage_seconds"][stage] = round(time.perf_counter() - stage_start, 3)

        stage, stage_start = "profile_and_catalog", time.perf_counter()
        eda = profile_stocks(saved)
        eda.update(run_id=run_id, output_version=output_version, feature_missing_counts=feature_missing)
        eda_path = f"{run_root}/eda.json"
        write_json(utils, eda_path, eda)
        plots = save_plots(utils, eda, f"{run_root}/plots")
        tables = {}
        if settings["register_tables"]:
            suffix = output_version[:12]
            for name, fmt, path in [(f"silver_stocks_{suffix}", "DELTA", silver),
                                    (f"stock_features_v2_{suffix}", "PARQUET", features)]:
                table = f"`{settings['catalog']}`.`{settings['schema']}`.`{name}`"
                spark_session.sql(f"CREATE TABLE IF NOT EXISTS {table} USING {fmt} LOCATION '{path}'")
                details = spark_session.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
                location = next((row["data_type"] for row in details
                                 if row["col_name"].strip().lower() == "location"), "")
                if location.rstrip("/") != path.rstrip("/"):
                    raise RuntimeError(f"Existing table {table} points elsewhere.")
                tables[name] = table
        if canonical_hash(inventory(utils, src)) != canonical_hash(snapshot):
            raise RuntimeError("ADF input changed during processing. No completion marker will be published.")
        catalog = {"dataset_id": "stock_daily", "scenario": scenario, "published_run": run_id,
                   "published_utc": utc_now(), "identity": identity, "output_version": output_version,
                   "source_receipt": manifest_path, "adf_run_id": report["adf_run_id"],
                   "row_counts": row_counts, "silver_delta_version": delta_version,
                   "clean_schema": saved.schema.jsonValue(), "feature_schema": feature_data.schema.jsonValue(),
                   "key": KEY, "target": "close", "feature_label": "label", "feature_version": "features_v2",
                   "features": FEATURE_SPEC, "prediction_time": "After current Open is known; before current Close.",
                   "assumptions": ["Previous session means previous accepted observation, not previous calendar day.",
                                   "A ticker need not identify the same company throughout the historical source.",
                                   "Currency, exchange and historical adjustment policy need review before modeling."],
                   "leakage_risks": ["Never use same-day High/Low/total Volume/Dividends/Stock_Splits as predictors here.",
                                     "Use chronological evaluation and fit preprocessing on training rows only.",
                                     "Historical publisher adjustments may not be point-in-time information."],
                   "model_readiness": "Economic price validity and cross-ticker comparability remain unverified.",
                   "outputs": {"clean": silver, "features": features, "rejected": rejected_path},
                   "feature_inventory_sha256": canonical_hash(inventory(utils, features)),
                   "quality": quality_path, "eda": eda_path, "plots": plots, "tables": tables,
                   "catalog_method": "Versioned JSON metadata; optional Unity Catalog external tables."}
        write_json(utils, marker, catalog)  # Last publication step; no overwrite.
        report["stage_seconds"][stage] = round(time.perf_counter() - stage_start, 3)
        report.update(status="published", silver_delta_version=delta_version, plots=plots,
                      eda=eda_path, tables=tables, data_outputs_rewritten=False,
                      data_outputs_created=True, economic_validity_verified=False)
        return report
    except Exception as error:
        if report["status"] != "quality_failed":
            report["status"] = "error"
        report.update(error=str(error)[:4000], failed_stage=stage)
        raise
    finally:
        if classified is not None:
            classified.unpersist()
        report.update(elapsed_seconds=round(time.perf_counter() - started, 3),
                      completed_utc=utc_now(), run_report=f"{run_root}/run.json")
        # The original permission/processing error remains the primary exception.
        try:
            write_json(utils, report["run_report"], report)
        except Exception as report_error:
            print("Could not save run report:", str(report_error)[:1500])
            if report["status"] in {"published", "reused"}:
                raise
        print(json.dumps(plain(report), indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5–7. Execute, inspect and keep the evidence
# MAGIC This cell runs the ordered job: read/receipt → clean/quarantine → quality gate
# MAGIC → Delta/features → full-population EDA/plots → catalog publication → run report.
# MAGIC It may take several minutes on the full dataset; timings exclude cluster startup.
# MAGIC For a safe rerun, execute again with exactly the same settings and unchanged input.
# MAGIC Expect status `reused` with the same output version and original run ID.
# MAGIC For a controlled failure, change only scenario to `quality_test`, rerun the
# MAGIC parameter cell and this execution cell. The separate four-row fixture should
# MAGIC produce quality_failed, four rejections and no clean/features/catalog publication.
# MAGIC Restore scenario=full afterward. Do not delete or rewrite the original CSV.
# MAGIC Use the printed report/quality/catalog paths as the actual evidence; do not
# MAGIC substitute historical Amazon-lake run IDs. No full stock-lake run is claimed yet.

# COMMAND ----------

if "dbutils" in globals():
    RESULT = run_stock_pipeline(spark, dbutils, SETTINGS)
    print("Completion evidence:", RESULT["run_report"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Finish
# MAGIC Download the printed run.json, quality.json, source receipt, catalog JSON,
# MAGIC eda.json and both SVG plots. Add them with this source to the GitHub repository.
# MAGIC Report actual input/accepted/rejected counts, versions and feature missingness.
# MAGIC Export this notebook as Source and as HTML with outputs for presentation evidence.
# MAGIC Add the following AI request to your AI-use log: adapt 01_silver.py to stock CSV-derived
# MAGIC partitions and Phase 1; returned stock validation/versioning/gate/features/EDA code;
# MAGIC record your parameter changes, review, test results and any further fixes.
# MAGIC No UPDATE/RESTORE demo is required by the Phase 1 brief, so the review-specific
# MAGIC demo is omitted. Terminate compute after saving evidence; keep the lake and outputs.
