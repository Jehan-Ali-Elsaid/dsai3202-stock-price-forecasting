import hashlib
import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from adlfs import AzureBlobFileSystem
from azure.identity.aio import AzureCliCredential

LAKE = "stockforcasting60100358"
RUN = "152883097264826"
FS = AzureBlobFileSystem(
    account_name=LAKE,
    credential=AzureCliCredential()
)
BASE = "curated/stock_phase1/project_data"
REPORT = f"{BASE}/workflow_v3/full/runs/{RUN}/success.json"
DEST = f"{BASE}/feature_store/stock_features/{RUN}/daily_ts_v1"
TS = pa.timestamp("us", tz="UTC")
FEATURES = [
    "open_price",
    "previous_close",
    "mean_close_previous_5",
    "previous_range_fraction",
    "log_previous_volume",
]

# Check timestamp conversion before writing anything.
probe = pa.array([date(2024, 11, 1)], type=pa.date32())
assert pc.cast(pc.cast(probe, TS), pa.date32()).equals(probe)

report = json.loads(FS.cat_file(REPORT))
assert report["status"] == "published"
assert report["run_id"] == RUN

prefix = f"abfss://curated@{LAKE}.dfs.core.windows.net/"
assert report["features_path"].startswith(prefix)
source = "curated/" + report["features_path"][len(prefix):]
files = sorted(
    p for p in FS.find(source) if p.endswith(".parquet")
)
assert files, "No source files."

if FS.exists(DEST):
    raise RuntimeError(
        "Destination already exists. Stop here; do not overwrite it."
    )

# Validate every source schema and the complete row count.
schema = None
expected = {}

for i, path in enumerate(files, 1):
    with FS.open(path, "rb") as handle:
        pf = pq.ParquetFile(handle)
        current = pf.schema_arrow.remove_metadata()
        if schema is None:
            schema = current
        assert current.equals(schema), f"Schema differs: {path}"
        expected[path] = pf.metadata.num_rows

    if i % 100 == 0:
        print(
            f"Checked {i}/{len(files)} source schemas",
            flush=True
        )

assert set(schema.names) == set(
    ["ticker", "date", "label"] + FEATURES
)
assert schema.field("ticker").type == pa.string()
assert schema.field("date").type == pa.date32()
assert all(
    schema.field(n).type == pa.float64()
    for n in FEATURES + ["label"]
)
assert sum(expected.values()) == report["row_counts"]["accepted"]

out_schema = schema.append(pa.field("trade_year", pa.int32()))
out_schema = out_schema.append(pa.field("event_ts", TS))
FS.makedirs(f"{DEST}/data", exist_ok=False)

total = 0

for i, path in enumerate(files, 1):
    output = f"{DEST}/data/part-{i:06d}.parquet"
    written = 0

    with FS.open(path, "rb") as source_handle:
        pf = pq.ParquetFile(source_handle)

        with FS.open(output, "wb") as target_handle:
            with pq.ParquetWriter(
                target_handle,
                out_schema,
                compression="snappy",
                coerce_timestamps="us"
            ) as writer:
                for batch in pf.iter_batches(batch_size=65536):
                    table = pa.Table.from_batches(
                        [batch]
                    ).replace_schema_metadata(None)

                    assert (
                        table["ticker"].null_count
                        == table["date"].null_count
                        == 0
                    )

                    event_ts = pc.cast(table["date"], TS)
                    assert pc.cast(
                        event_ts, pa.date32()
                    ).equals(table["date"])

                    year = pc.cast(
                        pc.year(table["date"]), pa.int32()
                    )
                    table = table.append_column("trade_year", year)
                    table = table.append_column("event_ts", event_ts)
                    writer.write_table(table)
                    written += table.num_rows

    # Check the saved file's schema and count.
    with FS.open(output, "rb") as handle:
        saved = pq.ParquetFile(handle)
        assert saved.metadata.num_rows == written == expected[path]
        assert saved.schema_arrow.remove_metadata().equals(
            out_schema
        )

    total += written

    if i % 25 == 0 or i == len(files):
        print(
            f"Wrote {i}/{len(files)} files; {total:,} rows",
            flush=True
        )

assert total == report["row_counts"]["accepted"]

uri = (
    f"abfss://curated@{LAKE}.dfs.core.windows.net/"
    + DEST[len("curated/"):]
)

manifest = {
    "status": "prepared",
    "source_run_id": RUN,
    "source_success_report": REPORT,
    "source_features_path": report["features_path"],
    "source_input_version": report["input_version"],
    "source_output_version": report["output_version"],
    "source_code_version": report["code_version"],
    "script_sha256": hashlib.sha256(
        Path(__file__).read_bytes()
    ).hexdigest(),
    "rows": total,
    "part_files": len(files),
    "source_path_for_spec": uri + "/data/*.parquet",
    "timestamp_column": "event_ts",
    "timestamp_type": "timestamp[us, tz=UTC]",
    "timestamp_assumption": (
        "Trading-date index at midnight UTC; "
        "actual intraday availability is not established."
    ),
    "features": FEATURES,
    "target_column": "label",
    "verification": (
        "All source/output schemas and per-file row counts; "
        "date/timestamp roundtrip for every batch. "
        "No full-value output comparison."
    ),
}

text = json.dumps(manifest, indent=2) + "\n"

# Write completion evidence only after all checks pass.
with FS.open(f"{DEST}/snapshot.json", "wt") as handle:
    handle.write(text)

project = Path(__file__).resolve().parent.parent
(project / "evidence").mkdir(exist_ok=True)
(project / "evidence" / "stock-snapshot.json").write_text(text)

print("SNAPSHOT PREPARED:", total)
print("Timestamp:", TS)
print("Source for registration:", manifest["source_path_for_spec"])
