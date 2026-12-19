"""Prepare and verify byte-preserving source deliveries. Run python -m lakehouse.bronze."""
import argparse
import csv
import io
import json
from hashlib import sha256
from pathlib import Path

BATCHES = ("day1", "day2", "day3")
BASE_FILES = {
    "models": "model_catalog.csv", "vehicles": "vehicle_master.csv",
    "plants": "plant_master.csv", "dealers": "dealer_master.csv",
    "calendar": "calendar.csv", "production": "production_orders_cdc.csv",
    "sales": "dealer_sales.csv",
}
KEYS = {
    "models": ("model_code",), "vehicles": ("vin",), "plants": ("plant_code",),
    "dealers": ("dealer_code",), "calendar": ("date_key",),
    "production": ("production_order_id", "vin"), "sales": ("invoice_id", "invoice_line_no"),
}
HEADERS = {
    "models": "model_code model_name body_type engine_type fuel_type",
    "vehicles": "vin model_code variant engine_type fuel_type model_year",
    "plants": "plant_code plant_name city state country daily_capacity_units",
    "dealers": "dealer_code dealer_name region city state",
    "calendar": "date_key full_date day month quarter year week day_name",
    "production": "production_order_id vin plant_code planned_start planned_completion actual_start actual_completion status units_produced standard_hours actual_hours",
    "sales": "invoice_id invoice_line_no vin dealer_code invoice_date quantity gross_sales_amount discount_amount net_sales_amount currency",
}
CHANGES = {
    "production": "production_order_id vin plant_code completion_date units_produced actual_hours rework_hours defect_count primary_defect_code first_pass_flag",
    "sales": "invoice_id invoice_line_no vin dealer_code invoice_date units_sold gross_amount discount_amount net_sales_amount currency",
}


def sources(batch):
    if batch not in BATCHES:
        raise ValueError("Unexpected batch")
    if batch == "day1":
        return BASE_FILES
    return {name: f"fact_{name}_{batch}_incremental.csv" for name in CHANGES}


def read_rows(batch, table, data):
    reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
    expected = HEADERS[table] if batch == "day1" else "batch_id change_timestamp operation " + CHANGES[table]
    fields = reader.fieldnames or []
    if len(fields) != len(set(fields)) or not set(expected.split()) <= set(fields):
        raise ValueError(f"{table}: missing or duplicate columns")
    rows = list(reader)
    if not rows or any(None in row or None in row.values() for row in rows):
        raise ValueError(f"{table}: empty file or malformed CSV row")
    return rows


def manifest(batch, files):
    expected = sources(batch)
    if set(files) != set(expected.values()):
        raise ValueError(f"{batch}: unexpected or missing CSV files")
    metadata = {}
    for table, name in expected.items():
        data = files[name]
        rows = read_rows(batch, table, data)
        metadata[name] = dict(sha256=sha256(data).hexdigest(), bytes=len(data), rows=len(rows))
    index = BATCHES.index(batch)
    return dict(schema_version=1, batch=batch, previous=BATCHES[index-1] if index else None, files=metadata)


def delivery(root, batch):
    folder = root / f"Source Files Day {BATCHES.index(batch)+1}"
    files = {path.name: path.read_bytes() for path in folder.glob("*.csv")}
    return manifest(batch, files), files


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", type=Path, default=Path("data"))
    parser.add_argument("--out", type=Path, default=Path(".private/manifests"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    for batch in BATCHES:
        description, files = delivery(args.data, batch)
        folder = args.out / batch
        folder.mkdir(exist_ok=True)
        (folder/"manifest.json").write_text(json.dumps(description, indent=2), encoding="utf8")
        for table, name in sources(batch).items():
            rows = read_rows(batch, table, files[name])
            keys = {tuple(row[field] for field in KEYS[table]) for row in rows}
            blanks = sum(not value.strip() for row in rows for value in row.values())
            print(batch, table, "rows", len(rows), "keys", len(keys), "blank cells", blanks)


if __name__ == "__main__":
    main()
