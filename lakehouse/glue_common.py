"""Shared Glue arguments, table schemas and snapshot I/O for Silver and Gold."""
import re
from datetime import datetime, timedelta, timezone
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq

from .bronze import BATCHES, HEADERS, KEYS
from .storage import Storage

IST = timezone(timedelta(hours=5, minutes=30))
MONEY = ("gross_amount", "discount_amount", "net_sales_amount")
AUDIT = " batch_id operation change_timestamp deleted source_file source_row"
SILVER = {name: fields + AUDIT for name, fields in HEADERS.items()}
SILVER["production"] += " completion_date defect_count primary_defect_code first_pass_flag rework_hours"
SILVER["sales"] = HEADERS["sales"].replace("quantity", "units_sold").replace("gross_sales_amount", "gross_amount") + AUDIT

TYPES = {
    "bigint": (pa.int64(), "date_key day month quarter year week daily_capacity_units model_year "
               "invoice_line_no units_produced units_sold defect_count first_pass_flag lead_days source_row"),
    "decimal(18,2)": (pa.decimal128(18, 2), "gross_amount discount_amount net_sales_amount actual_hours "
                      "standard_hours rework_hours"),
    "date": (pa.date32(), "full_date invoice_date completion_date"),
    "double": (pa.float64(), "cycle_hours"),
    "boolean": (pa.bool_(), "deleted"),
}
COLUMNS = {field: (sql, arrow) for sql, (arrow, fields) in TYPES.items() for field in fields.split()}


def schema(fields):
    return pa.schema([(name, COLUMNS.get(name, ("string", pa.string()))[1]) for name in fields.split()])


def encode(rows, fields):
    output = BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema(fields)), output, compression="snappy")
    return output.getvalue()


def decode(data, fields):
    table = pq.ParquetFile(BytesIO(data)).read()
    if table.schema != schema(fields):
        raise ValueError("Unexpected Parquet schema")
    return table.to_pylist()


def key(table, row):
    return tuple(row[field] for field in KEYS[table])


def require(valid, message):
    if not valid:
        raise ValueError(message)


def timestamp(value):
    require("T" in value or " " in value, "Missing time")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=IST)
    return parsed.astimezone(IST)


def active(state, name):
    return [row for row in state[name] if not row["deleted"]
            and (name != "production" or row["status"] == "COMPLETED")]


def previous_snapshot(store, batch, layer, schemas):
    index = BATCHES.index(batch)
    if index == 0:
        return {}
    prior_batch = BATCHES[index - 1]
    marker = store.committed(prior_batch)
    require(marker and marker.get("verified") is True and marker.get("batch") == prior_batch,
            "Missing verified predecessor")
    attempt = marker["attempt"]
    require(re.fullmatch(prior_batch + "/[0-9a-f]{32}", attempt), "Invalid predecessor path")
    return read_tables(store, layer, attempt, schemas)


def read_tables(store, layer, attempt, schemas):
    return {
        name: decode(store.read(f"{layer}/{name}/{attempt}/part.parquet"), fields)
        for name, fields in schemas.items()
    }


def persist(store, layer, attempt, schemas, tables):
    for name, fields in schemas.items():
        path = f"{layer}/{name}/{attempt}/part.parquet"
        store.write(path, encode(tables[name], fields))
    restored = read_tables(store, layer, attempt, schemas)
    require(restored == tables, f"{layer} Parquet round trip failed")
    return restored


def job_inputs():
    import sys
    from awsglue.utils import getResolvedOptions

    args = getResolvedOptions(sys.argv, ["bucket", "batch", "attempt", "digest"])
    return Storage(args["bucket"]), args["batch"], args["attempt"], args["digest"]
