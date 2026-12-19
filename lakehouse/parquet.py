"""Stable physical types even when all Day 1 quality values are null."""
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq

from .bronze import HEADERS

AUDIT = " batch_id operation change_timestamp deleted source_file source_row"
SILVER = {name: fields + AUDIT for name, fields in HEADERS.items()}
SILVER["production"] += " completion_date defect_count primary_defect_code first_pass_flag rework_hours"
SILVER["sales"] = HEADERS["sales"].replace("quantity","units_sold").replace("gross_sales_amount","gross_amount") + AUDIT

TYPES = {
    "bigint": (pa.int64(), "date_key day month quarter year week daily_capacity_units model_year "
               "invoice_line_no units_produced units_sold defect_count first_pass_flag lead_days source_row"),
    "decimal(18,2)": (pa.decimal128(18,2), "gross_amount discount_amount net_sales_amount actual_hours "
                      "standard_hours rework_hours"),
    "date": (pa.date32(), "full_date invoice_date completion_date"),
    "double": (pa.float64(), "cycle_hours"),
    "boolean": (pa.bool_(), "deleted"),
}
COLUMNS = {field:(sql, arrow) for sql,(arrow,fields) in TYPES.items() for field in fields.split()}


def schema(fields):
    return pa.schema([(name, COLUMNS.get(name,("string",pa.string()))[1]) for name in fields.split()])


def encode(rows, fields):
    output = BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema(fields)), output, compression="snappy")
    return output.getvalue()


def decode(data, fields):
    table = pq.ParquetFile(BytesIO(data)).read()
    if table.schema != schema(fields):
        raise ValueError("Unexpected Parquet schema")
    return table.to_pylist()
