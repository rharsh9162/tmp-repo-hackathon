"""Clean Bronze rows, apply changes and publish the reconciled Silver snapshot."""
import re
from collections import Counter, defaultdict
from datetime import date
from decimal import Decimal, InvalidOperation

from lakehouse.bronze import BATCHES, CHANGES, HEADERS, KEYS, read_rows, sources
from lakehouse.glue_common import (
    COLUMNS, MONEY, SILVER, active, job_inputs, key, persist, previous_snapshot, require, timestamp,
)
from lakehouse.storage import serialize

# Returns can have signed quantities. Other source integers must be nonnegative.
UNSIGNED_FIELDS = {name for name, (sql_type, _) in COLUMNS.items() if sql_type == "bigint"} - {"units_sold"}
QUALITY = ("defect_count", "rework_hours", "primary_defect_code", "first_pass_flag")
ORDER_FIELDS = ("planned_start", "planned_completion", "actual_start", "standard_hours")
REFERENCES = (
    ("vehicles", "model_code", "models"),
    ("production", "plant_code", "plants"),
    ("production", "vin", "vehicles"),
    ("sales", "dealer_code", "dealers"),
    ("sales", "vin", "vehicles"),
)


def parse_decimal(value):
    amount = Decimal(value)
    require(amount.is_finite() and abs(amount) < 10**16, "Invalid decimal precision")
    rounded = amount.quantize(Decimal("0.01"))
    require(amount == rounded, "Invalid decimal precision")
    return rounded


def normalize_production(row, baseline):
    if baseline:
        for field in ("planned_start", "planned_completion", "actual_start"):
            row[field] = timestamp(row[field]).isoformat()
        row["standard_hours"] = parse_decimal(row["standard_hours"])
        require(row["standard_hours"] >= 0, "Negative standard hours")
        status = row["status"].upper()
        require(status in ("COMPLETED", "IN PROGRESS"), "Invalid status")
        row["status"] = status
        row.update(dict.fromkeys(QUALITY))
        if status == "IN PROGRESS":
            require(not row["actual_completion"] and row["units_produced"] == 0, "Invalid open order")
            row["actual_hours"] = parse_decimal(row["actual_hours"]) if row["actual_hours"] else None
            require(row["actual_hours"] is None or row["actual_hours"] >= 0, "Negative hours")
            row.update(actual_completion=None, completion_date=None)
            return
        end = timestamp(row["actual_completion"])
        require(end >= timestamp(row["actual_start"]), "Negative cycle")
        row.update(actual_completion=end.isoformat(), completion_date=end.date())
    else:
        row["completion_date"] = date.fromisoformat(row["completion_date"])
        row.update(status="COMPLETED", actual_completion=None)
        row["rework_hours"] = parse_decimal(row["rework_hours"])
        require(row["rework_hours"] >= 0 and row["defect_count"] >= 0, "Invalid quality values")
        require(row["first_pass_flag"] in (0, 1), "Invalid first pass")
        require((row["primary_defect_code"] == "NONE") == (row["defect_count"] == 0),
                "Inconsistent primary defect")
    row["actual_hours"] = parse_decimal(row["actual_hours"])
    require(row["actual_hours"] >= 0 and row["units_produced"] > 0, "Invalid completed order")


def normalize_sales(row, baseline):
    if baseline:
        row["units_sold"] = row.pop("quantity")
        row["gross_amount"] = row.pop("gross_sales_amount")
    row["invoice_date"] = date.fromisoformat(row["invoice_date"])
    row["units_sold"] = int(row["units_sold"])
    require(row["invoice_line_no"] > 0 and 0 < abs(row["units_sold"]) < 2**31, "Invalid quantity or line")
    require(row["currency"] == "INR", "Unsupported currency")
    for field in MONEY:
        row[field] = parse_decimal(row[field])
        require(row[field] * row["units_sold"] >= 0, "Amount sign mismatch")
    require(row["gross_amount"] - row["discount_amount"] == row["net_sales_amount"], "Net mismatch")


def normalize(batch, table, raw):
    baseline = batch == "day1"
    fields = HEADERS[table] if baseline else CHANGES[table]
    row = {field: raw[field].strip() for field in fields.split()}
    if not baseline:
        require(raw["batch_id"].strip().lower() == batch, "Wrong batch")
    optional = {"actual_hours", "actual_completion"} if table == "production" else set()
    for field, value in row.items():
        require(value or field in optional, "Blank " + field)
        if field.endswith("_code") or field in ("vin", "currency"):
            row[field] = value.upper()
        elif field in UNSIGNED_FIELDS:
            row[field] = int(value)
            require(0 <= row[field] < 2**31, "Invalid " + field)
    if "vin" in row:
        row["vin"] = "".join(row["vin"].split())
        require(re.fullmatch("[A-HJ-NPR-Z0-9]{17}", row["vin"]), "Invalid VIN")
    if table == "production":
        normalize_production(row, baseline)
    elif table == "sales":
        normalize_sales(row, baseline)
    elif table == "calendar":
        day = date.fromisoformat(row["full_date"])
        expected = dict(date_key=int(day.strftime("%Y%m%d")), day=day.day, month=day.month,
                        quarter=(day.month - 1) // 3 + 1, year=day.year, week=day.isocalendar().week)
        require(all(row[field] == value for field, value in expected.items()), "Calendar mismatch")
        row["full_date"] = day
    operation = "INSERT" if baseline else raw["operation"].strip().upper()
    require(operation in ("INSERT", "UPDATE", "DELETE"), "Unknown CDC operation")
    changed = None if baseline else timestamp(raw["change_timestamp"]).isoformat(timespec="microseconds")
    return dict(row, operation=operation, change_timestamp=changed, batch_id=batch, deleted=operation == "DELETE")


def latest_changes(batch, table, rows, reject):
    """Keep one version per business key. Conflicting latest versions are all rejected."""
    groups = defaultdict(list)
    for record, raw in enumerate(rows, 1):
        try:
            row = normalize(batch, table, raw)
            groups[key(table, row)].append((row, record))
        except (ValueError, InvalidOperation, OverflowError) as error:
            reject(record, str(error))

    for identity, versions in groups.items():
        versions.sort(key=lambda pair: pair[0]["change_timestamp"] or "", reverse=True)
        latest, record = versions[0]
        if any(row["change_timestamp"] == latest["change_timestamp"] and row != latest
               for row, _ in versions):
            for _, index in versions:
                reject(index, "Conflicting rows at same timestamp")
            continue
        for _, index in versions[1:]:
            reject(index, "Duplicate or superseded version")
        yield identity, latest, record


def validate_change(row, previous):
    if previous:
        require((row["change_timestamp"] or "") > (previous["change_timestamp"] or ""), "Stale change")
    exists = previous is not None and not previous["deleted"]
    if row["operation"] == "INSERT":
        # A completion arrives as an insert against an open production order.
        require(not exists or previous.get("status") == "IN PROGRESS", "Key already active")
    else:
        require(exists, "Missing active key")


def restore_order_fields(row, previous):
    """Incremental orders supply a completion date but omit planning and start fields."""
    for field in ORDER_FIELDS:
        row[field] = previous.get(field)
    if row["completion_date"] == previous.get("completion_date"):
        row["actual_completion"] = previous["actual_completion"]
    if row["actual_start"]:
        require(row["completion_date"] >= timestamp(row["actual_start"]).date(), "Completion before start")


def merge(batch, files, previous):
    state = {table: {key(table, row): row for row in previous.get(table, [])} for table in KEYS}
    rejected, changes, affected_vins = [], {}, set()

    for table, filename in sources(batch).items():
        rows = read_rows(batch, table, files[filename])
        counts = Counter(INSERT=0, UPDATE=0, DELETE=0, quarantined=0)

        def reject(record, reason):
            counts["quarantined"] += 1
            rejected.append(dict(file=filename, record=record, reason=reason, raw=rows[record - 1]))

        for identity, row, record in latest_changes(batch, table, rows, reject):
            before = state[table].get(identity)
            try:
                validate_change(row, before)
                if table == "production" and batch != "day1":
                    restore_order_fields(row, before or {})
            except ValueError as error:
                reject(record, str(error))
                continue

            if table in ("sales", "production"):
                affected_vins.add(row["vin"])
                if before:
                    affected_vins.add(before["vin"])
            counts[row["operation"]] += 1
            state[table][identity] = dict(row, source_file=filename, source_row=record)

        require(sum(counts.values()) == len(rows), "Unaccounted source row")
        changes[table] = dict(counts, received=len(rows))

    missing = Counter()
    for table, field, parent in REFERENCES:
        for row in state[table].values():
            if not row["deleted"] and (row[field],) not in state[parent]:
                missing[f"{table}.{field}"] += 1

    tables = {name: list(records.values()) for name, records in state.items()}
    audit = dict(changes=changes, missing_references=dict(missing), affected=sorted(affected_vins))
    return tables, audit, rejected


def reconcile(files, previous, state, audit, rejects, batch):
    changes = audit["changes"]["production"]
    if batch == "day1":
        filename = sources(batch)["production"]
        raw = read_rows(batch, "production", files[filename])
        completed = sum(row["status"].strip().upper() == "COMPLETED" for row in raw)
        excluded = sum(item["file"] == filename and item["raw"]["status"].strip().upper() == "COMPLETED"
                       for item in rejects)
        audit.update(raw_completed=completed, excluded_completed=excluded)
        expected = completed - excluded
    else:
        expected = len(active(previous, "production")) + changes["INSERT"] - changes["DELETE"]
    require(expected == len(active(state, "production")), "Completed order count mismatch")

    sales = active(state, "sales")
    prior_sales = len(active(previous, "sales")) if previous else 0
    changes = audit["changes"]["sales"]
    require(prior_sales + changes["INSERT"] - changes["DELETE"] == len(sales),
            "Active invoice count mismatch")
    audit.update(expected_completed=expected, prior_sales=prior_sales, active_sales=len(sales),
                 net_inr=sum((row["net_sales_amount"] for row in sales), Decimal("0.00")),
                 rows={name: len(rows) for name, rows in state.items()})


def run_silver(store, batch, attempt, digest):
    require(batch in BATCHES and re.fullmatch(batch + "/[0-9a-f]{32}", attempt), "Invalid attempt")
    require(re.fullmatch("[0-9a-f]{64}", digest), "Invalid manifest checksum")
    files = store.inputs(batch, digest)
    previous = previous_snapshot(store, batch, "silver", SILVER)
    state, audit, rejects = merge(batch, files, previous)
    reconcile(files, previous, state, audit, rejects, batch)
    audit.update(batch=batch, digest=digest, attempt=attempt)
    persist(store, "silver", attempt, SILVER, state)
    store.write(f"quarantine/{attempt}/rejects.json", serialize(rejects))
    store.write(f"control/{attempt}/silver.json", serialize(audit))
    print(batch, "silver", attempt, audit["changes"])


if __name__ == "__main__":
    run_silver(*job_inputs())
