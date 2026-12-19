"""Apply one manifest in source-key order. Retain tombstones to prevent stale resurrection."""
import re
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

from .bronze import KEYS, HEADERS, CHANGES, sources, read_rows

IST = timezone(timedelta(hours=5, minutes=30))
MONEY = ("gross_amount", "discount_amount", "net_sales_amount")
QUALITY = ("defect_count", "rework_hours", "primary_defect_code", "first_pass_flag")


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


def number(value):
    amount = Decimal(value)
    require(amount.is_finite() and abs(amount) < 10**16 and amount == amount.quantize(Decimal(".01")),
            "Invalid decimal precision")
    return amount.quantize(Decimal(".01"))


def production(row, baseline):
    if baseline:
        for field in ("planned_start", "planned_completion", "actual_start"):
            row[field] = timestamp(row[field]).isoformat()
        row["standard_hours"] = number(row["standard_hours"])
        require(row["standard_hours"] >= 0, "Negative standard hours")
        status = row["status"].upper()
        require(status in ("COMPLETED", "IN PROGRESS"), "Invalid status")
        row["status"] = status
        row.update(dict.fromkeys(QUALITY))
        if status == "IN PROGRESS":
            require(not row["actual_completion"] and row["units_produced"] == 0, "Invalid open order")
            row["actual_hours"] = number(row["actual_hours"]) if row["actual_hours"] else None
            require(row["actual_hours"] is None or row["actual_hours"] >= 0, "Negative hours")
            row.update(actual_completion=None, completion_date=None)
            return
        end = timestamp(row["actual_completion"])
        require(end >= timestamp(row["actual_start"]), "Negative cycle")
        row.update(actual_completion=end.isoformat(), completion_date=end.date())
    else:
        row["completion_date"] = date.fromisoformat(row["completion_date"])
        row.update(status="COMPLETED", actual_completion=None)
        row["rework_hours"] = number(row["rework_hours"])
        require(row["rework_hours"] >= 0 and row["defect_count"] >= 0, "Invalid quality values")
        require(row["first_pass_flag"] in (0, 1), "Invalid first pass")
        require((row["primary_defect_code"] == "NONE") == (row["defect_count"] == 0),
                "Inconsistent primary defect")
    row["actual_hours"] = number(row["actual_hours"])
    require(row["actual_hours"] >= 0 and row["units_produced"] > 0, "Invalid completed order")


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
    if "vin" in row:
        row["vin"] = "".join(row["vin"].split())
        require(re.fullmatch("[A-HJ-NPR-Z0-9]{17}", row["vin"]), "Invalid VIN")
    integers = ("daily_capacity_units", "model_year", "invoice_line_no", "units_produced",
                "defect_count", "first_pass_flag", "date_key", "day", "month", "quarter", "year", "week")
    for column in integers:
        if column in row:
            row[column] = int(row[column])
            require(0 <= row[column] < 2**31, "Invalid " + column)
    if table == "production":
        production(row, baseline)
    elif table == "sales":
        if baseline:
            row["units_sold"] = row.pop("quantity")
            row["gross_amount"] = row.pop("gross_sales_amount")
        row["invoice_date"] = date.fromisoformat(row["invoice_date"])
        row["units_sold"] = int(row["units_sold"])
        require(row["invoice_line_no"] > 0 and 0 < abs(row["units_sold"]) < 2**31, "Invalid quantity or line")
        require(row["currency"] == "INR", "Unsupported currency")
        for field in MONEY:
            row[field] = number(row[field])
            require(row[field] * row["units_sold"] >= 0, "Amount sign mismatch")
        require(row["gross_amount"] - row["discount_amount"] == row["net_sales_amount"], "Net mismatch")
    elif table == "calendar":
        day = date.fromisoformat(row["full_date"])
        require((row["date_key"], row["day"], row["month"], row["quarter"], row["year"], row["week"])
                == (int(day.strftime("%Y%m%d")), day.day, day.month, (day.month-1)//3+1, day.year,
                    day.isocalendar().week), "Calendar mismatch")
        row["full_date"] = day
    operation = "INSERT" if baseline else raw["operation"].strip().upper()
    require(operation in ("INSERT", "UPDATE", "DELETE"), "Unknown CDC operation")
    changed = None if baseline else timestamp(raw["change_timestamp"]).isoformat(timespec="microseconds")
    return dict(row, operation=operation, change_timestamp=changed, batch_id=batch, deleted=operation=="DELETE")


def active(state, name):
    return [row for row in state[name] if not row["deleted"]
            and (name != "production" or row["status"] == "COMPLETED")]


def merge(batch, files, previous):
    state = {table: {key(table, row): row for row in previous.get(table, [])} for table in KEYS}
    rejected, audit, affected = [], {}, set()
    for table, filename in sources(batch).items():
        rows = read_rows(batch, table, files[filename])
        groups = defaultdict(list)
        counts = Counter(dict.fromkeys(["INSERT", "UPDATE", "DELETE", "quarantined"], 0))

        def reject(record, reason):
            counts["quarantined"] += 1
            rejected.append(dict(file=filename, record=record, reason=reason, raw=rows[record-1]))

        for record, raw in enumerate(rows, 1):
            try:
                row = normalize(batch, table, raw)
                groups[key(table, row)].append((row, record))
            except (ValueError, InvalidOperation, OverflowError) as error:
                reject(record, str(error))

        for identity, versions in groups.items():
            versions.sort(key=lambda item: item[0]["change_timestamp"] or "", reverse=True)
            row, record = versions[0]
            if any(other["change_timestamp"] == row["change_timestamp"] and other != row
                   for other, _ in versions):
                for _, index in versions:
                    reject(index, "Conflicting rows at same timestamp")
                continue
            for _, index in versions[1:]:
                reject(index, "Duplicate or superseded version")
            before = state[table].get(identity)
            active = before and not before["deleted"]
            completing = active and before.get("status") == "IN PROGRESS"
            if before and (row["change_timestamp"] or "") <= (before["change_timestamp"] or ""):
                reject(record, "Stale change")
                continue
            if row["operation"] == "INSERT" and active and not completing:
                reject(record, "Key already active")
                continue
            if row["operation"] != "INSERT" and not active:
                reject(record, "Missing active key")
                continue
            if table == "production" and not before:
                for field in ("planned_start", "planned_completion", "actual_start", "standard_hours"):
                    row.setdefault(field, None)
            if table == "production" and before:
                # A date-only CDC image cannot supply a completion time for a newly finished order.
                for field in ("planned_start", "planned_completion", "actual_start", "standard_hours"):
                    row[field] = before.get(field)
                if row["completion_date"] == before["completion_date"]:
                    row["actual_completion"] = before["actual_completion"]
                if row["actual_start"] and row["completion_date"] < timestamp(row["actual_start"]).date():
                    reject(record, "Completion before start")
                    continue
            if table in ("sales", "production"):
                affected.add(row["vin"])
                if before:
                    affected.add(before["vin"])
            counts[row["operation"]] += 1
            state[table][identity] = dict(row, source_file=filename, source_row=record)
        require(sum(counts.values()) == len(rows), "Unaccounted source row")
        audit[table] = dict(counts, received=len(rows))

    missing = Counter()
    for table, field, parent in (("vehicles","model_code","models"), ("production","plant_code","plants"),
                                 ("sales","dealer_code","dealers"), ("production","vin","vehicles"),
                                 ("sales","vin","vehicles")):
        for row in state[table].values():
            if not row["deleted"] and (row[field],) not in state[parent]:
                missing[table+"."+field] += 1
    return ({name:list(records.values()) for name,records in state.items()},
            dict(changes=audit, missing_references=dict(missing), affected=sorted(affected)), rejected)
