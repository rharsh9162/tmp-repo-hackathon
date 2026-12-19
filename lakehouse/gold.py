"""Recompute complete VIN histories for changed keys. Carry forward unaffected facts."""
from collections import Counter, defaultdict
from decimal import Decimal
from hashlib import sha256

from lakehouse.bronze import HEADERS
from lakehouse.glue_common import (
    COLUMNS, MONEY, SILVER, active, job_inputs, key, persist, previous_snapshot,
    read_tables, require, timestamp,
)
from lakehouse.storage import serialize

DIMENSIONS = {
    "vehicle": ("vehicles", "vin", "model_code model_name variant body_type engine_type fuel_type model_year"),
    "plant": ("plants", "plant_code", "plant_name city state country daily_capacity_units"),
    "dealer": ("dealers", "dealer_code", "dealer_name region city state"),
    "defect": ("defects", "defect_code", "defect_category severity defect_description"),
}
FACTS = {
    "production": {"vehicle": "vin", "plant": "plant_code", "defect": "primary_defect_code"},
    "sales": {"vehicle": "vin", "dealer": "dealer_code"},
}

GOLD = {"dim_date": HEADERS["calendar"]}
for kind, (_, code, attributes) in DIMENSIONS.items():
    GOLD["dim_" + kind] = f"{kind}_key {code} {attributes}"
GOLD["fact_production"] = ("production_order_id vin date_key vehicle_key plant_key defect_key units_produced "
                           "actual_hours rework_hours defect_count first_pass_flag cycle_hours batch_id")
GOLD["fact_sales"] = ("invoice_id invoice_line_no vin date_key vehicle_key dealer_key units_sold currency "
                      "gross_amount discount_amount net_sales_amount lead_days batch_id")


def surrogate(kind, code):
    return sha256(f"{kind}:{code}".encode()).hexdigest()[:24]


def dimensions(state):
    tables = {"dim_date": [select_fields(row, GOLD["dim_date"]) for row in state["calendar"]]}
    lookup = {"date": {row["full_date"]: row["date_key"] for row in tables["dim_date"]}}
    models = {row["model_code"]: row for row in state["models"]}
    codes = {row["primary_defect_code"] for row in state["production"] if row["primary_defect_code"]}
    defects = [{"defect_code": code, "defect_description": "No Defect" if code == "NONE" else None}
               for code in sorted(codes | {"NONE"})]

    for kind, (source, code, attributes) in DIMENSIONS.items():
        primary = kind + "_key"
        unknown = dict.fromkeys(attributes.split())
        unknown.update({primary: "0", code: "Unknown"})
        members = [unknown]
        lookup[kind] = {}
        rows = defects if kind == "defect" else state[source]
        for row in rows:
            value = row[code]
            member = select_fields(row, attributes)
            if kind == "vehicle":
                model = models.get(row["model_code"], {})
                member.update(model_name=model.get("model_name", "Unknown"), body_type=model.get("body_type"))
            identifier = "1" if kind == "defect" and value == "NONE" else surrogate(kind, value)
            lookup[kind][value] = identifier
            members.append({**member, code: value, primary: identifier})
        tables["dim_" + kind] = members
    return tables, lookup


def select_fields(row, fields):
    return {field: row.get(field) for field in fields.split()}


def production_fact(order, lookup):
    hours = None
    if order["actual_completion"] and order["actual_start"]:
        elapsed = timestamp(order["actual_completion"]) - timestamp(order["actual_start"])
        hours = round(elapsed.total_seconds() / 3600, 4)

    fact = select_fields(order, GOLD["fact_production"])
    fact.update(
        date_key=lookup["date"][order["completion_date"]],
        vehicle_key=lookup["vehicle"].get(order["vin"], "0"),
        plant_key=lookup["plant"].get(order["plant_code"], "0"),
        defect_key=lookup["defect"].get(order["primary_defect_code"], "0"),
        cycle_hours=hours,
    )
    return fact


def sales_facts(invoices, completions, lookup):
    """Only the first positive sale per VIN gets a lead time. Returns do not count."""
    sold_vins = set()
    for invoice in sorted(invoices, key=lambda row: (row["invoice_date"], key("sales", row))):
        vin = invoice["vin"]
        day = invoice["invoice_date"]
        lead_days = None
        if invoice["units_sold"] > 0 and vin not in sold_vins:
            last_completion = max((d for d in completions[vin] if d <= day), default=None)
            if last_completion:
                lead_days = (day - last_completion).days
            sold_vins.add(vin)

        fact = select_fields(invoice, GOLD["fact_sales"])
        fact.update(
            date_key=lookup["date"][day],
            vehicle_key=lookup["vehicle"].get(vin, "0"),
            dealer_key=lookup["dealer"].get(invoice["dealer_code"], "0"),
            lead_days=lead_days,
        )
        yield fact


def build(state, previous, affected):
    """Carry forward unchanged facts and rebuild the history of each affected VIN."""
    tables, lookup = dimensions(state)
    affected_vins = set(affected)
    # Retry unresolved references when master data arrives late.
    for rows in previous.values():
        for row in rows:
            if any(row.get(field) == "0" for field in ("plant_key", "vehicle_key", "dealer_key")):
                affected_vins.add(row["vin"])

    for name in FACTS:
        table = "fact_" + name
        tables[table] = [row for row in previous.get(table, []) if row["vin"] not in affected_vins]

    completions = defaultdict(list)
    for order in active(state, "production"):
        if order["vin"] in affected_vins:
            completions[order["vin"]].append(order["completion_date"])
            tables["fact_production"].append(production_fact(order, lookup))

    invoices = [row for row in active(state, "sales") if row["vin"] in affected_vins]
    tables["fact_sales"].extend(sales_facts(invoices, completions, lookup))
    return tables


def totals(rows, dates=None):
    grouped = defaultdict(Counter)
    for row in rows:
        day = row["invoice_date"] if dates is None else dates[row["date_key"]]
        group = grouped[f"{day} {row['currency']}"]
        group["lines"] += 1
        for field in ("units_sold", *MONEY):
            group[field] += row[field]
    return dict(grouped)


def verify(state, tables):
    dates = {row["date_key"]: row["full_date"] for row in tables["dim_date"]}
    require(len(dates) == len(tables["dim_date"]), "Duplicate date key")

    by_code = {}
    for kind, (_, code, _) in DIMENSIONS.items():
        rows = tables["dim_" + kind]
        keys = {row[code]: row[kind + "_key"] for row in rows}
        require(len(keys) == len(rows), "Duplicate natural key")
        require(len(set(keys.values())) == len(rows), "Duplicate dimension key")
        require(keys.get("Unknown") == "0", "Missing unknown member")
        by_code[kind] = keys

    for name, references in FACTS.items():
        source = {key(name, row): row for row in active(state, name)}
        facts = tables["fact_" + name]
        require(len(facts) == len(source) and {key(name, row) for row in facts} == set(source), "Fact key drift")
        date_field = "completion_date" if name == "production" else "invoice_date"
        for fact in facts:
            original = source[key(name, fact)]
            for kind, field in references.items():
                expected = by_code[kind].get(original[field], "0")
                require(fact[kind + "_key"] == expected, f"Wrong {kind} key")
            common = fact.keys() & original.keys()
            require(all(fact[field] == original[field] for field in common), "Measure drift")
            day = original[date_field]
            require(dates.get(fact["date_key"]) == day and fact["date_key"] == int(day.strftime("%Y%m%d")),
                    "Fact date mismatch")

    silver = totals(active(state, "sales"))
    gold = totals(tables["fact_sales"], dates)
    require(silver == gold, "Sales reconciliation failed")
    return dict(rows={table: len(rows) for table, rows in tables.items()},
                completed_orders=len(active(state, "production")),
                inspected=sum(r["first_pass_flag"] is not None for r in tables["fact_production"]),
                net_inr=sum((r["net_sales_amount"] for r in tables["fact_sales"]), Decimal("0.00")),
                sales_by_date={"silver": silver, "gold": gold})


def catalog(bucket, attempt):
    statements = []
    for name, fields in GOLD.items():
        columns = ", ".join(f"`{field}` {COLUMNS.get(field, ('string',))[0]}" for field in fields.split())
        statements.append(f"CREATE EXTERNAL TABLE {name} ({columns}) STORED AS PARQUET "
                          f"LOCATION 's3://{bucket}/gold/{name}/{attempt}/';")
    return statements


def run_gold(store, batch, attempt, digest):
    audit = store.document(f"control/{attempt}/silver.json")
    identity = (audit["batch"], audit["attempt"], audit["digest"])
    require(identity == (batch, attempt, digest), "Silver attempt mismatch")

    state = read_tables(store, "silver", attempt, SILVER)
    fact_schemas = {"fact_" + name: GOLD["fact_" + name] for name in FACTS}
    previous = previous_snapshot(store, batch, "gold", fact_schemas)
    tables = build(state, previous, audit["affected"])
    restored = persist(store, "gold", attempt, GOLD, tables)
    report = verify(state, restored)
    require(report["completed_orders"] == audit["expected_completed"], "Production reconciliation failed")
    report.update(batch=batch, attempt=attempt, digest=digest, verified=True, changes=audit["changes"])

    statements = catalog(store.bucket, attempt)
    store.write(f"control/{attempt}/catalog.sql", "\n\n".join(statements).encode())
    store.write(f"control/{attempt}/gold.json", serialize(report))
    print(batch, "gold", attempt, report["rows"])


if __name__ == "__main__":
    run_gold(*job_inputs())
