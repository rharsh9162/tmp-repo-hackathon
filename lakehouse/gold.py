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
FACTS = ("production", "sales")


GOLD = {"dim_date": HEADERS["calendar"]}
for kind, (_, code, attributes) in DIMENSIONS.items():
    GOLD["dim_" + kind] = f"{kind}_key {code} {attributes}"
GOLD["fact_production"] = ("production_order_id vin date_key vehicle_key plant_key defect_key units_produced "
                           "actual_hours rework_hours defect_count first_pass_flag cycle_hours batch_id")
GOLD["fact_sales"] = ("invoice_id invoice_line_no vin date_key vehicle_key dealer_key units_sold currency "
                      "gross_amount discount_amount net_sales_amount lead_days batch_id")


def surrogate(kind, code):
    return sha256(f"{kind}:{code}".encode()).hexdigest()[: 24]


def dimensions(state):
    date_fields = HEADERS["calendar"].split()
    dates = [{field: row[field] for field in date_fields} for row in state["calendar"]]
    tables = {"dim_date": dates}
    lookup = {"date": {row["full_date"]: row["date_key"] for row in tables["dim_date"]}}
    catalog = {row["model_code"]: row for row in state["models"]}
    codes = {row["primary_defect_code"] for row in state["production"] if row["primary_defect_code"]}
    defects = [dict(defect_code=code, defect_category=None,
                    defect_description="No Defect" if code == "NONE" else None)
               for code in sorted(codes | {"NONE"})]
    for kind, (source, code, attributes) in DIMENSIONS.items():
        primary = kind + "_key"
        unknown = dict.fromkeys(attributes.split())
        unknown.update({primary: "0", code: "Unknown"})
        members, lookup[kind] = [unknown], {}
        for row in defects if kind == "defect" else state[source]:
            value = row[code]
            member = {field: row.get(field) for field in attributes.split()}
            if kind == "vehicle":
                model = catalog.get(row["model_code"], {})
                member.update(model_name=model.get("model_name", "Unknown"), body_type=model.get("body_type"))
            identifier = "1" if kind == "defect" and value == "NONE" else surrogate(kind, value)
            lookup[kind][value] = identifier
            members.append({**member, code: value, primary: identifier})
        tables["dim_" + kind] = members
    return tables, lookup


def build(state, previous, affected):
    """Refresh dimensions and rebuild facts only for vehicles affected by this batch."""
    tables, lookup = dimensions(state)
    affected_vins = set(affected)
    # Revisit unresolved master keys even if the next batch has no transaction change.
    for fact in previous.get("fact_production", []) + previous.get("fact_sales", []):
        if any(fact.get(field) == "0" for field in ("plant_key", "vehicle_key", "dealer_key")):
            affected_vins.add(fact["vin"])
    for name in FACTS:
        fact = "fact_" + name
        tables[fact] = [row for row in previous.get(fact, []) if row["vin"] not in affected_vins]
    completions = defaultdict(list)
    for order in active(state, "production"):
        vin = order["vin"]
        if vin not in affected_vins:
            continue
        day = order["completion_date"]
        completions[vin].append(day)
        hours = None
        if order["actual_completion"] and order["actual_start"]:
            elapsed = timestamp(order["actual_completion"]) - timestamp(order["actual_start"])
            hours = round(elapsed.total_seconds() / 3600, 4)
        fact = {name: order[name] for name in ("production_order_id", "vin", "units_produced", "actual_hours",
                                             "rework_hours", "defect_count", "first_pass_flag", "batch_id")}
        fact.update(date_key=lookup["date"][day], cycle_hours=hours,
                    vehicle_key=lookup["vehicle"].get(vin, "0"),
                    plant_key=lookup["plant"].get(order["plant_code"], "0"),
                    defect_key=lookup["defect"].get(order["primary_defect_code"], "0"))
        tables["fact_production"].append(fact)
    sold_vins = set()
    for invoice in sorted(active(state, "sales"), key=lambda r: (r["invoice_date"], key("sales", r))):
        vin, day = invoice["vin"], invoice["invoice_date"]
        if vin not in affected_vins:
            continue
        lead_days = None
        if invoice["units_sold"] > 0 and vin not in sold_vins:
            prior = [completion for completion in completions[vin] if completion <= day]
            if prior:
                lead_days = (day - max(prior)).days
            sold_vins.add(vin)
        fact = {name: invoice[name] for name in ("invoice_id", "invoice_line_no", "vin", "currency",
                                                "units_sold", "batch_id", *MONEY)}
        fact.update(date_key=lookup["date"][day], vehicle_key=lookup["vehicle"].get(vin, "0"),
                    dealer_key=lookup["dealer"].get(invoice["dealer_code"], "0"), lead_days=lead_days)
        tables["fact_sales"].append(fact)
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
    members = {}
    for kind in ("date", *DIMENSIONS):
        primary = kind + "_key"
        rows = tables["dim_" + kind]
        members[primary] = {row[primary] for row in rows}
        require(len(members[primary]) == len(rows), "Duplicate dimension key")
    by_code = {}
    for kind, (_, code, _) in DIMENSIONS.items():
        rows = tables["dim_" + kind]
        by_code[kind] = {row[code]: row[kind + "_key"] for row in rows}
        require(len(by_code[kind]) == len(rows), "Duplicate natural key")
    for name in FACTS:
        source = {key(name, row): row for row in active(state, name)}
        facts = tables["fact_" + name]
        require(len(facts) == len(source) and {key(name, r) for r in facts} == set(source), "Fact key drift")
        for row in facts:
            for field, values in members.items():
                if field in row:
                    require(row[field] in values, "Missing dimension key")
            before = source[key(name, row)]
            references = {"vehicle": before["vin"]}
            if name == "production":
                references.update(plant=before["plant_code"], defect=before["primary_defect_code"])
            else:
                references["dealer"] = before["dealer_code"]
            for kind, code in references.items():
                require(row[kind + "_key"] == by_code[kind].get(code, "0"), f"Wrong {kind} key")
            require(all(row[field] == before[field] for field in row.keys() & before.keys()), "Measure drift")
            day = before["completion_date" if name == "production" else "invoice_date"]
            require(row["date_key"] == int(day.strftime("%Y%m%d")), "Fact date mismatch")
    dates = {r["date_key"]: r["full_date"] for r in tables["dim_date"]}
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
    fact_schemas = {name: GOLD[name] for name in ("fact_sales", "fact_production")}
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
