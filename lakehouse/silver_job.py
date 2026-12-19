"""One verified Silver snapshot per attempt. Write the success report last."""
import re
from decimal import Decimal

from .bronze import BATCHES, read_rows, sources
from .parquet import SILVER, decode, encode
from .silver import active, merge, require
from .storage import serialize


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
