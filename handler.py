"""Publish a batch only after Gold reconciles the same Silver attempt."""
import os
import re

from lakehouse.bronze import BATCHES
from lakehouse.storage import Storage, serialize


def commit(store, batch, attempt, digest):
    if batch not in BATCHES or not re.fullmatch(batch + "/[0-9a-f]{32}", attempt):
        raise ValueError("Invalid batch or attempt")
    if not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("Invalid manifest checksum")

    marker = dict(batch=batch, attempt=attempt, digest=digest, verified=True)
    report = store.document(f"control/{attempt}/gold.json")
    if report.get("verified") is not True or any(report.get(k) != v for k, v in marker.items()):
        raise ValueError("Gold report failed verification")

    current = store.committed(batch)
    if current is not None:
        if current != marker:
            raise ValueError("A different attempt already committed this batch")
        return current

    store.write(f"control/{batch}/verified.json", serialize(marker))
    return marker


def gate(event, context):
    store = Storage(os.environ["BUCKET"])
    return commit(store, event["batch"], event["attempt"], event["digest"])
