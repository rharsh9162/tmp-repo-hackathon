"""Read-only Step Functions gate before the Silver job."""
import json
import os
from uuid import uuid4

from .bronze import BATCHES
from .storage import Storage


class WaitingForPreviousBatch(Exception):
    """Retry when the preceding load has not published its verified marker."""


def ready(store, batch, digest):
    index = BATCHES.index(batch)
    current = store.committed(batch)
    if current:
        if current["digest"] != digest or current.get("verified") is not True:
            raise ValueError("Conflicting or unverified batch marker")
        return dict(batch=batch, replay=True, attempt=current["attempt"])

    if index:
        previous = store.committed(BATCHES[index - 1])
        if not previous or previous.get("verified") is not True:
            raise WaitingForPreviousBatch(batch)

    # Recompute checksums, headers and row counts against the original manifest.
    store.inputs(batch, digest)
    return dict(batch=batch, digest=digest, replay=False, attempt=f"{batch}/{uuid4().hex}")


def handler(event, context):
    result = ready(Storage(os.environ["BUCKET"]), event["batch"], event["digest"])
    print(json.dumps(result))
    return result
