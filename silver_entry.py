"""AWS Glue 5.1 Silver entry point. Step Functions supplies the batch, attempt and digest."""
import sys

from awsglue.utils import getResolvedOptions

from lakehouse.silver_job import run_silver
from lakehouse.storage import Storage


def main():
    args = getResolvedOptions(sys.argv, ["bucket", "batch", "attempt", "digest"])
    run_silver(Storage(args["bucket"]), args["batch"], args["attempt"], args["digest"])


if __name__ == "__main__":
    main()
