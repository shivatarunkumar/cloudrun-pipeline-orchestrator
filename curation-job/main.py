"""Curation job: check the previous table, then write this run's rows to the curation table."""

import sys

from shared.job import run_job
from shared.transform import bigquery_client, transform

if __name__ == "__main__":
    sys.exit(run_job(lambda ctx: transform(bigquery_client(), ctx)))
