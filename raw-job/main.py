"""Raw job: load one CSV from GCS into its raw table, unchanged, as strings."""

import csv
import sys
import uuid
from datetime import timedelta

from google.cloud import bigquery, storage

from shared.job import JobContext, JobError, run_job
from shared.log import log
from shared.messages import utcnow
from shared.transform import bigquery_client, replace_run_rows

METADATA = {"run_id", "source_file", "ingested_at"}
HEADER_BYTES = 64 * 1024


def current_blob(gcs, ctx: JobContext):
    """The source object, provided it is still the version this run was created for."""
    bucket, _, name = ctx.source_file.removeprefix("gs://").partition("/")
    blob = gcs.bucket(bucket).get_blob(name)
    if blob is None:
        raise JobError("source file no longer exists")
    if str(blob.generation) != ctx.source_generation:
        raise JobError("source file was replaced; the new version has its own run")
    return blob


def check_header(blob, expected: list[str]) -> None:
    if not blob.size:
        raise JobError("file is empty")
    start = blob.download_as_bytes(start=0, end=HEADER_BYTES - 1)
    lines = start.decode("utf-8-sig", errors="replace").splitlines()
    header = [c.strip() for c in next(csv.reader(lines[:1]), [])]
    if header != expected:
        raise JobError(f"unexpected header: expected {expected}, got {header}")


def load(ctx: JobContext, bq=None, gcs=None) -> int:
    bq = bq or bigquery_client()
    gcs = gcs or storage.Client()

    schema = [f for f in bq.get_table(ctx.target_table).schema if f.name not in METADATA]
    columns = [f.name for f in schema]
    blob = current_blob(gcs, ctx)
    check_header(blob, columns)
    log("INFO", "file_checked", f"File is valid: {blob.size} bytes, {len(columns)} columns",
        size_bytes=blob.size, generation=ctx.source_generation)

    temp = bigquery.Table(f"{ctx.target_table}_tmp_{uuid.uuid4().hex}", schema=schema)
    temp.expires = utcnow() + timedelta(hours=2)  # cleaned up even if this job dies
    bq.create_table(temp)
    try:
        job = bq.load_table_from_uri(
            ctx.source_file, temp.reference,
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.CSV,
                schema=schema,
                skip_leading_rows=1,
                allow_quoted_newlines=True,
            ),
        )
        job.result()
        log("INFO", "file_loaded", f"Loaded {job.output_rows} rows into a temporary table",
            rows_loaded=job.output_rows, bigquery_job_id=job.job_id)
        if not job.output_rows:
            raise JobError("file has a header but no data rows")
        current_blob(gcs, ctx)  # not replaced while it was loading

        names = ", ".join(f"`{c}`" for c in columns)
        temp_id = f"{temp.project}.{temp.dataset_id}.{temp.table_id}"
        return replace_run_rows(bq, ctx, f"""
            INSERT INTO `{ctx.target_table}` ({names}, run_id, source_file, ingested_at)
            SELECT {names}, @run_id, @source_file, CURRENT_TIMESTAMP()
            FROM `{temp_id}`""")
    finally:
        bq.delete_table(temp, not_found_ok=True)


if __name__ == "__main__":
    sys.exit(run_job(load))
