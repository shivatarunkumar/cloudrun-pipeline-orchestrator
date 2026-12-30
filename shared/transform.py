"""Table-to-table step used by staging and curation: check the source, then replace this run's rows.

SQL lives in <job>/sql/<pipeline_id>.sql and <pipeline_id>_checks.sql. To move to dbt,
replace this module; the job wrapper and the orchestrator do not change.
"""

import os
from pathlib import Path

from shared.job import JobContext, JobError
from shared.log import log


def bigquery_client():
    from google.cloud import bigquery

    return bigquery.Client(project=os.environ["PROJECT_ID"], location=os.environ["BQ_LOCATION"])


def run_id_config(ctx: JobContext):
    from google.cloud import bigquery

    return bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("run_id", "STRING", ctx.run_id),
        bigquery.ScalarQueryParameter("source_file", "STRING", ctx.source_file),
    ])


def replace_run_rows(client, ctx: JobContext, insert_sql: str) -> int:
    """Delete and insert this run's rows in one transaction, so a repeat gives the same result."""
    done = client.query_and_wait(
        f"BEGIN TRANSACTION;\n"
        f"DELETE FROM `{ctx.target_table}` WHERE run_id = @run_id;\n"
        f"{insert_sql.strip().rstrip(';')};\n"
        f"COMMIT TRANSACTION;",
        job_config=run_id_config(ctx),
    )
    rows = client.query_and_wait(
        f"SELECT COUNT(*) AS n FROM `{ctx.target_table}` WHERE run_id = @run_id",
        job_config=run_id_config(ctx),
    )
    count = next(iter(rows)).n
    log("INFO", "rows_committed", f"Committed {count} rows to {ctx.target_table}",
        target_table=ctx.target_table, rows_written=count,
        bigquery_job_id=getattr(done, "job_id", None))
    return count


def transform(client, ctx: JobContext, sql_dir: Path = Path("sql")) -> int:
    def read(name: str) -> str:
        sql = (sql_dir / name).read_text()
        return (sql.replace("{{source_table}}", ctx.source_table)
                   .replace("{{target_table}}", ctx.target_table))

    result = client.query_and_wait(read(f"{ctx.pipeline_id}_checks.sql"),
                                   job_config=run_id_config(ctx))
    checks = {row.rule: row.failures for row in result}
    broken = [f"{rule} ({failures})" for rule, failures in checks.items() if failures]
    log("WARNING" if broken else "INFO", "data_checks",
        f"{len(checks) - len(broken)} of {len(checks)} data checks passed on {ctx.source_table}",
        source_table=ctx.source_table, checks=checks,
        bigquery_job_id=getattr(result, "job_id", None))
    if broken:
        raise JobError("data checks failed: " + ", ".join(sorted(broken)))
    return replace_run_rows(client, ctx, read(f"{ctx.pipeline_id}.sql"))
