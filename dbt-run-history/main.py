"""Daily copy of dbt Cloud run history into `el_dbt_cloud.runs`.

dbt Cloud keeps runs for 365 days and is the only record of a run that timed out or was cancelled,
so every job's runs are kept here (dse-dbt reads them for the CI run ledger and job history). Each
execution re-pulls the last LOOKBACK_DAYS days and appends them: a run still going at pull time is
read again in its final state the next day, and a missed day fills in on its own. The table holds
repeats by design; dse-dbt's staging model keeps the newest row per run_id.

Each row keeps the run's whole API record in `run_json`, so a field not picked out as a column
today can still be read after dbt Cloud has dropped the run.
"""

import logging
import os
import re
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterator, Optional

import requests
from google.cloud import bigquery
from google.cloud.logging_v2.handlers import StructuredLogHandler

logger = logging.getLogger("dbt_run_history")

DEFAULT_DBT_BASE_URL = "https://kw745.us1.dbt.com/api/v2"
DEFAULT_LOOKBACK_DAYS = 3
TABLE_ID = "runs"

PAGE_SIZE = 100  # the API's maximum
HTTP_TIMEOUT = (10, 60)  # (connect, read) seconds
MAX_ATTEMPTS = 5
# The account starts about 230 runs a day; more pages than this means the API is not honoring `offset`.
MAX_PAGES_PER_DAY = 20
RETRY_STATUS = frozenset({429, 500, 502, 503, 504})

APP_LABEL = "dbt_run_history"

# The job definition is large (every step and setting) and the same on every run, so only the
# fields that say which job ran are kept. The hand-loaded snapshot of the first year has the same shape.
JOB_FIELDS = ("id", "name", "project_id", "environment_id", "job_type")

SCHEMA = [
    bigquery.SchemaField("run_id", "INT64", mode="REQUIRED", description="dbt Cloud run id."),
    bigquery.SchemaField("job_id", "INT64", description="dbt Cloud job (job definition) id."),
    bigquery.SchemaField("project_id", "INT64", description="dbt Cloud project id."),
    bigquery.SchemaField("environment_id", "INT64", description="dbt Cloud environment id."),
    bigquery.SchemaField("status_humanized", "STRING", description="Run status when read: Queued, Starting, Running, Success, Error or Cancelled."),
    bigquery.SchemaField("is_complete", "BOOL", description="True once the run has finished, whatever the outcome."),
    bigquery.SchemaField("created_at", "TIMESTAMP", description="When dbt Cloud created the run."),
    bigquery.SchemaField("finished_at", "TIMESTAMP", description="When the run finished; null while it is still going."),
    bigquery.SchemaField("updated_at", "TIMESTAMP", description="When dbt Cloud last changed the run."),
    bigquery.SchemaField("run_json", "JSON", description="The run's whole API record, with its trigger and a short job record (id, name, project_id, environment_id, job_type)."),
    bigquery.SchemaField("loaded_at", "TIMESTAMP", mode="REQUIRED", description="When this row was loaded. A run appears once per load that read it."),
]

TABLE_DESCRIPTION = (
    "dbt Cloud run history for every job in the account, appended daily by the dot "
    "dbt-run-history Cloud Run job, which re-reads the last few days each time. A run appears "
    "once per load that read it; use the newest loaded_at per run_id."
)


class DbtApiError(RuntimeError):
    pass


def dbt_api_base() -> str:
    """The dbt Cloud API v2 base URL, without a trailing slash."""
    base = (os.environ.get("DBT_BASE_URL") or DEFAULT_DBT_BASE_URL).rstrip("/")
    return base if base.endswith("/api/v2") else f"{base}/api/v2"


def get_page(
    session: requests.Session,
    url: str,
    params: dict[str, Any],
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """GETs one page, retrying rate limits, server errors and dropped connections."""
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            resp = session.get(url, params=params, timeout=HTTP_TIMEOUT)
        except (requests.ConnectionError, requests.Timeout) as exc:
            error = f"{type(exc).__name__}: {exc}"
        else:
            if resp.status_code not in RETRY_STATUS:
                if not resp.ok:
                    raise DbtApiError(f"dbt Cloud returned {resp.status_code} for offset {params.get('offset')}: {resp.text[:300]}")
                return resp.json()
            error = f"HTTP {resp.status_code}"
        if attempt < MAX_ATTEMPTS:
            logger.warning(f"Retrying offset {params.get('offset')} after {error} (attempt {attempt})")
            sleep(5 * attempt)
    raise DbtApiError(f"gave up on offset {params.get('offset')} after {MAX_ATTEMPTS} attempts: {error}")


def parse_time(value: Optional[str]) -> Optional[datetime]:
    """dbt Cloud writes `2026-12-07 20:59:01.123456+00:00`; null stays null."""
    if not value:
        return None
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def fetch_runs_since(
    session: requests.Session,
    account_id: str,
    since: datetime,
    sleep: Callable[[float], None] = time.sleep,
    max_pages: int = 3 * MAX_PAGES_PER_DAY,
) -> list[dict[str, Any]]:
    """Every run created at or after `since`, newest first, each once.

    Pages by descending id, so a run created during the read pushes older runs to a later page
    (read twice, dropped by id) rather than skipping any. Stops at the first page that reaches back
    past `since`. A full page with no new run, or reaching `max_pages`, means the API is not
    paging, and fails the read rather than loop or write part of it.
    """
    url = f"{dbt_api_base()}/accounts/{account_id}/runs/"
    runs: dict[int, dict[str, Any]] = {}
    offset = 0
    for _ in range(max_pages):
        params = {
            "order_by": "-id",
            "limit": PAGE_SIZE,
            "offset": offset,
            "include_related": '["trigger","job"]',
        }
        page = get_page(session, url, params, sleep).get("data") or []
        before = len(runs)
        reached_since = False
        for run in page:
            created = parse_time(run.get("created_at"))
            if created is None:
                logger.warning(f"Skipping run {run.get('id')}: it has no created_at")
                continue
            if created < since:
                reached_since = True
                continue
            runs.setdefault(run["id"], run)
        if not page or reached_since or len(page) < PAGE_SIZE:
            return list(runs.values())
        if len(runs) == before:
            raise DbtApiError(f"page at offset {offset} added no new runs; the API is not paging")
        offset += PAGE_SIZE
    raise DbtApiError(f"read {max_pages} pages without reaching {since.isoformat()}; the API is not paging")


def to_row(run: dict[str, Any], loaded_at: datetime) -> dict[str, Any]:
    record = dict(run)
    job = record.get("job") or {}
    record["job"] = {key: job.get(key) for key in JOB_FIELDS}

    def iso(field: str) -> Optional[str]:
        parsed = parse_time(record.get(field))
        return parsed.isoformat() if parsed else None

    return {
        "run_id": record["id"],
        "job_id": record.get("job_definition_id"),
        "project_id": record.get("project_id"),
        "environment_id": record.get("environment_id"),
        "status_humanized": record.get("status_humanized"),
        "is_complete": record.get("is_complete"),
        "created_at": iso("created_at"),
        "finished_at": iso("finished_at"),
        "updated_at": iso("updated_at"),
        "run_json": record,
        "loaded_at": loaded_at.isoformat(),
    }


def label_value(value: str) -> str:
    """BigQuery label values: lowercase letters, digits, `_` and `-`, at most 63 characters."""
    return re.sub(r"[^a-z0-9_-]", "_", value.lower())[:63]


def job_labels(gcp_project: str, session_id: str) -> dict[str, str]:
    """The team's BigQuery job label contract (`app`, `<app>_env`, `<app>_session_id`)."""
    env = gcp_project.rsplit("-", 1)[-1] if gcp_project else "dev"
    return {
        "app": APP_LABEL,
        f"{APP_LABEL}_env": label_value(env if env in ("prod", "stage") else "dev"),
        f"{APP_LABEL}_session_id": label_value(session_id),
    }


def ensure_table(bq: bigquery.Client, table_ref: str) -> None:
    table = bigquery.Table(table_ref, schema=SCHEMA)
    table.description = TABLE_DESCRIPTION
    table.time_partitioning = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="loaded_at")
    table.clustering_fields = ["job_id"]
    bq.create_table(table, exists_ok=True)


def load_rows(bq: bigquery.Client, table_ref: str, rows: list[dict[str, Any]], labels: dict[str, str]) -> None:
    job_config = bigquery.LoadJobConfig(
        schema=SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
        labels=labels,
    )
    bq.load_table_from_json(rows, table_ref, job_config=job_config).result()


def run(
    session: requests.Session,
    bq: bigquery.Client,
    account_id: str,
    table_ref: str,
    lookback_days: int,
    labels: dict[str, str],
    now: datetime,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Reads and appends the last `lookback_days` of runs. Returns the number of rows written."""
    since = now - timedelta(days=lookback_days)
    runs = fetch_runs_since(session, account_id, since, sleep, max_pages=lookback_days * MAX_PAGES_PER_DAY)
    if not runs:
        # The account runs hundreds of jobs a day; none at all means the token or API is wrong.
        raise DbtApiError(f"dbt Cloud returned no runs since {since.isoformat()}")
    rows = [to_row(item, now) for item in runs]
    ensure_table(bq, table_ref)
    load_rows(bq, table_ref, rows, labels)
    return len(rows)


def setup_logging() -> None:
    """JSON lines with a `severity` field, which Cloud Run turns into log severity for Datadog."""
    logger.handlers = [StructuredLogHandler(stream=sys.stdout)]
    logger.setLevel(logging.INFO)
    logger.propagate = False


def main() -> int:
    setup_logging()
    try:
        token = os.environ["DBT_TOKEN"].strip("\ufeff").strip()
        account_id = os.environ["DBT_ACCOUNT_ID"]
        table_ref = f"{os.environ['BIGQUERY_PROJECT_NAME']}.{os.environ['BIGQUERY_DATASET_NAME']}.{TABLE_ID}"
        lookback_days = int(os.environ.get("LOOKBACK_DAYS") or DEFAULT_LOOKBACK_DAYS)
        gcp_project = os.environ.get("GOOGLE_CLOUD_PROJECT", "")
        session_id = os.environ.get("CLOUD_RUN_EXECUTION") or uuid.uuid4().hex
        session = requests.Session()
        session.headers.update({"Authorization": f"Token {token}", "Accept": "application/json"})
        bq = bigquery.Client(project=gcp_project or None)
        now = datetime.now(timezone.utc)
        written = run(session, bq, account_id, table_ref, lookback_days, job_labels(gcp_project, session_id), now)
        logger.info(
            f"Appended {written} runs from the last {lookback_days} days to {table_ref}",
            extra={"json_fields": {"rows": written, "lookback_days": lookback_days, "table": table_ref}},
        )
        return 0
    except Exception:
        logger.exception("dbt-run-history failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
