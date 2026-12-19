from datetime import datetime, timedelta, timezone

import pytest
import requests
from google.cloud import bigquery

import main

NOW = datetime(2026, 12, 8, 5, 30, tzinfo=timezone.utc)
TABLE = "elt-project.el_dbt_cloud.runs"
LABELS = {"app": "dbt_run_history"}


@pytest.fixture(autouse=True)
def dbt_base_url(monkeypatch):
    monkeypatch.setenv("DBT_BASE_URL", "https://dbt.example.com")


def api_time(dt):
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f+00:00")


def make_run(run_id, hours_ago, **extra):
    created = NOW - timedelta(hours=hours_ago)
    run = {
        "id": run_id,
        "job_definition_id": 103,
        "project_id": 101,
        "environment_id": 102,
        "status_humanized": "Success",
        "is_complete": True,
        "created_at": api_time(created),
        "finished_at": api_time(created + timedelta(minutes=5)),
        "updated_at": api_time(created + timedelta(minutes=5)),
        "trigger": {"id": run_id * 10, "cause": "Kicked off from GitHub"},
        "job": {"id": 103, "name": "Slim CI", "project_id": 101, "environment_id": 102,
                "job_type": "ci", "execute_steps": ["dbt build"], "settings": {"threads": 8}},
    }
    run.update(extra)
    return run


class FakeResponse:
    def __init__(self, status_code, payload=None):
        self.status_code = status_code
        self.payload = payload or {}
        self.text = str(payload)

    @property
    def ok(self):
        return self.status_code < 400

    def json(self):
        return self.payload


class FakeSession:
    """Serves `runs` newest first by offset; `script` gives responses or exceptions to return first."""

    def __init__(self, runs, script=None, inserted_after_first_page=None):
        self.runs = sorted(runs, key=lambda r: -r["id"])
        self.script = list(script or [])
        self.inserted = inserted_after_first_page
        self.calls = []
        self.headers = {}

    def get(self, url, params=None, timeout=None):
        self.calls.append(dict(params))
        if self.script:
            item = self.script.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        if self.inserted and len(self.calls) == 2:
            self.runs = sorted(self.runs + self.inserted, key=lambda r: -r["id"])
        offset, limit = params["offset"], params["limit"]
        return FakeResponse(200, {"data": self.runs[offset:offset + limit]})


class FakeLoadJob:
    def result(self):
        return None


class FakeBigQuery:
    def __init__(self):
        self.created = []
        self.loads = []

    def create_table(self, table, exists_ok=False):
        self.created.append((table, exists_ok))

    def load_table_from_json(self, rows, destination, job_config=None):
        self.loads.append((rows, destination, job_config))
        return FakeLoadJob()


def no_sleep(_seconds):
    return None


def test_reads_back_to_lookback_and_stops():
    runs = [make_run(i, hours_ago=(400 - i) / 2) for i in range(1, 400)]  # two runs an hour
    session = FakeSession(runs)
    since = NOW - timedelta(days=3)
    got = main.fetch_runs_since(session, "1", since, no_sleep)
    assert sorted(r["id"] for r in got) == list(range(256, 400))
    assert all(main.parse_time(r["created_at"]) >= since for r in got)
    assert [c["offset"] for c in session.calls] == [0, 100]
    assert session.calls[0]["order_by"] == "-id"
    assert session.calls[0]["include_related"] == '["trigger","job"]'


def test_run_pushed_across_a_page_boundary_is_kept_once():
    runs = [make_run(i, hours_ago=150 - i) for i in range(1, 150)]
    new_run = make_run(150, hours_ago=0)
    session = FakeSession(runs, inserted_after_first_page=[new_run])
    got = main.fetch_runs_since(session, "1", NOW - timedelta(days=30), no_sleep)
    ids = [r["id"] for r in got]
    assert len(ids) == len(set(ids)) == 149


def test_retries_rate_limits_and_dropped_connections():
    runs = [make_run(1, hours_ago=1)]
    session = FakeSession(runs, script=[FakeResponse(429), requests.ConnectionError("reset"), FakeResponse(502)])
    got = main.fetch_runs_since(session, "1", NOW - timedelta(days=3), no_sleep)
    assert [r["id"] for r in got] == [1]
    assert len(session.calls) == 4


def test_gives_up_after_max_attempts():
    session = FakeSession([], script=[FakeResponse(503)] * main.MAX_ATTEMPTS)
    with pytest.raises(main.DbtApiError, match="gave up"):
        main.fetch_runs_since(session, "1", NOW - timedelta(days=3), no_sleep)


def test_client_error_is_not_retried():
    session = FakeSession([], script=[FakeResponse(401, {"status": {"user_message": "bad token"}})])
    with pytest.raises(main.DbtApiError, match="401"):
        main.fetch_runs_since(session, "1", NOW - timedelta(days=3), no_sleep)
    assert len(session.calls) == 1


def test_row_keeps_whole_record_with_short_job():
    run = make_run(7, hours_ago=2, finished_at=None, is_complete=False, status_humanized="Running")
    row = main.to_row(run, NOW)
    assert row["run_id"] == 7
    assert row["job_id"] == 103
    assert row["finished_at"] is None
    assert row["created_at"] == (NOW - timedelta(hours=2)).isoformat()
    assert row["loaded_at"] == NOW.isoformat()
    assert row["run_json"]["job"] == {"id": 103, "name": "Slim CI", "project_id": 101,
                                      "environment_id": 102, "job_type": "ci"}
    assert row["run_json"]["trigger"]["cause"] == "Kicked off from GitHub"
    assert "execute_steps" in run["job"], "the caller's record is not changed"


def test_row_columns_match_schema():
    row = main.to_row(make_run(1, hours_ago=1), NOW)
    assert list(row) == [field.name for field in main.SCHEMA]


def test_run_appends_with_labels():
    bq = FakeBigQuery()
    session = FakeSession([make_run(2, hours_ago=1), make_run(1, hours_ago=100)])
    written = main.run(session, bq, "1", TABLE, 3, LABELS, NOW, no_sleep)
    assert written == 1
    (table, exists_ok), = bq.created
    assert exists_ok and table.time_partitioning.field == "loaded_at"
    (rows, destination, config), = bq.loads
    assert destination == TABLE
    assert [r["run_id"] for r in rows] == [2]
    assert config.write_disposition == bigquery.WriteDisposition.WRITE_APPEND
    assert config.create_disposition == bigquery.CreateDisposition.CREATE_NEVER
    assert config.labels == LABELS


def test_no_runs_fails_without_writing():
    bq = FakeBigQuery()
    with pytest.raises(main.DbtApiError, match="no runs"):
        main.run(FakeSession([]), bq, "1", TABLE, 3, LABELS, NOW, no_sleep)
    assert bq.loads == []


@pytest.mark.parametrize(
    "project, env",
    [("example-orchestration-prod", "prod"), ("example-orchestration-stage", "stage"), ("", "dev"),
     ("example-devs-someone", "dev")],
)
def test_job_labels(project, env):
    labels = main.job_labels(project, "dbt-run-history-AB12C")
    assert labels == {
        "app": "dbt_run_history",
        "dbt_run_history_env": env,
        "dbt_run_history_session_id": "dbt-run-history-ab12c",
    }


def test_main_returns_1_when_env_is_missing(monkeypatch):
    monkeypatch.delenv("DBT_TOKEN", raising=False)
    assert main.main() == 1


class StuckSession(FakeSession):
    """An API that ignores `offset` and serves the first page every time."""

    def get(self, url, params=None, timeout=None):
        self.calls.append(dict(params))
        return FakeResponse(200, {"data": self.runs[:main.PAGE_SIZE]})


def test_api_that_ignores_offset_fails_instead_of_looping():
    runs = [make_run(i, hours_ago=(300 - i) / 100) for i in range(1, 300)]
    session = StuckSession(runs)
    with pytest.raises(main.DbtApiError, match="not paging"):
        main.fetch_runs_since(session, "1", NOW - timedelta(days=3), no_sleep)
    assert len(session.calls) == 2


def test_page_cap_fails_the_read():
    runs = [make_run(i, hours_ago=(1000 - i) / 1000) for i in range(1, 1000)]
    session = FakeSession(runs)
    with pytest.raises(main.DbtApiError, match="3 pages"):
        main.fetch_runs_since(session, "1", NOW - timedelta(days=3), no_sleep, max_pages=3)


def test_run_without_created_at_is_skipped_and_paging_continues():
    runs = [make_run(i, hours_ago=(400 - i) / 2) for i in range(1, 400)]
    runs[-1]["created_at"] = None  # run 399, on the first page
    got = main.fetch_runs_since(FakeSession(runs), "1", NOW - timedelta(days=3), no_sleep)
    assert sorted(r["id"] for r in got) == list(range(256, 399))


def test_timeout_is_retried():
    session = FakeSession([make_run(1, hours_ago=1)], script=[requests.Timeout("slow")])
    got = main.fetch_runs_since(session, "1", NOW - timedelta(days=3), no_sleep)
    assert [r["id"] for r in got] == [1]


@pytest.mark.parametrize("raw_token", ["t", "t\n", "\ufefft \n"])
def test_main_loads_to_the_configured_table(monkeypatch, raw_token):
    bq = FakeBigQuery()
    session = FakeSession([make_run(1, hours_ago=1)])
    for key, value in {
        "DBT_TOKEN": raw_token, "DBT_ACCOUNT_ID": "1", "BIGQUERY_PROJECT_NAME": "elt-project",
        "BIGQUERY_DATASET_NAME": "el_dbt_cloud", "GOOGLE_CLOUD_PROJECT": "example-orchestration-prod",
        "CLOUD_RUN_EXECUTION": "dbt-run-history-x1",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(main.requests, "Session", lambda: session)
    monkeypatch.setattr(main.bigquery, "Client", lambda project=None: bq)
    monkeypatch.setattr(main, "datetime", type("FixedNow", (datetime,), {"now": staticmethod(lambda tz=None: NOW)}))
    assert main.main() == 0
    (rows, destination, config), = bq.loads
    assert destination == TABLE
    assert config.labels["dbt_run_history_env"] == "prod"
    assert config.labels["dbt_run_history_session_id"] == "dbt-run-history-x1"
    assert session.headers["Authorization"] == "Token t"


def test_dbt_base_url_is_required(monkeypatch):
    monkeypatch.delenv("DBT_BASE_URL", raising=False)
    with pytest.raises(KeyError):
        main.dbt_api_base()
