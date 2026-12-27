"""Offline schema validation and synthetic Dagster responses."""

import json

import httpx
import pytest

from urbanpulse_311 import dagster_monitoring as monitoring


def test_graphql_schema():
    from dagster_graphql.schema import create_schema
    from graphql import parse, validate

    schema = create_schema().graphql_schema
    for document in (monitoring.HEALTH_QUERY, monitoring.RECENT_QUERY, monitoring.FAILURE_QUERY,
                     monitoring.EXCEPTION_QUERY):
        assert not validate(schema, parse(document))


@pytest.fixture
def service(monkeypatch):
    calls = []
    data = {"recent": {"results": []}, "ingestion": {"results": []}}

    def post(client, url, *, json):
        assert json["query"] == monitoring.RECENT_QUERY
        calls.append(json["variables"])
        return httpx.Response(200, request=httpx.Request("POST", url), json={"data": data})

    monkeypatch.setattr(httpx.Client, "post", post)
    return data, calls


def test_project_scope(service):
    data, calls = service
    record = dict(runId="one", status="SUCCESS", creationTime=100, startTime=110,
                  endTime=112.5, private="secret")
    data["recent"]["results"] = [
        dict(record, jobName="other"),
        dict(record, jobName="nyc311_incremental_job"),
        dict(record, jobName="__ASSET_JOB", status="STARTED", endTime=None,
             assetSelection=[{"path": [monitoring.SILVER]}]),
        dict(record, jobName="__ASSET_JOB", assetSelection=[{"path": ["other"]}]),
    ]
    data["ingestion"]["results"] = [{"endTime": 3600}]
    result = monitoring.read_recent_runs(10)
    assert calls == [{"limit": 50, "filter": None}]
    assert [row["duration_seconds"] for row in result["runs"]] == [2.5, None]
    assert result["runs"][1]["job_name"] == "asset_selection"
    assert result["latest_successful_incremental_end_utc"] == "1970-01-01T01:00:00+00:00"
    assert "secret" not in json.dumps(result)


def test_filtered_and_empty(service):
    data, calls = service
    name = "nyc311_incremental_job"
    result = monitoring.read_recent_runs(3, name)
    assert result["runs"] == [] and result["latest_successful_incremental_end_utc"] is None
    assert calls == [{"limit": 3, "filter": {"pipelineName": name}}]
    data["recent"] = {"message": "private"}
    assert "error" in monitoring.read_recent_runs(3)


@pytest.mark.parametrize("limit,job", [(0, None), (51, None), (True, None), (1, "unrelated")])
def test_invalid_arguments(service, limit, job):
    assert "error" in monitoring.read_recent_runs(limit, job)
    assert not service[1]


def test_unavailable(monkeypatch):
    def offline(*args, **kwargs):
        raise httpx.ConnectError("private")

    monkeypatch.setattr(httpx.Client, "post", offline)
    response = monitoring.read_recent_runs(5)
    assert "error" in response and "private" not in str(response) and "runs" not in response


RUN = "11111111-2222-4333-8444-555555555555"


@pytest.fixture
def failures(monkeypatch):
    now = monitoring.datetime.now(monitoring.UTC).timestamp()
    records = [dict(runId=RUN, jobName="nyc311_incremental_job", status="FAILURE",
                    creationTime=now-900000, startTime=now-100, endTime=now-10,
                    assetSelection=[{"path": [monitoring.SILVER]}],
                    stepStats=[dict(stepKey=monitoring.BRONZE, status="FAILURE"),
                               dict(stepKey=monitoring.SILVER, status="SKIPPED"),
                               dict(stepKey="private", status="FAILURE")])]
    calls = []

    def query(document, variables, *, strict):
        if document == monitoring.EXCEPTION_QUERY:
            calls.append(variables)
            return {"logsForRun": {"events": [], "hasMore": False}}
        assert strict and document == monitoring.FAILURE_QUERY
        assert variables["filter"]["statuses"] == ["FAILURE"]
        calls.append(variables)
        return {"failures": {"results": records}}

    monkeypatch.setattr(monitoring, "query", query)
    return records, calls


def test_failure_window(failures):
    records, calls = failures
    record = records[0]
    records.extend([dict(record, jobName="other"), dict(record, endTime=1),
                    dict(record, endTime=None), dict(record, endTime=record["endTime"]+5)])
    result = monitoring.read_failed_runs(1, 1)
    assert result["missing_end_times"] == 1 and result["more_matches"]
    assert len(result["runs"]) == 1 and result["runs"][0]["duration_seconds"] == 95
    assert calls[0]["filter"]["updatedAfter"] > record["creationTime"]
    assert not calls[0]["details"]
    records[:] = [dict(record, jobName="other")] * 101
    result = monitoring.read_failed_runs()
    assert result["scan_truncated"] and not result["runs"]


def test_failure_evidence(failures):
    records, calls = failures
    result = monitoring.read_failure_details(RUN)
    assert calls[0]["filter"]["runIds"] == [RUN] and calls[0]["details"]
    assert result["selected_assets"] == [monitoring.SILVER]
    assert result["failed_steps"] == [monitoring.BRONZE]
    assert result["unrecognized_failed_steps"] == 1 and "private" not in json.dumps(result)
    assert "ledger" in result["suggested_checks"][0]
    records[0]["stepStats"] = []
    result = monitoring.read_failure_details(RUN)
    assert not result["failed_steps"] and "Unknown" in result["root_cause"]


@pytest.mark.parametrize("change", [dict(jobName="other"), dict(status="SUCCESS"),
                                    dict(runId="wrong"), dict(jobName="__ASSET_JOB", assetSelection=[])])
def test_reject_unverified_failure(failures, change):
    failures[0][0].update(change)
    assert "error" in monitoring.read_failure_details(RUN)
    assert len(failures[1]) == 1


def test_invalid_failure_input(failures):
    assert "error" in monitoring.read_failed_runs(0)
    assert "error" in monitoring.read_failed_runs(91)
    assert "error" in monitoring.read_failed_runs(7, 51)
    assert "error" in monitoring.read_failure_details("invalid")
    assert not failures[1]


def test_freshness_order_and_threshold(monkeypatch):
    now = monitoring.datetime.now(monitoring.UTC)
    hours = monitoring.timedelta
    gold = monitoring.GOLD
    health = dict(read_at=now, ingestion=now, published=now-hours(hours=1), action="recovered",
                  analytics=now, materials={
                      monitoring.SILVER: now-hours(hours=2), gold[0]: now-hours(hours=48),
                      gold[1]: now-hours(hours=48, seconds=1), gold[2]: now,
                      gold[3]: now+hours(hours=1)})
    monkeypatch.setattr(monitoring, "load_health", lambda *, strict: health)
    report = monitoring.read_asset_freshness()
    assert report["silver"]["predates_bronze_publication_or_recovery"] is True
    assert report["bronze"]["action"] == "recovered"
    models = report["gold"]["models"]
    assert models[gold[0]]["status"] == "fresh" and models[gold[0]]["predates_silver"] is True
    assert models[gold[1]]["status"] == "stale"
    assert models[gold[2]]["predates_silver"] is False
    assert models[gold[3]]["status"] == "future_timestamp" and models[gold[3]]["predates_silver"] is None
    assert models[gold[4]]["status"] == "unavailable" and models[gold[4]]["age_hours"] is None
    for layer in ("gold", "silver", "bronze"):
        assert set(monitoring.read_asset_freshness(layer)) & {"gold", "silver", "bronze"} == {layer}


def test_freshness_skips_and_missing(monkeypatch):
    events = [{"timestamp": "1000000", "metadataEntries": [{"label": "status", "text": "skipped"}]}]
    def query(document, *, strict):
        assert strict and document == monitoring.HEALTH_QUERY
        return {"ingestion": {"results": [{"endTime": 1000}]},
                "bronze": {"assetMaterializations": events}}

    monkeypatch.setattr(monitoring, "query", query)
    result = monitoring.read_asset_freshness()
    assert result["bronze"]["last_success_including_skips"]["timestamp_utc"]
    assert result["bronze"]["last_publication_or_recovery"]["status"] == "unavailable"
    assert result["silver"]["predates_bronze_publication_or_recovery"] is None
    events.append({"timestamp": "900000", "metadataEntries": [{"label": "status", "text": "published"}]})
    bronze = monitoring.read_asset_freshness("bronze")["bronze"]
    assert bronze["last_publication_or_recovery"]["timestamp_utc"] == "1970-01-01T00:15:00+00:00"


def test_freshness_unavailable(monkeypatch):
    def offline(*args, **kwargs):
        raise httpx.ConnectError("private")
    monkeypatch.setattr(httpx.Client, "post", offline)
    result = monitoring.read_asset_freshness()
    assert "error" in result and "private" not in str(result)
    assert "Choose" in monitoring.read_asset_freshness("other")["error"]


def test_failure_outage(monkeypatch):
    def offline(*args, **kwargs):
        raise httpx.ConnectError("private")
    monkeypatch.setattr(httpx.Client, "post", offline)
    for result in (monitoring.read_failed_runs(), monitoring.read_failure_details(RUN)):
        assert "error" in result and "private" not in str(result)


@pytest.mark.parametrize("text,category", [
    ("Set floor_utc or NYC311_INCREMENTAL_FLOOR_UTC before the first scan.", "CONFIGURATION_ERROR"),
    ("Socrata HTTP 429 after 3 attempts", "RATE_LIMIT"),
    ("Socrata ReadTimeout after 3 attempts", "API_TIMEOUT"),
    ("Could not set lock on file", "DATABASE_LOCK"),
    ("Missing required column: private", "SCHEMA_DRIFT"),
    ("SilverConflict", "DATA_QUALITY"),
    ("some unrecognized problem", "UNKNOWN"),
])
def test_exception_signatures(text, category):
    result = monitoring.classify_exception({"className": "private", "message": text + " C:/private/token"})
    assert result["failure_category"] == category
    assert "private" not in json.dumps(result)


def test_evidence_pagination_and_redaction(failures, monkeypatch):
    original = monitoring.query
    def query(document, variables, *, strict):
        if document != monitoring.EXCEPTION_QUERY:
            return original(document, variables, strict=strict)
        assert strict and variables["id"] == RUN
        if variables["cursor"] is None:
            return {"logsForRun": {"events": [{}], "cursor": "next", "hasMore": True}}
        assert variables["cursor"] == "next"
        cause = {"className": "Failure", "message": "Socrata HTTP 429 private-token"}
        error = {"message": "private wrapper", "cause": cause}
        events = [{"stepKey": "private", "error": error}, {"stepKey": monitoring.BRONZE, "error": error}]
        return {"logsForRun": {"events": events, "hasMore": False}}

    monkeypatch.setattr(monitoring, "query", query)
    result = monitoring.read_failure_details(RUN)
    assert result["exception_scan"] == "complete" and len(result["diagnostics"]) == 1
    assert result["diagnostics"][0]["failure_category"] == "RATE_LIMIT"
    assert result["diagnostics"][0]["exception_type"] == "Failure"
    assert "private" not in json.dumps(result)


@pytest.mark.parametrize("expected", ["incomplete_scan", "unavailable"])
def test_incomplete_evidence_keeps_step_results(failures, monkeypatch, expected):
    original = monitoring.query
    def query(document, variables, *, strict):
        if document != monitoring.EXCEPTION_QUERY:
            return original(document, variables, strict=strict)
        if expected == "unavailable":
            raise httpx.ConnectError("private")
        return {"logsForRun": {"events": [], "cursor": "same", "hasMore": True}}

    monkeypatch.setattr(monitoring, "query", query)
    result = monitoring.read_failure_details(RUN)
    assert result["exception_scan"] == expected and result["diagnostics"] == []
    assert result["failed_steps"] == [monitoring.BRONZE]
