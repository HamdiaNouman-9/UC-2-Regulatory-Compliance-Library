"""CHG-038: the installation's sync scope, set from the application.

The application writes config/sync_scope.yml through PUT /sync/scope; the
scheduler process re-reads it when it changes and leaves the jobs of regulators
out of scope unscheduled. No database: the route tests run the router on a small
app with a stub registry, and the record lives in a temporary folder.
"""
import os
import sys

import pytest
import yaml
from fastapi import FastAPI
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scheduler import scope  # noqa: E402

REGISTRY = {
    "CBE": {"job": "monitor_cbe", "display": "Central Bank of Egypt (CBE)", "status": "active"},
    "SAMA": {"job": "monitor_sama", "display": "Saudi Arabian Monetary Authority (SAMA)", "status": "active"},
    "MOH": {"job": "monitor_cheap_probes", "display": "Ministry of Health (MOH)", "status": "active"},
    "ZATCA": {"job": "monitor_cheap_probes", "display": "Zakat, Tax and Customs Authority (ZATCA)", "status": "active"},
    "CBB": {"job": "monitor_cbb", "display": "Central Bank of Bahrain", "status": "active"},
}

JOBS = {
    "monitor_cbe": {"enabled": True, "trigger": "cron", "schedule": {"hour": 7, "minute": 0}, "source": "config"},
    "monitor_sama": {"enabled": True, "trigger": "cron", "schedule": {"hour": 3, "minute": 15}, "source": "app"},
    "monitor_cheap_probes": {"enabled": True, "trigger": "cron", "schedule": {"hour": 1, "minute": 0}, "source": "config"},
    "staleness_check": {"enabled": True, "trigger": "cron", "schedule": {"hour": 6, "minute": 0}, "source": "config"},
}


def _resolve(raw):
    v = (raw or "").strip()
    if v.upper() in REGISTRY:
        return v.upper()
    for k, e in REGISTRY.items():
        if e["display"].casefold() == v.casefold():
            return k
    return None


@pytest.fixture
def rec(tmp_path, monkeypatch):
    path = str(tmp_path / "sync_scope.yml")
    monkeypatch.setenv("SYNC_SCOPE_PATH", path)
    return path


# ---- validation ----------------------------------------------------------------

def test_names_are_stripped_and_deduplicated_case_insensitively():
    assert scope.validate("Egypt", [" CBE ", "cbe", "FRA"]) == ["CBE", "FRA"]


@pytest.mark.parametrize("country,regs", [
    ("Egypt", []), ("Egypt", [""]), ("Egypt", ["  "]), ("Egypt", [7]), ("", ["CBE"]), ("x" * 201, ["CBE"]),
    ("Egypt", ["y" * 201]), ("Egypt", [f"r{i}" for i in range(201)]),
])
def test_unusable_values_are_refused(country, regs):
    with pytest.raises(ValueError):
        scope.validate(country, regs)


def test_country_may_be_null():
    assert scope.validate(None, ["CBE"]) == ["CBE"]


# ---- which jobs fall out of scope ---------------------------------------------

def test_jobs_of_regulators_left_out_are_listed():
    assert scope.jobs_out_of_scope(["CBE"], REGISTRY) == ["monitor_cbb", "monitor_cheap_probes", "monitor_sama"]


def test_a_shared_job_stays_while_any_of_its_regulators_is_in_scope():
    assert scope.jobs_out_of_scope(["cbe", "moh"], REGISTRY) == ["monitor_cbb", "monitor_sama"]


def test_everything_in_scope_lists_nothing():
    assert scope.jobs_out_of_scope(REGISTRY.keys(), REGISTRY) == []


# ---- the record on disk --------------------------------------------------------

def test_no_file_reads_as_no_scope(rec):
    assert scope.read() == {} and scope.mtime() is None


def test_set_scope_writes_and_reads_back(rec):
    out = scope.set_scope("Egypt", ["Central Bank of Egypt (CBE)"], ["CBE"], ["monitor_sama"], "Officer")
    assert out["country"] == "Egypt" and out["keys"] == ["CBE"] and out["jobs_out_of_scope"] == ["monitor_sama"]
    assert out["set_by"] == "Officer" and out["set_at"].endswith("+00:00")
    assert scope.read() == out
    assert yaml.safe_load(open(rec, encoding="utf-8"))["regulators"] == ["Central Bank of Egypt (CBE)"]
    assert scope.mtime() is not None


def test_clear_removes_the_record(rec):
    scope.set_scope(None, ["CBE"], ["CBE"], [], "x")
    assert scope.clear() is True and scope.read() == {} and scope.clear() is False


def test_a_broken_file_reads_as_no_scope(rec):
    with open(rec, "w", encoding="utf-8") as f:
        f.write("regulators: [unclosed")
    assert scope.read() == {}


# ---- applied to the scheduler's jobs ------------------------------------------

def test_apply_disables_the_jobs_out_of_scope_and_marks_them():
    out = scope.apply(JOBS, {"jobs_out_of_scope": ["monitor_sama", "monitor_cheap_probes", "monitor_nope"]})
    assert out["monitor_sama"]["enabled"] is False and out["monitor_sama"]["source"] == "scope"
    assert out["monitor_cheap_probes"]["enabled"] is False
    assert out["monitor_cbe"] == JOBS["monitor_cbe"] and out["staleness_check"] == JOBS["staleness_check"]
    assert "monitor_nope" not in out


def test_apply_without_a_record_changes_nothing():
    assert scope.apply(JOBS, {}) == JOBS and scope.apply(JOBS, None) == JOBS
    assert scope.apply(JOBS, {}) is not JOBS


# ---- the routes -----------------------------------------------------------------

@pytest.fixture
def client(rec, monkeypatch):
    from apis import run_results_api
    monkeypatch.setattr(run_results_api, "_registry", lambda: (REGISTRY, _resolve))
    app = FastAPI()
    app.include_router(run_results_api.router)
    return TestClient(app)


def test_get_without_a_record_says_everything_is_followed(client):
    r = client.get("/sync/scope")
    assert r.status_code == 200
    body = r.json()
    assert body["set"] is False and body["regulators"] == [] and body["jobs_out_of_scope"] == []


def test_put_resolves_names_and_lists_the_jobs_left_out(client, rec):
    r = client.put("/sync/scope", json={"country": "Egypt", "regulators": ["Central Bank of Egypt (CBE)", "moh", "Unknown Body"]},
                   headers={"X-User-Name": "Compliance Officer"})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["set"] is True and body["country"] == "Egypt"
    assert body["regulators"] == ["Central Bank of Egypt (CBE)", "moh", "Unknown Body"]
    assert body["keys"] == ["CBE", "MOH"]
    assert body["jobs_out_of_scope"] == ["monitor_cbb", "monitor_sama"]
    assert body["set_by"] == "Compliance Officer"
    assert client.get("/sync/scope").json()["jobs_out_of_scope"] == ["monitor_cbb", "monitor_sama"]


def test_put_without_identity_headers_records_unknown(client):
    r = client.put("/sync/scope", json={"regulators": ["CBE"]})
    assert r.status_code == 200 and r.json()["set_by"] == "unknown" and r.json()["country"] is None


@pytest.mark.parametrize("body", [{"regulators": []}, {"regulators": [""]}, {"country": "", "regulators": ["CBE"]}, {}])
def test_put_refuses_an_unusable_body(client, body):
    assert client.put("/sync/scope", json=body).status_code == 422


def test_delete_clears_and_reports_it(client):
    client.put("/sync/scope", json={"regulators": ["CBE"]})
    r = client.delete("/sync/scope")
    assert r.status_code == 200 and r.json()["cleared"] is True and r.json()["set"] is False
    assert client.delete("/sync/scope").json()["cleared"] is False
