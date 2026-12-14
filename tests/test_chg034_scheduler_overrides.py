"""CHG-034: a job's schedule set from the application.

The shipped config/scheduler.yml is never edited; the application writes
config/scheduler_overrides.yml through PUT /scheduler/jobs/{job}, and the
scheduler process re-reads it when it changes. No database: the route test
runs the router on a small app with a stub in place of the scheduler module,
and the overrides file lives in a temporary folder.
"""
import os
import sys

import pytest
import yaml
from fastapi import FastAPI
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scheduler import overrides  # noqa: E402

BASE = {
    "monitor_sama": {"enabled": True, "trigger": "cron", "schedule": {"hour": 3, "minute": 15}},
    "monitor_cbe": {"enabled": False, "trigger": "cron", "schedule": {"hour": 4, "minute": 0}},
    "full_pipeline": {"enabled": False, "trigger": "cron", "schedule": {"hour": 2, "minute": 0}},
}


@pytest.fixture
def ovr(tmp_path, monkeypatch):
    path = str(tmp_path / "scheduler_overrides.yml")
    monkeypatch.setenv("SCHEDULER_OVERRIDES_PATH", path)
    return path


# ---- the entry for each mode ------------------------------------------------------------

def test_daily_entry():
    assert overrides.entry("daily", 6, 30) == {"enabled": True, "trigger": "cron", "schedule": {"hour": 6, "minute": 30}}


def test_weekly_entry_carries_the_weekday():
    e = overrides.entry("weekly", 2, 0, "fri")
    assert e["schedule"] == {"hour": 2, "minute": 0, "day_of_week": "fri"}


def test_off_entry_only_disables():
    assert overrides.entry("off") == {"enabled": False}


def test_default_is_no_entry():
    assert overrides.entry("default") is None


@pytest.mark.parametrize("mode,hour,minute,weekday", [
    ("hourly", 2, 0, "mon"), ("daily", 24, 0, "mon"), ("daily", -1, 0, "mon"), ("daily", 2, 60, "mon"),
    ("weekly", 2, 0, "monday"), ("weekly", 2, 0, "Mon"), ("daily", True, 0, "mon"),
])
def test_bad_values_are_refused(mode, hour, minute, weekday):
    with pytest.raises(ValueError):
        overrides.entry(mode, hour, minute, weekday)


# ---- the file ---------------------------------------------------------------------------

def test_no_file_reads_as_empty(ovr):
    assert overrides.read() == {}
    assert overrides.mtime() is None


def test_set_job_writes_and_reads_back(ovr):
    overrides.set_job("monitor_sama", "weekly", 1, 5, "sun")
    assert overrides.read() == {"monitor_sama": {"enabled": True, "trigger": "cron",
                                                 "schedule": {"hour": 1, "minute": 5, "day_of_week": "sun"}}}
    assert overrides.mtime() is not None
    with open(ovr, encoding="utf-8") as f:
        assert f.readline().startswith("# Written by the application")


def test_default_removes_the_entry_and_keeps_the_others(ovr):
    overrides.set_job("monitor_sama", "daily", 1, 0)
    overrides.set_job("monitor_cbe", "off")
    overrides.set_job("monitor_sama", "default")
    assert overrides.read() == {"monitor_cbe": {"enabled": False}}


def test_a_broken_file_reads_as_empty(ovr):
    with open(ovr, "w", encoding="utf-8") as f:
        f.write("monitor_sama: [unclosed\n")
    assert overrides.read() == {}


def test_set_job_uses_the_path_in_the_environment(ovr):
    overrides.set_job("monitor_cbe", "off")
    assert os.path.exists(ovr)


# ---- the merge --------------------------------------------------------------------------

def test_merge_without_overrides_marks_every_job_as_config():
    m = overrides.merged(BASE, {})
    assert all(c["source"] == "config" for c in m.values())
    assert m["monitor_sama"]["schedule"] == {"hour": 3, "minute": 15}


def test_merge_replaces_the_schedule_and_marks_the_source():
    m = overrides.merged(BASE, {"monitor_sama": overrides.entry("weekly", 2, 0, "mon")})
    assert m["monitor_sama"]["schedule"] == {"hour": 2, "minute": 0, "day_of_week": "mon"}
    assert m["monitor_sama"]["enabled"] is True
    assert m["monitor_sama"]["source"] == "app"
    assert m["monitor_cbe"]["source"] == "config"


def test_merge_off_keeps_the_shipped_schedule_but_disables():
    m = overrides.merged(BASE, {"monitor_sama": overrides.entry("off")})
    assert m["monitor_sama"]["enabled"] is False
    assert m["monitor_sama"]["schedule"] == {"hour": 3, "minute": 15}


def test_merge_can_enable_a_job_the_config_ships_disabled():
    m = overrides.merged(BASE, {"monitor_cbe": overrides.entry("daily", 5, 0)})
    assert m["monitor_cbe"]["enabled"] is True


def test_merge_ignores_unknown_jobs_and_leaves_the_base_alone():
    m = overrides.merged(BASE, {"monitor_nowhere": overrides.entry("daily")})
    assert "monitor_nowhere" not in m
    assert "source" not in BASE["monitor_sama"]


# ---- the scheduler process: register and reload ------------------------------------------

def test_register_and_reload_follow_the_overrides(ovr, monkeypatch):
    from apscheduler.schedulers.background import BackgroundScheduler
    from scheduler import scheduler as sched

    monkeypatch.setattr(sched, "JOB_MAPPING", {"monitor_sama": lambda: None, "monitor_cbe": lambda: None})
    monkeypatch.setattr(sched, "load_scheduler_config", lambda: {"jobs": overrides.merged(BASE, overrides.read())})
    s = BackgroundScheduler(timezone="Asia/Karachi")
    assert sched.register_jobs(s, sched.load_scheduler_config()["jobs"]) == 1
    assert [j.id for j in s.get_jobs()] == ["monitor_sama_job"]

    overrides.set_job("monitor_cbe", "weekly", 7, 0, "tue")
    overrides.set_job("monitor_sama", "off")
    assert sched.reload_jobs(s) == 1
    (job,) = s.get_jobs()
    assert job.id == "monitor_cbe_job"
    assert str(job.trigger.fields[job.trigger.FIELD_NAMES.index("day_of_week")]) == "tue"


# ---- the route --------------------------------------------------------------------------

class _Sched:
    TIMEZONE = "Asia/Karachi"
    EXECUTION_MODE = "API"
    JOB_MAPPING = {"monitor_sama": lambda: None, "monitor_cbe": lambda: None}

    @staticmethod
    def load_scheduler_config():
        return {"jobs": overrides.merged(BASE, overrides.read())}


@pytest.fixture
def client(ovr, monkeypatch):
    from apis import run_results_api
    monkeypatch.setattr(run_results_api, "_sched", lambda: _Sched)
    app = FastAPI()
    app.include_router(run_results_api.router)
    return TestClient(app)


def test_put_daily_writes_the_override_and_reports_the_job(client, ovr):
    r = client.put("/scheduler/jobs/monitor_sama", json={"mode": "daily", "hour": 6, "minute": 30})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["job"] == "monitor_sama" and body["enabled"] is True and body["source"] == "app"
    assert body["schedule"] == {"hour": 6, "minute": 30}
    assert body["next_run"] and body["config_error"] is None
    assert yaml.safe_load(open(ovr, encoding="utf-8"))["monitor_sama"]["schedule"] == {"hour": 6, "minute": 30}


def test_put_weekly_and_off_and_default(client, ovr):
    r = client.put("/scheduler/jobs/monitor_cbe", json={"mode": "weekly", "hour": 2, "minute": 0, "weekday": "fri"})
    assert r.status_code == 200 and r.json()["schedule"]["day_of_week"] == "fri" and r.json()["enabled"] is True
    r = client.put("/scheduler/jobs/monitor_cbe", json={"mode": "off"})
    assert r.status_code == 200 and r.json()["enabled"] is False and r.json()["next_run"] is None
    r = client.put("/scheduler/jobs/monitor_cbe", json={"mode": "default"})
    assert r.status_code == 200 and r.json()["source"] == "config" and r.json()["schedule"] == {"hour": 4, "minute": 0}
    assert overrides.read() == {}


def test_put_unknown_job_is_404(client):
    assert client.put("/scheduler/jobs/monitor_nowhere", json={"mode": "daily"}).status_code == 404


def test_put_unmapped_job_is_400(client):
    assert client.put("/scheduler/jobs/full_pipeline", json={"mode": "daily"}).status_code == 400


@pytest.mark.parametrize("body", [{"mode": "hourly"}, {"mode": "daily", "hour": 24}, {"mode": "weekly", "weekday": "monday"}, {}])
def test_put_bad_body_is_422(client, body):
    assert client.put("/scheduler/jobs/monitor_sama", json=body).status_code == 422
