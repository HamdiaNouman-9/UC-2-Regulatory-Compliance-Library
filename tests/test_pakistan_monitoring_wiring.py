"""Pakistan monitoring wiring (2026-12-29).

Every Pakistan monitor job must be reachable in both scheduler modes and
through the API, and no two monitor_* slots may start while another is
expected to be running (`_run_exclusive` skips the later one for the week).

Nothing here crawls: the API is imported without a database, and the thread
class is replaced so a trigger records the job instead of running it.
"""
import os
import sys

import pytest
import yaml

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fastapi.testclient import TestClient  # noqa: E402

from apis import pipeline_api  # noqa: E402
from scheduler import scheduler as sched  # noqa: E402
import jobs.monitor_jobs as mj  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

PAKISTAN = {
    "SBP": ("monitor_sbp", "State Bank of Pakistan (SBP)"),
    "SECP": ("monitor_secp", "Securities and Exchange Commission of Pakistan (SECP)"),
    "NAB": ("monitor_nab", "National Accountability Bureau (NAB)"),
    "FBR": ("monitor_fbr", "Federal Board of Revenue (FBR)"),
    "FIA": ("monitor_fia", "Federal Investigation Agency (FIA)"),
    "CCP": ("monitor_ccp", "Competition Commission of Pakistan (CCP)"),
    "SRB": ("monitor_srb", "Sindh Revenue Board (SRB)"),
}
JOBS = sorted(j for j, _ in PAKISTAN.values())

#: Expected run length in minutes (config/scheduler.yml Pakistan block).
RUN_MINUTES = {"monitor_nab": 2, "monitor_fia": 3, "monitor_srb": 2,
               "monitor_fbr": 15, "monitor_ccp": 20, "monitor_sbp": 225,
               "monitor_secp": 80}


def _slots():
    cfg = yaml.safe_load(open(os.path.join(ROOT, "config", "scheduler.yml"), encoding="utf-8"))
    return cfg.get("jobs", cfg)


class _Thread:
    started = []

    def __init__(self, target=None, args=(), daemon=None, name=None):
        self.target, self.args, self.name = target, args, name

    def start(self):
        _Thread.started.append(self)


@pytest.fixture
def client(monkeypatch):
    _Thread.started = []
    monkeypatch.setattr(pipeline_api, "Thread", _Thread)
    monkeypatch.setattr(pipeline_api, "_monitor_state", {})
    return TestClient(pipeline_api.app)


@pytest.mark.parametrize("job", JOBS)
def test_job_exists_in_every_map(job):
    assert callable(getattr(mj, job))
    assert job in sched.DIRECT_JOB_MAPPING
    assert job in sched.API_JOB_MAPPING
    assert job in pipeline_api._MONITOR_JOBS
    assert pipeline_api._job_callable(job) is getattr(mj, job)


@pytest.mark.parametrize("job", JOBS)
def test_api_starts_the_job_by_name(client, job):
    r = client.post(f"/trigger/monitor/{job}")
    assert r.status_code == 202, r.text
    assert [t.args for t in _Thread.started] == [(job,)]


@pytest.mark.parametrize("key", sorted(PAKISTAN))
def test_api_starts_the_job_by_regulator(client, key):
    job, display = PAKISTAN[key]
    entry = pipeline_api.REGULATOR_REGISTRY[key]
    assert entry == {"job": job, "display": display, "status": "active"}
    r = client.post("/trigger/regulators", json={"regulators": [display]})
    assert r.status_code == 202, r.text
    assert r.json()["requested"][display]["job"] == job
    assert [t.args for t in _Thread.started] == [(job,)]


def test_old_pipelines_are_not_reached_from_the_registry():
    jobs = {v["job"] for v in pipeline_api.REGULATOR_REGISTRY.values()}
    assert "sbp_pipeline" not in jobs and "secp_pipeline" not in jobs


def test_old_sbp_pipeline_slot_is_off():
    assert _slots()["sbp_pipeline"]["enabled"] is False


@pytest.mark.parametrize("job", JOBS)
def test_slot_ships_disabled(job):
    assert _slots()[job]["enabled"] is False


def _start(slot):
    s = slot["schedule"]
    return str(s.get("day_of_week", "*")), int(s.get("hour", 0)) * 60 + int(s.get("minute", 0))


def test_no_pakistan_run_overlaps_another_monitor_slot():
    """Each Pakistan run, at its expected length, ends before the next
    monitor_* slot on the same day (daily slots count on every day)."""
    slots = {k: v for k, v in _slots().items()
             if isinstance(v, dict) and k.startswith("monitor_") and v.get("schedule")}
    for job in JOBS:
        day, start = _start(slots[job])
        end = start + RUN_MINUTES[job]
        for other, slot in slots.items():
            if other == job:
                continue
            oday, ostart = _start(slot)
            if oday not in (day, "*"):
                continue
            assert not (start <= ostart < end), \
                f"{other} ({oday} {ostart // 60:02d}:{ostart % 60:02d}) starts inside {job}'s run"
