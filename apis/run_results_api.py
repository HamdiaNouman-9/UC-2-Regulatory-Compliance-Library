"""Review, alerts, scheduling and usage endpoints.

    GET  /runs                              every stored job run (filter: regulator, job, state, alert)
    GET  /runs/{run_id}                     one run: state, timing, alerts, its own report, change counts
    GET  /runs/{run_id}/changes             the new / modified / deleted documents of that run
    POST /runs/{run_id}/changes/{id}/decision   accept or reject ONE change
    POST /runs/{run_id}/decisions           accept or reject several at once
    GET  /regulations/{id}/review           is the row held by the injection guard (CHG-008), why,
                                            and which run change a decision goes to
    GET  /alerts                            runs that raised a warning or critical alert
    GET  /scheduler/jobs                    what config/scheduler.yml (plus the application's overrides) schedules and when it fires next
    PUT  /scheduler/jobs/{job}              CHG-034: set a job's schedule from the application (daily, weekly, off, default)
    GET  /sync/scope                        CHG-038: which regulators this installation follows
    PUT  /sync/scope                        CHG-038: set them; the jobs of the others are not scheduled
    DELETE /sync/scope                      CHG-038: follow every regulator again
    GET  /metrics                           request counts and latency, job history, table sizes

The frontend flow: trigger with POST /trigger/regulators, poll GET /trigger/regulators/status
until the job is `finished`, then read GET /runs?job=<job>&limit=1 and its /changes.
"""
from __future__ import annotations

import time
from collections import defaultdict
from datetime import datetime
from threading import Lock
from typing import Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel, Field

from storage import run_store

router = APIRouter()
_repo = None
_on_release = None      # CHG-008: called with a regulation id when a held row is accepted


def init(repo, on_release=None) -> None:
    global _repo, _on_release
    _repo = repo
    if on_release is not None:
        _on_release = on_release


def set_on_release(fn) -> None:
    """CHG-008: what to do when a reviewer accepts a quarantined row -- the
    pipeline API passes the function that starts the analysis the guard
    skipped. Set after that function exists, so the import order of the two
    API modules does not matter."""
    global _on_release
    _on_release = fn


def _after_decision(result: dict) -> dict:
    """CHG-008: an accepted quarantined row gets the analysis it was held
    from. A failure to start it is reported on the result and never undoes
    the decision, which is already committed."""
    if not result.get("released"):
        return result
    if _on_release is None:
        result["analysis"] = "not started: no analysis runner registered"
        return result
    try:
        started = _on_release(int(result["regulation_id"]))
        result["analysis"] = started if isinstance(started, (str, dict)) else "started"
    except Exception as e:                      # the decision stands; the reviewer sees why analysis did not
        result["analysis"] = f"not started: {e}"
    return result


class DecisionBody(BaseModel):
    decision: str = Field(..., description="accepted | rejected")
    reviewed_by: str = Field(..., description="who is deciding; stored with the decision")
    note: Optional[str] = Field(None, max_length=500)


class BulkDecisionBody(DecisionBody):
    change_ids: List[int] = Field(..., min_length=1, max_length=500)


def _guard(fn, *a, **k):
    try:
        return fn(_repo, *a, **k)
    except run_store.DecisionError as e:
        raise HTTPException(e.status, str(e))


@router.get("/runs", tags=["Runs"])
def list_runs(regulator: Optional[str] = None, job: Optional[str] = None, state: Optional[str] = None,
              alert: Optional[str] = Query(None, description="none | info | warning | critical"),
              limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0)):
    """One page of runs, newest first, each with its own change counts. `pending`
    (CHG-037) sums the changes still awaiting a decision over every run the filters
    match, not only the page: {new, modified, deleted, runs}, the last being how
    many runs hold at least one."""
    return _guard(run_store.list_runs, regulator=regulator, job=job, state=state, alert=alert,
                  limit=limit, offset=offset)


@router.get("/runs/{run_id}", tags=["Runs"])
def get_run(run_id: int):
    run = _guard(run_store.get_run, run_id)
    if not run:
        raise HTTPException(200, f"run {run_id} not found")
    return run


@router.get("/runs/{run_id}/changes", tags=["Runs"])
def run_changes(run_id: int, type: Optional[str] = Query(None, description="new | modified | deleted"),
                decision: Optional[str] = Query(None, description="pending | accepted | rejected"),
                limit: int = Query(100, ge=1, le=500), offset: int = Query(0, ge=0)):
    if type and type not in run_store.CHANGE_TYPES:
        raise HTTPException(200, f"type must be one of {run_store.CHANGE_TYPES}")
    if decision and decision not in ("pending",) + run_store.DECISIONS:
        raise HTTPException(200, "decision must be pending, accepted or rejected")
    out = _guard(run_store.list_changes, run_id, change_type=type, decision=decision, limit=limit, offset=offset)
    if out is None:
        raise HTTPException(200, f"run {run_id} not found")
    return out


@router.post("/runs/{run_id}/changes/{change_id}/decision", tags=["Runs"])
def decide_one(run_id: int, change_id: int, body: DecisionBody):
    return _after_decision(_guard(run_store.decide, run_id, change_id, body.decision, body.reviewed_by, body.note))


@router.post("/runs/{run_id}/decisions", tags=["Runs"])
def decide_many(run_id: int, body: BulkDecisionBody):
    """Each change is decided on its own; one that cannot be (already decided differently,
    no previous version to restore) is reported and does not stop the others."""
    done, failed = [], []
    for cid in body.change_ids:
        try:
            done.append(_after_decision(
                run_store.decide(_repo, run_id, cid, body.decision, body.reviewed_by, body.note)))
        except run_store.DecisionError as e:
            failed.append({"change_id": cid, "status": e.status, "error": str(e)})
    return {"run_id": run_id, "decided": len(done), "failed": failed, "results": done}


@router.get("/regulations/{regulation_id}/review", tags=["Runs"])
def regulation_review(regulation_id: int):
    """CHG-008: for the review page. `held` is true while the injection guard's
    quarantine stands; `guard` is its record (reasons, hits in context, hidden
    shares, mode, time, and `released` once decided); `pending_change` is the
    run change whose accept or reject decides the row."""
    out = run_store.review_state(_repo, regulation_id)
    if out is None:
        raise HTTPException(404, f"regulation {regulation_id} not found")
    return out


@router.get("/alerts", tags=["Alerts"])
def alerts(level: Optional[str] = Query(None, description="warning | critical (default: both)"),
           since: Optional[str] = Query(None, description="ISO date/time"),
           limit: int = Query(50, ge=1, le=200)):
    if level and level not in ("warning", "critical"):
        raise HTTPException(200, "level must be warning or critical")
    return _guard(run_store.alerts_feed, level=level, since=since, limit=limit)


# --------------------------------------------------------------------------- #
#  scheduler                                                                   #
# --------------------------------------------------------------------------- #

def _sched():
    """The scheduler module, imported on demand (it pulls in every crawler); tests replace this."""
    from scheduler import scheduler as sched
    return sched


def _next_run(sched, c: dict):
    """(next firing time as ISO text or None, config error text or None) for one job entry."""
    if not (c.get("enabled") and c.get("trigger") == "cron"):
        return None, None
    try:
        from apscheduler.triggers.cron import CronTrigger
        from datetime import timezone as _tz
        trig = CronTrigger(timezone=sched.TIMEZONE, **(c.get("schedule") or {}))
        nxt = trig.get_next_fire_time(None, datetime.now(_tz.utc))
        return (nxt.isoformat() if nxt else None), None
    except Exception as e:
        return None, f"{type(e).__name__}: {e}"


class ScheduleSet(BaseModel):
    """CHG-034: the body of PUT /scheduler/jobs/{job}."""
    mode: str = Field(..., description="daily | weekly | off | default (default = back to config/scheduler.yml)")
    hour: int = Field(2, ge=0, le=23)
    minute: int = Field(0, ge=0, le=59)
    weekday: str = Field("mon", description="weekly only: mon .. sun")


@router.put("/scheduler/jobs/{job}", tags=["Scheduler"])
def set_scheduler_job(job: str, body: ScheduleSet):
    """CHG-034: set one job's schedule from the application.

    Writes config/scheduler_overrides.yml (the shipped scheduler.yml is never edited); the
    scheduler process re-reads that file within ten seconds. Answers with the job as
    GET /scheduler/jobs now reports it, next firing time included.
    """
    from scheduler import overrides
    sched = _sched()
    jobs = sched.load_scheduler_config().get("jobs") or {}
    if job not in jobs:
        raise HTTPException(404, f"Unknown job '{job}'; GET /scheduler/jobs lists them")
    if job not in sched.JOB_MAPPING:
        raise HTTPException(400, f"Job '{job}' has no function mapped; it cannot be scheduled")
    try:
        overrides.set_job(job, body.mode, body.hour, body.minute, body.weekday)
    except ValueError as e:
        raise HTTPException(422, str(e))
    c = (sched.load_scheduler_config().get("jobs") or {})[job]
    nxt, err = _next_run(sched, c)
    return {"job": job, "enabled": bool(c.get("enabled")), "trigger": c.get("trigger"),
            "schedule": c.get("schedule"), "source": c.get("source", "config"), "next_run": nxt,
            "config_error": err, "timezone": sched.TIMEZONE,
            "note": "the scheduler process picks the change up within ten seconds"}


# --------------------------------------------------------------------------- #
#  sync scope (CHG-038)                                                        #
# --------------------------------------------------------------------------- #

def _registry():
    """The regulator registry and the name resolver, imported on demand (the pipeline API
    module is the one that includes this router); tests replace this."""
    from apis import pipeline_api
    return pipeline_api.REGULATOR_REGISTRY, pipeline_api._resolve_regulator_key


class ScopeSet(BaseModel):
    """CHG-038: the body of PUT /sync/scope."""
    country: Optional[str] = Field(None, max_length=200, description="the client's country library, for display")
    regulators: List[str] = Field(..., min_length=1, max_length=200,
                                  description="regulator display names (as GET /trigger/regulators lists them), keys or acronyms")


def _scope_view(rec: dict) -> dict:
    return {"set": bool(rec), "country": rec.get("country"), "regulators": rec.get("regulators") or [],
            "keys": rec.get("keys") or [], "jobs_out_of_scope": rec.get("jobs_out_of_scope") or [],
            "set_by": rec.get("set_by"), "set_at": rec.get("set_at"),
            "note": ("every regulator is followed; PUT /sync/scope narrows it" if not rec
                     else "the jobs listed are not scheduled; the scheduler process applies a change within ten seconds")}


@router.get("/sync/scope", tags=["Scheduler"])
def get_sync_scope():
    """CHG-038: which regulators this installation follows. `set` false means no scope has
    been saved and every regulator runs as shipped."""
    from scheduler import scope
    return _scope_view(scope.read())


@router.put("/sync/scope", tags=["Scheduler"])
def set_sync_scope(body: ScopeSet, request: Request):
    """CHG-038: set the installation's scope from the application.

    Each name is resolved against the regulator registry (key, display name or acronym);
    a name the registry does not know is kept for display but has no job to switch. The
    scheduler jobs of every regulator left out are written to the record as
    `jobs_out_of_scope` and the scheduler process stops scheduling them within ten
    seconds. Who set it comes from the gateway's identity headers.
    """
    from scheduler import scope
    registry, resolve = _registry()
    keys = []
    for name in body.regulators:
        k = resolve(name)
        if k:
            keys.append(k)
    out = scope.jobs_out_of_scope(keys, registry)
    who = request.headers.get("X-User-Name") or request.headers.get("X-User-ID") or "unknown"
    try:
        rec = scope.set_scope(body.country, body.regulators, keys, out, who)
    except ValueError as e:
        raise HTTPException(422, str(e))
    return _scope_view(rec)


@router.delete("/sync/scope", tags=["Scheduler"])
def clear_sync_scope():
    """CHG-038: follow every regulator again (the record is removed)."""
    from scheduler import scope
    existed = scope.clear()
    view = _scope_view({})
    view["cleared"] = existed
    return view


@router.get("/scheduler/jobs", tags=["Scheduler"])
def scheduler_jobs():
    """The schedule in config/scheduler.yml with the application's overrides laid over it
    (CHG-034), and the next firing time worked out from it.

    The scheduler itself is a separate process (`python scheduler/scheduler.py`); this
    endpoint reads its CONFIG and cannot tell whether that process is running.
    """
    sched = _sched()
    cfg = sched.load_scheduler_config().get("jobs") or {}
    last = {}
    with _repo._get_conn() as conn:
        cur = conn.cursor()
        run_store.ensure_tables(cur)
        cur.execute("SELECT job, MAX(run_id) FROM run_results GROUP BY job")
        ids = {r[0]: r[1] for r in cur.fetchall()}
        for job, rid in ids.items():
            cur.execute("SELECT state, finished_at, alert_level FROM run_results WHERE run_id=?", rid)
            r = cur.fetchone()
            last[job] = {"run_id": rid, "state": r[0], "finished_at": run_store._iso(r[1]), "alert_level": r[2]}
    out = []
    for name, c in cfg.items():
        nxt, err = _next_run(sched, c)
        mapped = name in sched.JOB_MAPPING
        out.append({"job": name, "enabled": bool(c.get("enabled")), "trigger": c.get("trigger"),
                    "schedule": c.get("schedule"), "source": c.get("source", "config"), "next_run": nxt,
                    "mapped_to_a_function": mapped, "last_run": last.get(name), "config_error": err})
    return {"timezone": sched.TIMEZONE, "execution_mode": sched.EXECUTION_MODE,
            "note": "read from config/scheduler.yml plus config/scheduler_overrides.yml; the scheduler runs as its own process",
            "jobs": out}


# --------------------------------------------------------------------------- #
#  usage / metrics                                                             #
# --------------------------------------------------------------------------- #

class RequestMetrics:
    def __init__(self):
        self.since = datetime.utcnow().isoformat()
        self._lock = Lock()
        self._by: Dict[str, dict] = defaultdict(lambda: {"count": 0, "errors_5xx": 0, "errors_4xx": 0,
                                                         "total_ms": 0.0, "max_ms": 0.0})

    def record(self, route: str, status: int, seconds: float) -> None:
        ms = seconds * 1000
        with self._lock:
            m = self._by[route]
            m["count"] += 1
            m["total_ms"] += ms
            m["max_ms"] = max(m["max_ms"], ms)
            if status >= 500:
                m["errors_5xx"] += 1
            elif status >= 400:
                m["errors_4xx"] += 1

    def snapshot(self) -> dict:
        with self._lock:
            routes = {r: {"count": m["count"], "errors_4xx": m["errors_4xx"], "errors_5xx": m["errors_5xx"],
                          "avg_ms": round(m["total_ms"] / m["count"], 1), "max_ms": round(m["max_ms"], 1)}
                      for r, m in self._by.items()}
        return {"since": self.since, "total_requests": sum(v["count"] for v in routes.values()),
                "by_route": dict(sorted(routes.items(), key=lambda kv: -kv[1]["count"]))}


metrics = RequestMetrics()


@router.get("/metrics", tags=["Metrics"])
def get_metrics():
    """In-process request counters (reset when the server restarts), plus what the
    database remembers: job history and table sizes. LLM token usage is on GET /llm/usage."""
    with _repo._get_conn() as conn:
        cur = conn.cursor()
        run_store.ensure_tables(cur)
        cur.execute("SELECT job, COUNT(*), SUM(CASE WHEN state='failed' THEN 1 ELSE 0 END), AVG(seconds), MAX(finished_at) "
                    "FROM run_results GROUP BY job")
        jobs = {r[0]: {"runs": r[1], "failed": r[2] or 0, "avg_seconds": round(r[3], 1) if r[3] else None,
                       "last_finished_at": run_store._iso(r[4])} for r in cur.fetchall()}
        cur.execute("SELECT change_type, COUNT(*) FROM run_changes WHERE decision='pending' GROUP BY change_type")
        pending = {r[0]: r[1] for r in cur.fetchall()}
    return {"generated_at": datetime.utcnow().isoformat(), "api": metrics.snapshot(), "jobs": jobs,
            "pending_review": {t: pending.get(t, 0) for t in run_store.CHANGE_TYPES},
            "database": _repo.counts()}
