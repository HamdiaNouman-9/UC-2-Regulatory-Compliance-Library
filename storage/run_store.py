"""What each pipeline run found, kept so a person can review it.

Two tables, created on first use (additive, idempotent, like run_history):

    run_results   one row per job run: state, timing, error, the run's own report, alerts
    run_changes   one row per document a run found new / modified / deleted, plus the
                  reviewer's decision

WHAT A DECISION DOES (`regulations.status` is the human decision column -- see
Orchestrator._set_status; since CHG-008 the orchestrator's injection guard also
writes it, and only the value 'quarantine', when a document tried to instruct
the model and is held for this review):

    new       accepted -> status 'active'      rejected -> status 'reject'
    modified  accepted -> status 'active'      rejected -> the previous version is put back
                                               (content, hash, active flag); status untouched,
                                               unless the row was quarantined: then 'active',
                                               because the restored version is the trusted one
    deleted   accepted -> status 'withdrawn'   rejected -> nothing changes, the decision is recorded

A quarantined row (CHG-008) is released by the same decision: the result carries
`was_quarantined` and `released` (true on accept), the release is written to
extra_meta["injection_guard"]["released"], and the API starts the analysis the
guard skipped.

A run itself never writes any of this: new and modified documents are already in the
database when the run ends, deleted ones are still there, and nothing is withdrawn until
somebody accepts it.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

DECISIONS = ("accepted", "rejected")
CHANGE_TYPES = ("new", "modified", "deleted")
# CHG-009: how many consecutive blocked cycles earn the critical alert. The
# count itself is kept by the crawler's per-host routine
# (dynamic_crawler/formfill/access.py); the threshold lives here with the
# rule that reads it.
ESCALATE_AFTER_CYCLES = 2
# CHG-009: how many consecutive readings of a regulator with nothing new or
# modified raise the `no_updates_for_runs` alert when config/staleness.yml
# names no limit. The count is kept on each run's report (`quiet_runs`).
QUIET_RUNS_DEFAULT = 4
# Rows of the same job read back when a run looks for the count it continues.
QUIET_LOOKBACK_ROWS = 50


class DecisionError(Exception):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


def ensure_tables(cursor) -> None:
    cursor.execute("""
        IF NOT EXISTS (SELECT 1 FROM sysobjects WHERE name = 'run_results' AND xtype = 'U')
        CREATE TABLE run_results (
            run_id       INT IDENTITY(1,1) PRIMARY KEY,
            job          NVARCHAR(100)  NOT NULL,
            regulators   NVARCHAR(300)  NULL,
            state        NVARCHAR(20)   NOT NULL,
            started_at   DATETIME       NULL,
            finished_at  DATETIME       NULL,
            seconds      FLOAT          NULL,
            error        NVARCHAR(MAX)  NULL,
            summary      NVARCHAR(MAX)  NULL,
            alert_level  NVARCHAR(10)   NULL,
            alerts       NVARCHAR(MAX)  NULL,
            created_at   DATETIME       NOT NULL DEFAULT GETUTCDATE()
        )""")
    cursor.execute("""
        IF NOT EXISTS (SELECT 1 FROM sysobjects WHERE name = 'run_changes' AND xtype = 'U')
        CREATE TABLE run_changes (
            change_id           INT IDENTITY(1,1) PRIMARY KEY,
            run_id              INT            NOT NULL,
            change_type         NVARCHAR(12)   NOT NULL,
            regulation_id       INT            NULL,
            version_id          INT            NULL,
            previous_version_id INT            NULL,
            title               NVARCHAR(500)  NULL,
            source_system       NVARCHAR(200)  NULL,
            document_url        NVARCHAR(1000) NULL,
            detail              NVARCHAR(MAX)  NULL,
            decision            NVARCHAR(12)   NOT NULL DEFAULT 'pending',
            reviewed_by         NVARCHAR(100)  NULL,
            reviewed_at         DATETIME       NULL,
            note                NVARCHAR(500)  NULL
        )""")
    cursor.execute("""
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_run_changes_run')
        CREATE INDEX ix_run_changes_run ON run_changes (run_id, change_type)""")


# --------------------------------------------------------------------------- #
#  alerts                                                                      #
# --------------------------------------------------------------------------- #

def alerts_for(state: str, error: Optional[str], result: Optional[dict]) -> List[dict]:
    """The reasons a person should look at this run. Pure, so it is testable."""
    out: List[dict] = []
    r = result if isinstance(result, dict) else {}

    def add(level, code, message):
        out.append({"level": level, "code": code, "message": message})

    if state == "failed":
        add("critical", "job_failed", (error or "the job raised")[:300])
    if r.get("skipped"):
        add("warning", "run_skipped", str(r.get("reason") or r.get("skipped"))[:200])
    if r.get("run_trustworthy") is False:
        add("warning", "run_untrusted", "; ".join(r.get("gate_problems") or [])[:300] or "gate failed")
    # CHG-009 step 10: a site that refused the crawler in two scheduled cycles
    # in a row is a person's decision (wait, ask for an allowlist, unschedule,
    # upload by hand). The count comes from the host's block memory through
    # the orchestrator report. Once per blocked cycle, on the attempt that
    # closed it (`cycle_attempt` back to 0): the next cycle's first attempt
    # and a run skipped inside the 6-hour window carry the count too, and
    # would otherwise mail the same news two or three times a cycle.
    acc = r.get("access") or {}
    if (int(acc.get("blocked_cycles") or 0) >= ESCALATE_AFTER_CYCLES
            and int(acc.get("cycle_attempt") or 0) == 0):
        add("critical", "site_blocked_repeatedly", blocked_message(acc))
    # CHG-009: a regulator read N scheduled runs in a row with nothing new or
    # modified. `quiet_runs` and `quiet_limit` are stamped on the report by
    # save_run; the alert repeats on every quiet run from the limit onward
    # and a person checks the site or raises the limit for that regulator.
    limit = int(r.get("quiet_limit") or 0)
    if limit and int(r.get("quiet_runs") or 0) >= limit:
        add("critical", "no_updates_for_runs", quiet_message(r))
    if r.get("baseline_verdict") not in (None, "PASS"):
        add("warning", "baseline_not_passed", str(r.get("baseline_verdict")))
    feed = r.get("feed") or {}
    if feed.get("status") == "unavailable":
        add("warning", "feed_unavailable", str(feed.get("reason"))[:200])
    ch = r.get("changes") or {}
    empties = [c for c in ch.get("modified") or []
               if (c.get("detail") or {}).get("old_chars", 0) > 0 and (c.get("detail") or {}).get("new_chars", 1) == 0]
    if empties:
        add("warning", "empty_content_versions",
            f"{len(empties)} modified document(s) were stored with NO text where the previous "
            f"version had some; a blank fetch may have been recorded as a change")
    counts = (r.get("withdrawals") or {}).get("counts") or {}
    if counts.get("withdrawal-proposed"):
        add("info", "withdrawals_proposed", f"{counts['withdrawal-proposed']} document(s) proposed for withdrawal")
    pending = sum(len(ch.get(k) or []) for k in CHANGE_TYPES)
    if pending:
        add("info", "changes_pending_review",
            f"{len(ch.get('new') or [])} new, {len(ch.get('modified') or [])} modified, "
            f"{len(ch.get('deleted') or [])} deleted")
    return out


def blocked_message(acc: dict) -> str:
    """The one sentence a person reads, the same on every channel."""
    host = acc.get("host") or "the site"
    n = int(acc.get("blocked_cycles") or 0)
    since = str(acc.get("first_blocked_at") or "")[:10]
    return (f"{host} has refused the crawler in {n} consecutive scheduled cycles"
            + (f" since {since}" if since else "")
            + ". It will be tried again on the next scheduled cycle. A person decides: "
            "wait, request an allowlist, unschedule the site, or upload by hand.")


def quiet_message(rep: dict) -> str:
    name = rep.get("regulator") or "the regulator"
    return (f"{name} has returned no new or modified document in {int(rep.get('quiet_runs') or 0)} "
            f"consecutive runs (limit {int(rep.get('quiet_limit') or 0)}). A person checks "
            "whether the site changed shape or the regulator is quiet, and raises its quiet_runs "
            "limit in config/staleness.yml when the silence is expected.")


def quiet_reading(rep: dict) -> Optional[bool]:
    """True: the site was read and nothing new or modified was found. False:
    something was. None: not a reading (nothing crawled, or the run is not
    trusted: blocked, stopped early, short count), which neither counts nor
    resets the streak."""
    if rep.get("run_trustworthy") is False or not rep.get("crawled"):
        return None
    c = rep.get("classified") or {}
    return not (c.get("new") or c.get("modified"))


def quiet_limit(regulator: str, cfg: dict) -> int:
    """The regulator's limit from config/staleness.yml: `quiet_runs` is a
    number for every regulator or a block with `default` and per-regulator
    `regulators`. 0 turns the alert off; an unreadable value is the default."""
    block = cfg.get("quiet_runs", QUIET_RUNS_DEFAULT)
    if isinstance(block, dict):
        block = (block.get("regulators") or {}).get(regulator, block.get("default", QUIET_RUNS_DEFAULT))
    try:
        return max(int(block), 0)
    except (TypeError, ValueError):
        return QUIET_RUNS_DEFAULT


def _report_for(summary, regulator: str) -> Optional[dict]:
    return next((rep for rep in _collect_results(summary) if rep.get("regulator") == regulator), None)


def quiet_runs(previous: List[str], regulator: str, rep: dict) -> int:
    """The streak this report continues: the newest stored report of the
    regulator carries the count so far (0 before this change existed); a
    quiet reading adds one, a reading with changes resets, anything else
    carries the count unchanged."""
    base = 0
    for summary in previous:
        try:
            old = _report_for(json.loads(summary or "{}"), regulator)
        except ValueError:
            old = None
        if old is not None:
            base = int(old.get("quiet_runs") or 0)
            break
    quiet = quiet_reading(rep)
    return base + 1 if quiet else 0 if quiet is False else base


def _stamp_quiet(cur, job: str, reports: List[dict]) -> None:
    """Put `quiet_runs` and `quiet_limit` on each report before its alerts are
    read, from the job's stored runs and config/staleness.yml."""
    if not reports:
        return
    try:
        from jobs.staleness_alert import load_config
        cfg = load_config()
    except Exception as e:                         # no file, bad yaml: the default limit
        logger.warning("config/staleness.yml not read (%s); quiet_runs limit %d", e, QUIET_RUNS_DEFAULT)
        cfg = {}
    try:
        cur.execute("SELECT TOP (?) summary FROM run_results WHERE job = ? ORDER BY run_id DESC",
                    QUIET_LOOKBACK_ROWS, job)
        previous = [r[0] for r in cur.fetchall()]
    except Exception as e:                         # the count restarts; the run record is kept
        logger.warning("quiet_runs lookback for %s failed (%s); counting from 0", job, e)
        previous = []
    for rep in reports:
        name = rep.get("regulator") or ""
        rep["quiet_runs"] = quiet_runs(previous, name, rep)
        rep["quiet_limit"] = quiet_limit(name, cfg)


def _level(alerts: List[dict]) -> str:
    order = {"critical": 3, "warning": 2, "info": 1}
    return max((a["level"] for a in alerts), key=lambda x: order[x], default="none")


def _notify(run_id: int, job: str, alerts: List[dict]) -> None:
    """Best-effort delivery of warning and critical alerts through the channel
    named in ALERT_CHANNEL (storage/alert_channels.py). The alert is already
    on the run row before this is called; delivery never breaks the record."""
    try:
        from storage import alert_channels
        alert_channels.send(run_id, job, alerts)
    except Exception as e:                         # an alert must never break the run record
        logger.warning("alert delivery failed: %s", e)


# --------------------------------------------------------------------------- #
#  writing                                                                     #
# --------------------------------------------------------------------------- #

def _dt(v) -> Optional[datetime]:
    if isinstance(v, datetime):
        return v
    try:
        return datetime.fromisoformat(str(v)) if v else None
    except ValueError:
        return None


def _collect_results(result) -> List[dict]:
    """Every orchestrator report inside a job result. A job runs one regulator (the
    report is the result) or several (a dict of reports)."""
    if not isinstance(result, dict):
        return []
    if "changes" in result or "classified" in result:
        return [result]
    return [v for v in result.values() if isinstance(v, dict) and ("changes" in v or "classified" in v)]


def save_run(repo, job: str, regulators: List[str], state: str, started, finished,
             error: Optional[str], result: Optional[dict]) -> int:
    """Store one job run and the changes it found. Returns run_id."""
    reports = _collect_results(result)
    changes = [c for rep in reports for k in CHANGE_TYPES for c in (rep.get("changes") or {}).get(k, [])]
    t0, t1 = _dt(started), _dt(finished)
    seconds = (t1 - t0).total_seconds() if t0 and t1 else None
    with repo._get_conn() as conn:
        cur = conn.cursor()
        ensure_tables(cur)
        _stamp_quiet(cur, job, reports)
        merged = dict(result) if isinstance(result, dict) else {}
        if not reports:
            alerts = alerts_for(state, error, merged)
        else:
            alerts = alerts_for(state, error, None)
            for rep in reports:
                for a in alerts_for("finished", None, rep):
                    if a not in alerts:
                        alerts.append(a)
        summary = json.loads(json.dumps(merged, default=str))
        for rep in [summary] + [v for v in summary.values() if isinstance(v, dict)]:
            rep.pop("changes", None)                   # the rows live in run_changes
        cur.execute(
            "INSERT INTO run_results (job, regulators, state, started_at, finished_at, seconds, error, "
            "summary, alert_level, alerts) OUTPUT INSERTED.run_id VALUES (?,?,?,?,?,?,?,?,?,?)",
            job, ",".join(regulators or [])[:300], state, t0, t1, seconds, error,
            json.dumps(summary, default=str), _level(alerts), json.dumps(alerts))
        run_id = int(cur.fetchone()[0])
        for c in changes:
            cur.execute(
                "INSERT INTO run_changes (run_id, change_type, regulation_id, version_id, previous_version_id, "
                "title, source_system, document_url, detail) VALUES (?,?,?,?,?,?,?,?,?)",
                run_id, c["type"], c.get("regulation_id"), c.get("version_id"), c.get("previous_version_id"),
                c.get("title"), c.get("source_system"), c.get("document_url"),
                json.dumps(c.get("detail") or {}, default=str))
        conn.commit()
    _notify(run_id, job, alerts)
    return run_id


# --------------------------------------------------------------------------- #
#  reading                                                                     #
# --------------------------------------------------------------------------- #

def _iso(v):
    return v.isoformat() if isinstance(v, datetime) else v


def _run_row(r) -> dict:
    return {"run_id": r[0], "job": r[1], "regulators": [x for x in (r[2] or "").split(",") if x],
            "state": r[3], "started_at": _iso(r[4]), "finished_at": _iso(r[5]),
            "seconds": r[6], "error": r[7], "alert_level": r[9] or "none",
            "alerts": json.loads(r[10] or "[]")}


_RUN_COLS = ("run_id, job, regulators, state, started_at, finished_at, seconds, error, summary, "
             "alert_level, alerts")


def _counts(cur, run_ids: List[int]) -> Dict[int, dict]:
    if not run_ids:
        return {}
    marks = ",".join("?" * len(run_ids))
    cur.execute(f"SELECT run_id, change_type, decision, COUNT(*) FROM run_changes "
                f"WHERE run_id IN ({marks}) GROUP BY run_id, change_type, decision", *run_ids)
    out: Dict[int, dict] = {i: {t: {"total": 0, "pending": 0} for t in CHANGE_TYPES} for i in run_ids}
    for rid, typ, dec, n in cur.fetchall():
        out[rid][typ]["total"] += n
        if dec == "pending":
            out[rid][typ]["pending"] += n
    return out


def pending_sql(where: str) -> str:
    """CHG-037: the changes still awaiting a decision across every run the
    listing's filters match, by change type and run, whatever page is asked for.
    `where` is the listing's own clause over run_results, unqualified, so it is
    applied in a sub-select rather than a join."""
    return ("SELECT change_type, run_id, COUNT(*) FROM run_changes "
            f"WHERE decision = 'pending' AND run_id IN (SELECT run_id FROM run_results WHERE {where}) "
            "GROUP BY change_type, run_id")


def pending_totals(cur, where: str, args: list) -> dict:
    """CHG-037: {new, modified, deleted, runs}: pending changes by type over the
    filtered runs, and how many of those runs hold at least one."""
    cur.execute(pending_sql(where), *args)
    out: Dict[str, int] = {t: 0 for t in CHANGE_TYPES}
    runs = set()
    for typ, rid, n in cur.fetchall():
        if typ in out:
            out[typ] += int(n)
            runs.add(rid)
    out["runs"] = len(runs)
    return out


def list_runs(repo, regulator: Optional[str] = None, job: Optional[str] = None,
              state: Optional[str] = None, alert: Optional[str] = None,
              limit: int = 50, offset: int = 0) -> dict:
    where, args = ["1=1"], []
    if regulator:
        where.append("(',' + regulators + ',') LIKE ?"); args.append(f"%,{regulator},%")
    if job:
        where.append("job = ?"); args.append(job)
    if state:
        where.append("state = ?"); args.append(state)
    if alert:
        where.append("alert_level = ?"); args.append(alert)
    with repo._get_conn() as conn:
        cur = conn.cursor()
        ensure_tables(cur)
        cur.execute(f"SELECT COUNT(*) FROM run_results WHERE {' AND '.join(where)}", *args)
        total = int(cur.fetchone()[0])
        cur.execute(f"SELECT {_RUN_COLS} FROM run_results WHERE {' AND '.join(where)} "
                    f"ORDER BY run_id DESC OFFSET ? ROWS FETCH NEXT ? ROWS ONLY", *args, offset, limit)
        rows = [_run_row(r) for r in cur.fetchall()]
        counts = _counts(cur, [r["run_id"] for r in rows])
        pending = pending_totals(cur, " AND ".join(where), args)  # CHG-037: over every matching run
    for r in rows:
        r["changes"] = counts.get(r["run_id"])
    return {"total": total, "limit": limit, "offset": offset, "runs": rows, "pending": pending}


def get_run(repo, run_id: int) -> Optional[dict]:
    with repo._get_conn() as conn:
        cur = conn.cursor()
        ensure_tables(cur)
        cur.execute(f"SELECT {_RUN_COLS} FROM run_results WHERE run_id = ?", run_id)
        r = cur.fetchone()
        if not r:
            return None
        out = _run_row(r)
        out["summary"] = json.loads(r[8] or "{}")
        out["changes"] = _counts(cur, [run_id])[run_id]
    return out


def list_changes(repo, run_id: int, change_type: Optional[str] = None, decision: Optional[str] = None,
                 limit: int = 100, offset: int = 0) -> Optional[dict]:
    """Rows shaped for the reviewer: `new` rows carry no updated_at (nothing came before
    them); `modified` and `deleted` rows carry the stored row's updated_at."""
    where, args = ["c.run_id = ?"], [run_id]
    if change_type:
        where.append("c.change_type = ?"); args.append(change_type)
    if decision:
        where.append("c.decision = ?"); args.append(decision)
    with repo._get_conn() as conn:
        cur = conn.cursor()
        ensure_tables(cur)
        cur.execute("SELECT 1 FROM run_results WHERE run_id = ?", run_id)
        if not cur.fetchone():
            return None
        w = " AND ".join(where)
        cur.execute(f"SELECT COUNT(*) FROM run_changes c WHERE {w}", *args)
        total = int(cur.fetchone()[0])
        cur.execute(
            f"SELECT c.change_id, c.change_type, c.regulation_id, c.version_id, c.previous_version_id, c.title, "
            f"c.source_system, c.document_url, c.detail, c.decision, c.reviewed_by, c.reviewed_at, c.note, "
            f"g.regulator, g.published_date, CONVERT(varchar(33), g.updated_at, 127), g.status "
            f"FROM run_changes c LEFT JOIN regulations g ON g.id = c.regulation_id WHERE {w} "
            f"ORDER BY c.change_id OFFSET ? ROWS FETCH NEXT ? ROWS ONLY", *args, offset, limit)
        items = []
        for r in cur.fetchall():
            item = {"change_id": r[0], "type": r[1], "regulation_id": r[2], "version_id": r[3],
                    "previous_version_id": r[4], "title": r[5], "regulator": r[13], "source_system": r[6],
                    "document_url": r[7], "published_date": _iso(r[14]),
                    "detail": json.loads(r[8] or "{}"), "decision": r[9], "reviewed_by": r[10],
                    "reviewed_at": _iso(r[11]), "note": r[12], "review_status": r[16] or None}
            if r[1] != "new":
                item["updated_at"] = _iso(r[15])
            items.append(item)
    return {"run_id": run_id, "total": total, "limit": limit, "offset": offset, "changes": items}


# --------------------------------------------------------------------------- #
#  deciding                                                                    #
# --------------------------------------------------------------------------- #

def decide(repo, run_id: int, change_id: int, decision: str, reviewed_by: str,
           note: Optional[str] = None) -> dict:
    if decision not in DECISIONS:
        raise DecisionError(f"decision must be one of {DECISIONS}", 422)
    if not (reviewed_by or "").strip():
        raise DecisionError("reviewed_by is required", 422)
    with repo._get_conn() as conn:
        cur = conn.cursor()
        ensure_tables(cur)
        cur.execute("SELECT change_type, regulation_id, version_id, previous_version_id, decision "
                    "FROM run_changes WHERE change_id = ? AND run_id = ?", change_id, run_id)
        row = cur.fetchone()
        if not row:
            raise DecisionError(f"change {change_id} not found in run {run_id}", 404)
        typ, reg_id, ver_id, prev_id, current = row
        if current != "pending":
            if current == decision:
                return {"change_id": change_id, "decision": decision, "applied": "already recorded"}
            raise DecisionError(f"change {change_id} was already {current}", 409)
        quarantined, extra_meta = _quarantine_state(cur, reg_id)
        applied = _apply(cur, typ, reg_id, ver_id, prev_id, decision)
        if quarantined:
            applied += "; " + _release(cur, typ, reg_id, extra_meta, decision, reviewed_by)
        cur.execute("UPDATE run_changes SET decision=?, reviewed_by=?, reviewed_at=GETUTCDATE(), note=? "
                    "WHERE change_id=?", decision, reviewed_by.strip()[:100], (note or "")[:500] or None, change_id)
        conn.commit()
    out = {"change_id": change_id, "type": typ, "regulation_id": reg_id, "decision": decision, "applied": applied}
    if quarantined:
        out["was_quarantined"] = True
        out["released"] = decision == "accepted"
    return out


QUARANTINE = "quarantine"          # written by Orchestrator._apply_injection_guard (CHG-008)


def _quarantine_state(cur, reg_id):
    """(is the row held, its extra_meta as a dict). A row that is not held
    costs one small SELECT."""
    if reg_id is None:
        return False, {}
    cur.execute("SELECT status, CAST(extra_meta AS NVARCHAR(MAX)) FROM regulations WHERE id=?", reg_id)
    r = cur.fetchone()
    if not r or (r[0] or "").strip().lower() != QUARANTINE:
        return False, {}
    try:
        meta = json.loads(r[1]) if r[1] else {}
    except Exception:
        meta = {}
    return True, (meta if isinstance(meta, dict) else {})


def _release(cur, typ, reg_id, extra_meta, decision, reviewed_by) -> str:
    """CHG-008: the decision on a held row. _apply has already set the status
    for the accepted cases and for a rejected new row; a rejected modified
    row has had its previous version restored and becomes active again,
    because that restored content is the trusted one. The release is written
    on the guard's own record so a reviewer can see who let it through."""
    note = "released" if decision == "accepted" else "rejected"
    if typ == "modified" and decision == "rejected":
        cur.execute("UPDATE regulations SET status='active' WHERE id=?", reg_id)
        note += "; status = active (previous version restored)"
    guard = dict(extra_meta.get("injection_guard") or {})
    guard["released"] = {"decision": decision, "reviewed_by": reviewed_by.strip()[:100],
                         "at": datetime.utcnow().isoformat(timespec="seconds") + "Z"}
    extra_meta = dict(extra_meta)
    extra_meta["injection_guard"] = guard
    cur.execute("UPDATE regulations SET extra_meta=? WHERE id=?",
                json.dumps(extra_meta, ensure_ascii=False, default=str), reg_id)
    return f"quarantine {note}"


def review_state(repo, regulation_id: int) -> Optional[dict]:
    """CHG-008: what the review page needs for one row: is it held, the
    guard's record (reasons, hits in context, hidden shares, mode, time,
    release), and the run change a decision would go to. None when the
    regulation does not exist."""
    with repo._get_conn() as conn:
        cur = conn.cursor()
        ensure_tables(cur)
        cur.execute("SELECT status, CAST(extra_meta AS NVARCHAR(MAX)) FROM regulations WHERE id=?", regulation_id)
        r = cur.fetchone()
        if not r:
            return None
        status = (r[0] or "").strip()
        try:
            meta = json.loads(r[1]) if r[1] else {}
        except Exception:
            meta = {}
        guard = (meta.get("injection_guard") if isinstance(meta, dict) else None) or None
        cur.execute("SELECT TOP 1 change_id, run_id, change_type, decision FROM run_changes "
                    "WHERE regulation_id=? ORDER BY CASE WHEN decision='pending' THEN 0 ELSE 1 END, change_id DESC",
                    regulation_id)
        c = cur.fetchone()
    change = {"change_id": c[0], "run_id": c[1], "type": c[2], "decision": c[3]} if c else None
    return {"regulation_id": regulation_id, "review_status": status or None,
            "held": status.lower() == QUARANTINE, "guard": guard,
            "pending_change": change if change and change["decision"] == "pending" else None,
            "last_change": change}


def _apply(cur, typ, reg_id, ver_id, prev_id, decision) -> str:
    if reg_id is None:
        return "no stored row to change"
    if typ == "new":
        cur.execute("UPDATE regulations SET status=? WHERE id=?", "active" if decision == "accepted" else "reject", reg_id)
        return f"regulations.status = {'active' if decision == 'accepted' else 'reject'}"
    if typ == "deleted":
        if decision == "accepted":
            cur.execute("UPDATE regulations SET status='withdrawn' WHERE id=?", reg_id)
            return "regulations.status = withdrawn"
        return "nothing changed"
    # modified
    if decision == "accepted":
        cur.execute("UPDATE regulations SET status='active' WHERE id=?", reg_id)
        return "regulations.status = active"
    if not prev_id:
        raise DecisionError("this change has no previous version to restore", 409)
    cur.execute("SELECT content_html, content_hash FROM regulation_versions WHERE version_id=? AND regulation_id=?",
                prev_id, reg_id)
    old = cur.fetchone()
    if not old:
        raise DecisionError(f"previous version {prev_id} no longer exists", 409)
    cur.execute("UPDATE regulation_versions SET status='inactive' WHERE regulation_id=? AND status='active'", reg_id)
    cur.execute("UPDATE regulation_versions SET status='active' WHERE version_id=?", prev_id)
    cur.execute("UPDATE regulations SET document_html=?, content_hash=? WHERE id=?", old[0], old[1], reg_id)
    return f"version {prev_id} restored as the active version"


def regulation_ids_for_run(repo, run_id: int, types=("new", "modified"),
                           include_rejected: bool = False) -> Optional[List[int]]:
    """Regulation ids a stored run wrote, for triggering analysis on them. None if the
    run does not exist. Changes a reviewer REJECTED are left out unless asked for."""
    types = [t for t in types if t in CHANGE_TYPES]
    with repo._get_conn() as conn:
        cur = conn.cursor()
        ensure_tables(cur)
        cur.execute("SELECT 1 FROM run_results WHERE run_id = ?", run_id)
        if not cur.fetchone():
            return None
        if not types:
            return []
        marks = ",".join("?" * len(types))
        sql = (f"SELECT DISTINCT regulation_id FROM run_changes WHERE run_id = ? AND change_type IN ({marks}) "
               f"AND regulation_id IS NOT NULL")
        if not include_rejected:
            sql += " AND decision <> 'rejected'"
        cur.execute(sql, run_id, *types)
        return sorted(int(r[0]) for r in cur.fetchall())


def alerts_feed(repo, level: Optional[str] = None, since: Optional[str] = None, limit: int = 50) -> dict:
    """Runs that raised at least one alert, newest first."""
    where, args = ["alert_level IN ('warning','critical')"], []
    if level:
        where = ["alert_level = ?"]; args.append(level)
    if since:
        where.append("created_at >= ?"); args.append(_dt(since))
    with repo._get_conn() as conn:
        cur = conn.cursor()
        ensure_tables(cur)
        cur.execute(f"SELECT TOP (?) run_id, job, regulators, state, finished_at, alert_level, alerts "
                    f"FROM run_results WHERE {' AND '.join(where)} ORDER BY run_id DESC", limit, *args)
        items = [{"run_id": r[0], "job": r[1], "regulators": [x for x in (r[2] or "").split(",") if x],
                  "state": r[3], "finished_at": _iso(r[4]), "level": r[5],
                  "alerts": [a for a in json.loads(r[6] or "[]") if a["level"] != "info"]} for r in cur.fetchall()]
    return {"count": len(items), "alerts": items}
