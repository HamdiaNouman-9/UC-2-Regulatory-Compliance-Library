"""CHG-038: the installation's sync scope, set from the application.

Each installation of the suite serves one client, and that client chooses which
regulators it follows. The choice is one record, ``config/sync_scope.yml``, written
by the API (``PUT /sync/scope``) and read by the API (``GET /sync/scope``,
``GET /scheduler/jobs``) and by the scheduler process, which re-reads it when the
file changes, as it does for CHG-034's overrides. The file is machine-written and
git-ignored. No file means no scope: every regulator is followed, as shipped.

The record::

    country: Egypt
    regulators: [Central Bank of Egypt (CBE), Financial Regulatory Authority (FRA)]
    keys: [CBE, FRA]                      # registry keys the names resolved to
    jobs_out_of_scope: [monitor_sama, ...]  # scheduler jobs with no regulator in scope
    set_by: Compliance Officer
    set_at: '2026-12-14T15:02:11+00:00'

``jobs_out_of_scope`` is worked out when the record is written, from the regulator
registry the API holds: a job shared by several regulators stays while any of them
is in scope; a job with no regulator in the registry (the staleness check, the
legacy pipelines) is never touched. The scheduler process only reads the list, so
it does not import the API. A regulator added to the catalogue after the record was
written runs until the scope is saved again.
"""
from __future__ import annotations

import copy
import os
import tempfile
import threading
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional

import yaml

FILE_NAME = "sync_scope.yml"
MAX_REGULATORS = 200
MAX_NAME = 200
_lock = threading.Lock()


def path(explicit: Optional[str] = None) -> str:
    """Where the record lives: ``SYNC_SCOPE_PATH`` if set, else config/ next to scheduler.yml."""
    if explicit:
        return explicit
    env = os.environ.get("SYNC_SCOPE_PATH")
    if env:
        return env
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.path.join(base_dir, "config", FILE_NAME)


def mtime(explicit: Optional[str] = None) -> Optional[float]:
    """The file's modification time, None when there is no file. The scheduler process watches this."""
    try:
        return os.path.getmtime(path(explicit))
    except OSError:
        return None


def read(explicit: Optional[str] = None) -> dict:
    """The record; {} when there is no file or it is empty or unreadable (= no scope, everything runs)."""
    try:
        with open(path(explicit), "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
    except (OSError, yaml.YAMLError):
        return {}
    return data if isinstance(data, dict) else {}


def write(data: dict, explicit: Optional[str] = None) -> None:
    """Write the record atomically (temp file in the same folder, then replace)."""
    target = path(explicit)
    os.makedirs(os.path.dirname(target), exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=FILE_NAME + ".", dir=os.path.dirname(target))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write("# Written by the application (PUT /sync/scope). Do not edit by hand;\n"
                    "# delete the file to follow every regulator again.\n")
            yaml.safe_dump(data, f, sort_keys=True, default_flow_style=False, allow_unicode=True)
        os.replace(tmp, target)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


def clear(explicit: Optional[str] = None) -> bool:
    """Remove the record; True when there was one."""
    with _lock:
        try:
            os.remove(path(explicit))
            return True
        except OSError:
            return False


def validate(country: Optional[str], regulators: Iterable[str]) -> List[str]:
    """The regulator names cleaned (stripped, de-duplicated, order kept); ValueError when unusable."""
    if country is not None and (not isinstance(country, str) or not country.strip() or len(country) > MAX_NAME):
        raise ValueError(f"country must be text of 1..{MAX_NAME} characters, or null")
    out: List[str] = []
    seen = set()
    for r in regulators:
        if not isinstance(r, str) or not r.strip():
            raise ValueError("every regulator must be a non-empty name")
        if len(r) > MAX_NAME:
            raise ValueError(f"a regulator name is longer than {MAX_NAME} characters")
        name = r.strip()
        if name.casefold() in seen:
            continue
        seen.add(name.casefold())
        out.append(name)
    if not out:
        raise ValueError("at least one regulator is needed; DELETE /sync/scope follows every regulator again")
    if len(out) > MAX_REGULATORS:
        raise ValueError(f"at most {MAX_REGULATORS} regulators")
    return out


def jobs_out_of_scope(keys_in_scope: Iterable[str], registry: Dict[str, dict]) -> List[str]:
    """The registry's jobs none of whose regulators is in scope, sorted. A job several
    regulators share stays while any of them is in scope."""
    keep = {k.upper() for k in keys_in_scope}
    in_scope_jobs = {v.get("job") for k, v in registry.items() if v.get("job") and k.upper() in keep}
    all_jobs = {v.get("job") for v in registry.values() if v.get("job")}
    return sorted(all_jobs - in_scope_jobs)


def set_scope(country: Optional[str], regulators: Iterable[str], keys: Iterable[str],
              out_of_scope: Iterable[str], set_by: str, explicit: Optional[str] = None) -> dict:
    """Write the record and return it."""
    names = validate(country, regulators)
    rec = {
        "country": country.strip() if isinstance(country, str) else None,
        "regulators": names,
        "keys": sorted({k.upper() for k in keys}),
        "jobs_out_of_scope": sorted(set(out_of_scope)),
        "set_by": (set_by or "unknown")[:MAX_NAME],
        "set_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
    }
    with _lock:
        write(rec, explicit)
    return rec


def apply(jobs: dict, record: dict) -> dict:
    """The scheduler's jobs with the scope laid over them: a job in ``jobs_out_of_scope``
    is disabled and marked ``source: scope``; everything else is left as it came
    (CHG-034's overrides included). No record, no change."""
    out = copy.deepcopy(jobs or {})
    for job in (record or {}).get("jobs_out_of_scope") or []:
        cfg = out.get(job)
        if isinstance(cfg, dict):
            cfg["enabled"] = False
            cfg["source"] = "scope"
    return out
