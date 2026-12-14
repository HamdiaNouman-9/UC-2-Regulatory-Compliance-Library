"""CHG-034: a job's schedule set from the application, kept apart from the shipped config.

``config/scheduler.yml`` is the shipped default for every job and stays as the
developers wrote it, comments included. What a person sets from the suite's Sync
Configuration page goes to ``config/scheduler_overrides.yml``: one entry per job,
written by the API (``PUT /scheduler/jobs/{job}``) and read by both the API
(``GET /scheduler/jobs``) and the scheduler process, which re-reads it whenever
the file changes. The file is machine-written and git-ignored; deleting it puts
every job back on its shipped schedule.

An entry has the same shape as a job in ``scheduler.yml``::

    monitor_sama:
      enabled: true
      trigger: cron
      schedule: {hour: 3, minute: 15}                     # daily
    monitor_mc:
      enabled: true
      trigger: cron
      schedule: {hour: 2, minute: 0, day_of_week: mon}    # weekly
    monitor_cbe:
      enabled: false                                      # off: the job is not scheduled

Modes: ``daily``, ``weekly`` (``weekday`` is ``mon`` .. ``sun``), ``off`` (the job
stays known but never fires) and ``default`` (remove the entry; the shipped
schedule applies again).
"""
from __future__ import annotations

import copy
import os
import tempfile
import threading
from typing import Optional

import yaml

WEEKDAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
MODES = ("daily", "weekly", "off", "default")
FILE_NAME = "scheduler_overrides.yml"
_lock = threading.Lock()


def path(explicit: Optional[str] = None) -> str:
    """Where the overrides live: ``SCHEDULER_OVERRIDES_PATH`` if set, else config/ next to scheduler.yml."""
    if explicit:
        return explicit
    env = os.environ.get("SCHEDULER_OVERRIDES_PATH")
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
    """The overrides as a dict of job -> entry; {} when there is no file or it is empty or unreadable."""
    try:
        with open(path(explicit), "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
    except (OSError, yaml.YAMLError):
        return {}
    return data if isinstance(data, dict) else {}


def write(data: dict, explicit: Optional[str] = None) -> None:
    """Write the whole file atomically (temp file in the same folder, then replace)."""
    target = path(explicit)
    os.makedirs(os.path.dirname(target), exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=FILE_NAME + ".", dir=os.path.dirname(target))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write("# Written by the application (PUT /scheduler/jobs/{job}). Do not edit by hand;\n"
                    "# delete the file to return every job to config/scheduler.yml.\n")
            yaml.safe_dump(data, f, sort_keys=True, default_flow_style=False)
        os.replace(tmp, target)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


def entry(mode: str, hour: int = 2, minute: int = 0, weekday: str = "mon") -> Optional[dict]:
    """The override entry for a mode, validated; None for ``default`` (no entry)."""
    if mode not in MODES:
        raise ValueError(f"mode must be one of {', '.join(MODES)}")
    if mode == "default":
        return None
    if mode == "off":
        return {"enabled": False}
    if not isinstance(hour, int) or isinstance(hour, bool) or not 0 <= hour <= 23:
        raise ValueError("hour must be 0..23")
    if not isinstance(minute, int) or isinstance(minute, bool) or not 0 <= minute <= 59:
        raise ValueError("minute must be 0..59")
    schedule = {"hour": hour, "minute": minute}
    if mode == "weekly":
        if weekday not in WEEKDAYS:
            raise ValueError(f"weekday must be one of {', '.join(WEEKDAYS)}")
        schedule["day_of_week"] = weekday
    return {"enabled": True, "trigger": "cron", "schedule": schedule}


def set_job(job: str, mode: str, hour: int = 2, minute: int = 0, weekday: str = "mon",
            explicit: Optional[str] = None) -> Optional[dict]:
    """Record the job's schedule (or remove it for ``default``) and return the entry written."""
    new = entry(mode, hour, minute, weekday)
    with _lock:
        data = read(explicit)
        if new is None:
            data.pop(job, None)
        else:
            data[job] = new
        write(data, explicit)
    return new


def merged(base_jobs: dict, overrides: dict) -> dict:
    """The shipped jobs with the overrides laid over them. An override replaces the job's
    ``enabled``, ``trigger`` and ``schedule`` as a whole (an ``off`` entry keeps the shipped
    trigger and schedule but sets ``enabled: false``); jobs the config does not know are ignored."""
    out = copy.deepcopy(base_jobs or {})
    for job, over in (overrides or {}).items():
        if job not in out or not isinstance(over, dict):
            continue
        cfg = out[job]
        cfg["enabled"] = bool(over.get("enabled", cfg.get("enabled", False)))
        if "schedule" in over:
            cfg["trigger"] = over.get("trigger", "cron")
            cfg["schedule"] = dict(over["schedule"])
        cfg["source"] = "app"
    for cfg in out.values():
        cfg.setdefault("source", "config")
    return out
