# CHG-034: the schedule set from the application reaches the crawler (2026-12-14)

Branch `feature/chg-034-scheduler-route`, from `main` at 840b644.
Use case UC-02. Register row CHG-034, dated 2026-12-14.

## What was wrong

The suite's Sync Configuration page offers Manual only, Daily at a time, and
Weekly on a day at a time. The choice was kept in the browser and changed
nothing: the crawler's monitor jobs run from `config/scheduler.yml`, read once
when the scheduler process starts, and the API's only schedule route,
`POST /schedule`, serves the legacy SBP, SECP and SAMA pipeline with an hour and
a minute, not the monitor jobs the page lists. The page's text said "stored for
later". Found on 2026-12-14 when the page was checked against the backend.

## The change

1. **`scheduler/overrides.py`** (new). The application's schedules live in
   `config/scheduler_overrides.yml`, one entry per job in the same shape as a
   job in `scheduler.yml`; the shipped file is never edited, so its comments
   and defaults stay. `entry()` builds and validates an entry for a mode
   (`daily`, `weekly` with `weekday` mon..sun, `off`, `default` = no entry);
   `set_job()` writes the file atomically under a lock; `merged()` lays the
   overrides over the shipped jobs and marks each job's `source` as `app` or
   `config`; `mtime()` is what the scheduler process watches. The file is
   git-ignored. Deleting it returns every job to the shipped schedule.
2. **`scheduler/scheduler.py`**. `load_scheduler_config()` returns the merged
   jobs, so the process and the API read the same thing. Job registration moved
   into `register_jobs()`; `reload_jobs()` drops every job and registers them
   again. The main loop, which only slept, now checks the overrides file's
   modification time every ten seconds and reloads on a change, logging the
   new next-run times. A job that is running when its entry changes finishes;
   the new schedule applies to its next run.
3. **`apis/run_results_api.py`**. `PUT /scheduler/jobs/{job}` with
   `{"mode": "daily|weekly|off|default", "hour": 0..23, "minute": 0..59,
   "weekday": "mon".."sun"}`: 404 for a job the config does not know, 400 for
   one with no function mapped, 422 for bad values; on success the job as
   `GET /scheduler/jobs` now reports it, next firing time included.
   `GET /scheduler/jobs` gained `source` per job. The next-run computation is
   one helper shared by both routes; the scheduler module is imported through
   `_sched()` so the tests can stand a stub in its place.
4. **Front end** (`compliance-suite-frontend`, same date). Save settings on
   the Sync page now calls the route once per ticked regulator's job with the
   chosen mode, reloads the crawler's schedule table and reports the result;
   jobs set from the page carry a "set here" mark. The page text says what
   happens. Behind `UC2.SYNC:EDIT`, like Sync now.

Not changed: `POST /schedule` and the in-API `pipeline_schedule` loop (the
legacy pipeline), `config/scheduler.yml`, the job functions.

## Gateway

One rule line for the gateway owner, in `gateway/routes/uc2.yaml` next to the
existing `/scheduler/jobs` entry:

```
  - {path: "/scheduler/jobs/{job}", methods: [PUT], permission: UC2.SYNC:EDIT}
```

Until it is there the gateway answers 404 to the page's call and the toast says
the crawler refused the job(s).

## Files

- `scheduler/overrides.py` (new), `scheduler/scheduler.py`, `apis/run_results_api.py`, `.gitignore`
- `tests/test_chg034_scheduler_overrides.py`: the entries, the file, the merge, register and reload on a real scheduler object, the route on a small app; no database.
- `README.md` section 7.

## How to verify

```
.venv/Scripts/python -m pytest tests/test_chg034_scheduler_overrides.py -q
```

With the API and the scheduler process running: `PUT /scheduler/jobs/monitor_sama`
with `{"mode": "weekly", "hour": 2, "minute": 0, "weekday": "fri"}`, then within
ten seconds the scheduler log shows "scheduler_overrides.yml changed: reloading
the jobs" and MONITOR_SAMA's next run on a Friday; `GET /scheduler/jobs` shows
`source: app` for it. `{"mode": "default"}` returns it to the shipped 03:15 daily.

## Deployment

Nothing to configure. The overrides file is created on first use next to
`scheduler.yml`; `SCHEDULER_OVERRIDES_PATH` moves it elsewhere if the config
folder is read-only on the host. Both the API and the scheduler process must
see the same file.
