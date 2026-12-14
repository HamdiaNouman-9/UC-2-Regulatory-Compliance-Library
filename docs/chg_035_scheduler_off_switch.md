# CHG-035: a switch for the API's own scheduler thread (2026-12-14)

Branch `feature/chg-035-scheduler-off-switch`, from `main` at 840b644.
Use case UC-02. Register row CHG-035, dated 2026-12-14.

## What was wrong

`apis/pipeline_api.py` starts a thread at start-up (`start_scheduler`) that
polls the `pipeline_schedule` table every 30 seconds, runs any pipeline whose
time has come and starts the due reattempts. There was no way to run the API
without it. Every copy of the API pointed at a database crawled and wrote into
that database: a developer's laptop copy against the shared database, a second
instance started for the front end, a copy started to read data. Found while
listing what the front end needs from the backend (front-end docs/08, 2026-12-03).

## The change

One function, `api_scheduler_enabled()`, reads `API_SCHEDULER` from the
environment: `off`, `0`, `false` or `no` (any case, spaces ignored) means off;
unset or anything else means on. `start_scheduler` returns before starting the
thread when it is off and logs a warning naming the variable, so the choice is
visible in the start-up log. The thread is named `api-scheduler` so it can be
seen in a thread listing. Nothing else changes: on is the default and behaves
exactly as before.

The separate scheduler process (`python scheduler/scheduler.py`, the monitor
jobs) is not touched. It never starts by itself.

## Files

- `apis/pipeline_api.py`: `api_scheduler_enabled()`, the check in `start_scheduler`.
- `tests/test_chg035_scheduler_switch.py`: 16 checks, no database.
- `README.md`: the variable in the env block, section 7.

## How to verify

```
.venv/Scripts/python -m pytest tests/test_chg035_scheduler_switch.py -q
```

Then start the API with `API_SCHEDULER=off` in `.env` and look for the warning
in the first lines of its log; with the variable unset the warning is absent
and the thread runs.

## Deployment

Set `API_SCHEDULER=off` on every copy of the API that is not the one meant to
run the pipelines. On the host, the single production instance keeps the
default.
