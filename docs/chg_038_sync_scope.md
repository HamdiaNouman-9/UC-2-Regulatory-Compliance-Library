# CHG-038: the installation's sync scope is stored on the API (2026-12-14)

Branch `feature/chg-038-sync-scope`, from `main` at 48cdc4e.
Use case UC-02. Register row CHG-038, dated 2026-12-14.

## What was wrong

The suite's Sync Configuration page lets a person choose a country and tick the
regulators to follow. The choice was kept in that person's browser: a colleague
saw their own, clearing site data lost it, and the scheduler never read it, so
every regulator in `config/scheduler.yml` kept running on its shipped schedule
whether ticked or not. Each installation of the suite serves one client, and
that client's choice has to hold for everyone who signs in and for the overnight
runs. Decided on 2026-12-14 when the scope's home was reviewed.

## The change

1. **`scheduler/scope.py`** (new). The scope is one record,
   `config/sync_scope.yml`: country, regulator names, the registry keys they
   resolved to, `jobs_out_of_scope`, who set it and when. `validate()` cleans
   the names; `jobs_out_of_scope()` works out which scheduler jobs have no
   regulator in scope (a shared job stays while any of its regulators is in);
   `set_scope()` writes atomically under a lock; `clear()` removes the file;
   `apply()` lays the record over the scheduler's jobs, disabling the listed
   ones with `source: scope`; `mtime()` is what the scheduler process watches.
   No file means no scope. The file is git-ignored.
2. **`scheduler/scheduler.py`**. `load_scheduler_config()` applies the scope
   after CHG-034's overrides, so a job out of scope is off even if a schedule
   was set for it. The main loop watches both files and reloads on a change,
   logging the jobs left unscheduled.
3. **`apis/run_results_api.py`**. `GET /sync/scope`, `PUT /sync/scope`
   (resolves names through the pipeline API's registry, records the caller
   from the gateway's `X-User-Name` or `X-User-ID`), `DELETE /sync/scope`.
   422 for an empty list, a blank name or more than 200. The registry is
   reached through `_registry()`, which tests replace.
4. **`tests/test_chg038_sync_scope.py`**: 27 checks on validation, the job
   rule, the file, the application to jobs and the routes. No database.
5. **`README.md`** section 11; `.gitignore` entry.

## Behaviour

- Nothing changes until a scope is saved: `GET` answers `set: false` and the
  scheduler runs as shipped.
- The scope narrows the scheduler; it does not widen it. A job set `off`
  through CHG-034 stays off whether or not its regulator is in scope.
- `POST /trigger/regulators` (Sync now) is not filtered by the scope: the page
  sends the ticked regulators, which are the scope.
- A regulator added to the catalogue after the record was written runs until
  the scope is saved again; the record lists jobs, not a rule, so the
  scheduler process never imports the API.

## Gateway

Three rule lines for the owner of `gateway/routes/uc2.yaml`:

    - {path: /sync/scope, methods: [GET], permission: UC2.LIBRARY:VIEW}
    - {path: /sync/scope, methods: [PUT, DELETE], permission: UC2.SYNC:EDIT}

Until they are in, the page reads 404 from the gateway and falls back to the
browser copy, saying so.

## Front end

The Sync page loads the scope from `GET /sync/scope` and, on Save settings,
sends it with `PUT /sync/scope` before the per-job schedules. The save bar
shows who saved it and when. The browser copy stays as the fallback and still
holds the last connection test. Application Settings says the scope is on the
API.

## Verify

    GET  /sync/scope                       -> set false, nothing out of scope
    PUT  /sync/scope {"country":"Egypt","regulators":["Central Bank of Egypt (CBE)"]}
                                           -> keys [CBE], jobs_out_of_scope = every other job
    GET  /scheduler/jobs                   -> those jobs enabled false, source scope
    DELETE /sync/scope                     -> cleared true; GET /scheduler/jobs back as before

With the scheduler process running, its log shows the reload within ten seconds.
