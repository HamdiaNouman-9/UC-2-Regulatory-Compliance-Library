# Regulatory Compliance Library — pipeline

Crawls regulators' websites, stores their documents in MSSQL, detects what is
new / modified / missing, and (optionally) runs LLM analysis on them. Runs as a
FastAPI service plus scheduled monitor jobs.

## 1. Setup — what `pip install` does NOT install

`pip install -r requirements.txt` installs the Python packages only. **Four things
are installed separately, and the pipeline breaks without the first three.**

```
python -m venv venv
venv\Scripts\activate                 # Linux: source venv/bin/activate
pip install -r requirements.txt       # Python 3.11
```

### 1. Chromium for Playwright — REQUIRED

```
python -m playwright install chromium
```

Re-run it whenever the pinned `playwright` version changes. The browser build must
match the package. **If it does not, every browser crawl silently returns 0
documents and the run still reports success**

### 2. Tesseract OCR with the Arabic language pack — REQUIRED

Scanned Arabic PDFs are read by OCR. Without the `ara` pack they come out empty.

| | |
|---|---|
| Windows | Install Tesseract, then add `ara.traineddata` to its `tessdata` folder (or a user folder) |
| Linux | `apt-get install tesseract-ocr tesseract-ocr-ara` |

Settings (all optional, read from the environment):

| Variable | Default | Use |
|---|---|---|
| `TESSERACT_PATH` | `C:\Program Files\Tesseract-OCR\tesseract.exe` (Windows), `/usr/bin/tesseract` (Linux) | Where the executable is |
| `TESSDATA_PREFIX` | Tesseract's own folder | Point at a user-owned `tessdata` if the install folder is not writable |
| `OCR_LANGS` | `ara+eng` | Languages missing from the install are dropped with a warning |

Check (uses `TESSERACT_PATH`, so it works even when `tesseract` is not on the PATH):

```
python -c "from processor.Text_Extractor import OCRProcessor; print(OCRProcessor.installed_languages())"
```

The list must contain `ara`.

### 3. ODBC Driver 17 for SQL Server — REQUIRED

Install "Microsoft ODBC Driver 17 for SQL Server" (Linux package: `msodbcsql17`).

Then in `.env` 

```
MSSQL_SERVER=...
MSSQL_DATABASE=...
MSSQL_DRIVER={ODBC Driver 17 for SQL Server}
MSSQL_USERNAME=...      # leave both blank to use Windows authentication
MSSQL_PASSWORD=...
OPENROUTER_API_KEY=...  # only for LLM analysis
GATEWAY_KEY=...         # CHG-033: the suite gateway's key; unset = check off (section 6)
API_SCHEDULER=on        # CHG-035: off = this process starts no scheduler thread (section 7)
```

Check: `python -c "import pyodbc; print(pyodbc.drivers())"` must list the driver.

### 4. sentence-transformers - REQUIRED

```
pip install sentence-transformers==5.6.0    
```

- Pulls in `torch` (~2 GB) and downloads the `all-MiniLM-L6-v2` model (~90 MB) on
  first use. On an offline server, pre-populate the Hugging Face cache (`HF_HOME`).
- **Do not install it on a server that cannot reach the model.**
  `crawler/smart_matcher.py` loads the model at import time; if the package is
  present but the download fails, the import crashes.

## 2. Run

```
python -m uvicorn apis.pipeline_api:app --port 8000
```

- **Run a single worker.** Job state is held in memory and jobs run as threads
  inside this process.
- The API has **no sign-in of its own** and allows any origin. The suite gateway
  does the sign-in, permissions and rate limits, and with `GATEWAY_KEY` set
  (section 6) the API refuses any call that did not come through it.

Trigger one or several regulators (returns 202 immediately; runs take 5 seconds to
over an hour):

```
GET  /trigger/regulators            # every regulator, its job, and status
POST /trigger/regulators            # {"regulators": ["CMA", "MC"]}
GET  /trigger/regulators/status     # job state and result summary (in memory)
```

Monitor jobs are timed in `config/scheduler.yml` (`scheduler/scheduler.py` runs
them). A job that is `enabled: false` there can still be triggered through the API.
All monitor jobs share one crawl lock (`output/monitor_jobs.lock`), so only one
runs at a time and a second is skipped.

## 3. Verify a new install

```
pip check
python -c "from playwright.sync_api import sync_playwright as p; x=p().start(); b=x.chromium.launch(); print('chromium OK', b.version); b.close(); x.stop()"
python -c "from processor.Text_Extractor import OCRProcessor; print(OCRProcessor.installed_languages())"
python -c "import pyodbc; print(pyodbc.drivers())"
curl http://127.0.0.1:8000/trigger/regulators
```

Expect: no broken requirements; `chromium OK`; `ara` in the OCR list; the ODBC
driver in the last list; and the regulator list from the API. (`playwright install
--dry-run` only prints what it *would* download, so it does not prove the browser
works.)

## 4. SIMAH and Saudi Exchange (blocked hosts)

Both sites blocked this project after repeated automated visits during development.
Their jobs read a **saved page** and cannot visit the site unless `allow_live` is
true in `config/sources/simah.yml` / `saudi_exchange.yml` (it ships `false`).

`output/` is not in git, so **a new machine has no saved pages**. Follow the order
in those two config files: approve the form, take ONE visit by hand, and only if it
succeeds set `allow_live: true` and enable the scheduler slot.

```
python -m dynamic_crawler.formfill snapshot dynamic_crawler/hints/simah.rules.yml
python -m dynamic_crawler.formfill snapshot dynamic_crawler/hints/simah.rules.yml --status   # no request
```

## 5. Alerts (CHG-009)

Every run's alerts are stored on its row and shown by `GET /alerts` with
nothing configured. Delivery is optional and chosen in `.env` (never in
code; `.env` is ignored by git):

```
ALERT_CHANNEL=email            # none (default) | webhook | email | teams | slack
                               # teams and slack are placeholders: logged, not sent
# email
SMTP_HOST=smtp.example.com
SMTP_PORT=587                  # 587 = STARTTLS, 465 = SSL
SMTP_USER=alerts@example.com   # leave both empty for an unauthenticated relay
SMTP_PASSWORD=
ALERT_EMAIL_FROM=alerts@example.com
ALERT_EMAIL_TO=ops@example.com, lead@example.com
ALERT_EMAIL_LEVEL=critical     # or warning, to mail warnings too
# webhook
ALERT_WEBHOOK_URL=
```

The escalation this exists for: a site that has refused the crawler in two
consecutive scheduled cycles raises a critical `site_blocked_repeatedly`
alert, once per blocked cycle, and a person decides what to do (wait,
request an allowlist, unschedule the site, upload by hand). Details in
`docs/chg_009_bot_protection_backoff.md`, rules 9 and 10.

The second alert: a regulator whose monitor runs (scheduled or by hand)
read the site and find nothing new or modified `quiet_runs` times in a
row (default 4; per regulator in `config/staleness.yml`) raises a
critical `no_updates_for_runs` alert on that run and every quiet run
after it. A
person checks whether the site changed shape or the regulator is quiet,
and raises the limit when the silence is expected. The count is on each
run's summary as `quiet_runs`. Rule 11 in the same document.

## 6. The gateway key (CHG-033)

The suite gateway adds `Authorization: Bearer <key>` to every call it forwards.
With the key in `.env` the API answers only calls that carry it (401 otherwise,
`/health` excepted), so reaching the port is no longer enough to skip the
gateway's checks. Unset, the check is off and a warning is logged at start-up.

```
GATEWAY_KEY=...            # the key the gateway sends (python scripts/chg033_gateway_key.py prints one)
GATEWAY_KEY_PREVIOUS=...   # during a rotation only: the old key, still accepted
```

Turn it on in this order: set `GATEWAY_KEY` here and restart; put the same
value in the gateway's secrets file; the gateway owner adds the header line
for `/crawlerapi` (one line in `gateway/build_limits.py`) and reloads. To
rotate: new value in `GATEWAY_KEY`, old in `GATEWAY_KEY_PREVIOUS`, restart,
change the gateway, remove `GATEWAY_KEY_PREVIOUS`, restart. The bundled web
page at `/` calls this API directly, so with the check on it works only through
the gateway; the suite's own front end already does. Design and measurements:
`docs/chg_033_gateway_key_check.md`.

## 7. Schedules set from the application (CHG-034)

`config/scheduler.yml` is the shipped schedule of every job and is never edited
by the application. What a person sets on the suite's Sync Configuration page
goes through `PUT /scheduler/jobs/{job}` into `config/scheduler_overrides.yml`
(machine-written, git-ignored): daily at a time, weekly on a day at a time, off,
or default (the shipped schedule again). `GET /scheduler/jobs` reports the
result with `source: app` on the jobs set this way, and the scheduler process
(`python scheduler/scheduler.py`) re-reads the file within ten seconds of a
change, so no restart is needed. Deleting the file puts every job back on the
shipped schedule. The gateway exposes the route under `UC2.SYNC:EDIT`. Design:
`docs/chg_034_scheduler_route.md`.
## 8. The in-API scheduler switch (CHG-035)

At start-up the API starts a thread of its own that runs the `pipeline_schedule`
rows (`POST /schedule`) and the reattempts. Any copy of the API pointed at a
database therefore crawls and writes into it, which is wrong for a developer's
copy or a second instance run against the shared database. `API_SCHEDULER=off`
in `.env` keeps that thread from starting; a warning at start-up says so. Unset,
or any other value, it starts as before. The monitor jobs are not affected: they
run from the separate scheduler process (`python scheduler/scheduler.py`), which
is only started on purpose. Design: `docs/chg_035_scheduler_off_switch.md`.

## 9. Search, date range and sort across the whole list (CHG-036)

`GET /regulations` pages by `limit` and `offset`. Before this change a client that
searched, filtered by date or sorted did so on the page it had, so a search on
page 1 never found a record on page 4. The route now takes five more query
parameters and applies them in the database, across every row that matches the
country and regulator filters, before paging:

| Parameter | Meaning |
|---|---|
| `q` | text, up to 200 characters, matched anywhere (case-insensitive) in the title, reference number, reference key, regulator, folder title or stored category |
| `published_from` | ISO date `YYYY-MM-DD`; rows published on or after it |
| `published_to` | ISO date; rows published on or before it |
| `sort` | `created_at` (default), `published_date`, `title`, `regulator`, `reference_no` or `category_title` |
| `order` | `asc` or `desc` (default) |

Rows without a value for the sort column come last in either direction, so a
date sort does not bury a page behind the third of the library that has no
published date. Ties fall back to `created_at`, newest first. The LIKE
wildcards in `q` are escaped, so the text is matched literally. A value the
route cannot use (an unknown `sort`, a date not written as ISO, a range that
ends before it starts, `q` over 200 characters) is refused with `422` before
any query runs. The total and the per-country totals come from one GROUP BY
over the same filtered set as the page, so the three agree; a text search is
two scans of the table (page and totals), about two seconds on 47,000 rows.

Each row in the page now carries `position`, its place in the ordered page.
The response groups the page by country, which loses the order; a client
sorts the rows by `position` to put it back. The `filters` object echoes the
five parameters. Nothing changes for a caller that sends none of them.

The helpers that build the SQL fragments are in `apis/list_query.py` and are
covered by `tests/test_chg036_regulations_list_query.py` (no database needed).

## 10. Pending totals on the run listing (CHG-037)

`GET /runs` pages by `limit` and `offset`, and each run carries its own change
counts. A client that wanted "changes awaiting review" summed the counts of the
page it had, so the figure stopped at the page's limit: the suite's Overview
and Update Queue read the newest 100 runs and would have under-counted once more
than 100 syncs had run. The response now carries `pending`, summed in the
database over every run the `regulator`, `job`, `state` and `alert` filters
match, whatever the page:

```json
"pending": {"new": 6, "modified": 1, "deleted": 0, "runs": 3}
```

`new`, `modified` and `deleted` are the changes of that type still awaiting a
decision; `runs` is how many of the matching runs hold at least one. The block
is one more GROUP BY over `run_changes` for the filtered run ids. Nothing else
in the response changes. `storage/run_store.pending_sql` and `pending_totals`
build and read it; `tests/test_chg037_runs_pending_totals.py` covers them and
the listing without a database.

## 11. The installation's sync scope (CHG-038)

Each installation of the suite serves one client, and that client chooses
which regulators it follows. Before this change the choice lived in the
browser of whoever made it: another person saw their own, and the scheduler
ran every regulator in `config/scheduler.yml` regardless. The scope is now one
record on the API, `config/sync_scope.yml`, machine-written and git-ignored:

| Route | Permission at the gateway | What it does |
|---|---|---|
| `GET /sync/scope` | UC2.LIBRARY:VIEW | the record; `set: false` means every regulator is followed |
| `PUT /sync/scope` | UC2.SYNC:EDIT | `{"country": "Egypt", "regulators": ["Central Bank of Egypt (CBE)", ...]}`; names, keys or acronyms as `GET /trigger/regulators` lists them |
| `DELETE /sync/scope` | UC2.SYNC:EDIT | follow every regulator again |

On `PUT` each name is resolved against the regulator registry; the scheduler
jobs of every regulator left out are written to the record as
`jobs_out_of_scope`. A job several regulators share (the cheap-probes sweep)
stays while any of them is in scope; a job with no regulator (the staleness
check, the legacy pipelines) is never touched. Who set it comes from the
gateway's identity headers. The scheduler process watches the file as it does
CHG-034's overrides and, within ten seconds, stops scheduling the jobs listed;
`GET /scheduler/jobs` reports those jobs with `source: scope`. A regulator the
crawler team adds later runs until the scope is saved again. A name the
registry does not know is kept for display and switches nothing.

`scheduler/scope.py` holds the record's reading, writing and the job rule;
`tests/test_chg038_sync_scope.py` covers it and the routes without a database.
