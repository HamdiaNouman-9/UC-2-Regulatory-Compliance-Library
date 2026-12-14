# Gateway changes needed for the UC-2 module (as of 2026-12-14)

For the owner of `compliance-suite-gateway`.

**Update, 2026-12-14 evening:** items 1, 2 and 6 are done on the branch
`feature/uc2-routes-health-key` of the gateway repository, from `main` at
63e0dee: the route lines, the generated configuration, the key line in
`build_limits.py` and `secrets.conf.example`, the Docker mount for UC-2, the
README paragraph and the route-count tests (228 pass). Checked live through
nginx: the five routes answer 200 for an account with the codes and 403
without; `nginx -t` is clean. What is left for the owner is to review and
merge that branch, and to put UC-2's key value in the real `secrets.conf` on
each gateway machine. Items 3, 4, 5 and 7 are unchanged.

Nothing in UC-2 or the front end
needs to change for any item here; each is a rule line, a limit or a seed
decision on the gateway side. Items 1 to 3 are rule lines and take minutes;
item 4 asks for nothing; item 5 is for information while management's
role decision is awaited; item 6 is the key hand-off from CHG-033; item 7
answers the question TASKLIST item 15 is paused on. The gateway at 63e0dee
(origin/main, 2026-12-14) was the reference for every line below.

## 1. Four rule lines in `gateway/routes/uc2.yaml`

Add under `routes:`, next to the scheduler block near the end of the file
(the exact position does not matter; the block is where the related routes
sit):

```yaml
  # CHG-034: a job's schedule set from the Sync Configuration page (daily, weekly, off, default)
  - {path: "/scheduler/jobs/{job}", methods: [PUT], permission: UC2.SYNC:EDIT}
  # CHG-038: the installation's sync scope: which regulators it follows
  - {path: /sync/scope, methods: [GET], permission: UC2.LIBRARY:VIEW}
  - {path: /sync/scope, methods: [PUT, DELETE], permission: UC2.SYNC:EDIT}
  # CHG-008: why the injection guard held a row, read by the change review page
  - {path: "/regulations/{regulation_id}/review", methods: [GET], permission: UC2.LIBRARY:VIEW}
```

What each unblocks in the app:

| Route | Page | Today, without the rule |
|---|---|---|
| `PUT /scheduler/jobs/{job}` | Sync Configuration, Save settings | the schedule part of the save gets 404; the page shows "Schedule partly saved" |
| `GET /sync/scope` | Sync Configuration | the page falls back to the browser's copy of the scope and says so in orange |
| `PUT`, `DELETE /sync/scope` | Sync Configuration, Save settings | the scope stays in the browser only; a warning toast says so |
| `GET /regulations/{regulation_id}/review` | Change review of a held row | the block says the route is not exposed; Accept and Reject still work |

The bodies are small JSON and the default `max_body_mb: 1` is enough. No
extra per-route limit is needed. All four routes exist on UC-2 `main` at
4f4663a and are described in UC-2's README sections 7, 11 and in
`docs/chg_008_injection_quarantine.md`.

## 2. One health route for the policy API in `gateway/routes/uc108.yaml`

```yaml
  - {path: /health, methods: [GET], permission: SUITE.HEALTH:VIEW}
```

The administrator's Service Health page probes every service. UC-15 offers
`/v1/about` under `SUITE.HEALTH:VIEW` and UC-2 offers `/metrics` under the
same code, so both cards read Healthy. UC-108's route file lists `/health`
among the routes it keeps off the app and offers nothing else under
`SUITE.HEALTH:VIEW`, so the card reads Degraded with "The gateway lists no
health route for the policy API" for every account, including one that holds
every policy code. The route answers `{status: ok}` or 503 with
`database: unreachable`; no data.

## 3. Nothing further for UC-2's `/health`

UC-2's own `/health` can stay off the app. Service Health probes `/metrics`
and the Sync page's Test connection probes `GET /regulations?limit=1`, both
already routed.

## 4. The per-sign-in request limit on `/crawlerapi`: no change

`limits.requests_per_minute_per_user: 60` with `burst=30` stays as the
gateway sets it. The front end is to stay within it: the Library landing page
already takes its country totals from one call instead of 44 (2026-12-09),
and any page that still crosses the limit is a front-end matter, not a
gateway one. For the record, a Library Details page of 27 documents cost
about 60 calls before 2026-12-14 and 24 after the front end started reading
the category flags UC-2 has carried since CHG-032, so one folder opens inside
the burst of 30 and two within a minute stay under 60.

## 5. Fourteen permission codes no seeded role holds: for information, nothing to do yet

`identity/app/seed_data.py` lists 40 codes and seeds two bundles, Compliance
Officer and Administrator. Its own note says the other bundles are added once
management confirms the list, and that confirmation is still awaited. Until
then these codes are in the list but in no bundle:

| Module | Code | What it gates |
|---|---|---|
| UC-2 | `UC2.CHANGE:APPROVE` | Accept and Reject on the update queue and the change review |
| UC-2 | `UC2.REGULATION:ADD` | Add regulation, upload |
| UC-2 | `UC2.REGULATION:EDIT` | Edit record, activate a version |
| UC-2 | `UC2.SYNC:EDIT` | Save settings and Sync now on Sync Configuration; item 1's writes |
| UC-2 | `UC2.HISTORY:VIEW` | run and decision history (no page uses it yet) |
| UC-15 | `UC15.ANALYSIS_ANY:EDIT`, `UC15.CORRECTION:APPROVE`, `UC15.AUDIT:VIEW` | cancel or archive others' analyses; approve others' corrections; the audit log |
| UC-108 | `UC108.SCORING:EDIT`, `UC108.MAPPING:EDIT`, `UC108.TEMPLATE:EDIT`, `UC108.INBOX:EDIT`, `UC108.AUDIT:VIEW`, `UC108.REPORT:APPROVE` | the configuration edits, inbox refresh, audit trail, report sign-off |

The effect meanwhile: with the seeded bundles alone no account can accept a
change, add or edit a regulation, or save the sync scope and schedule; the
gateway refuses the write with 403 and the front end hides the button for the
same reason. The front end is demonstrated with a local stand-in bundle,
`content_manager`, holding the five UC-2 codes and the UC-108 edit codes,
assigned to a demo account beside the two seeded roles; it exists only on the
demonstration laptop. When management confirms the bundles, the seed is the
only change needed: the front end reads the permission list at sign-in.

## 6. The UC-2 gateway key (CHG-033)

UC-15 already answers only calls that carry the gateway's key: the gateway
sends `Authorization: Bearer $uc15_gateway_key` on every forwarded call, and
the key sits in the git-ignored `gateway/secrets.conf`. UC-2 has the same
check since CHG-033, off until `GATEWAY_KEY` is set in its `.env`. Today the
generated UC-2 configuration does the opposite: `build_limits.py` has
`proxy_set_header Authorization "";` for `uc2`, which strips the header. So
the moment UC-2's check is switched on, every call through the gateway is
refused with 401 until the gateway sends the key.

Two changes in the gateway repo, mirroring the UC-15 lines:

- `gateway/secrets.conf.example` and the real `gateway/secrets.conf`: a
  second line, `set $uc2_gateway_key "...";`.
- `gateway/build_limits.py`, the `uc2` entry of `EXTRAS`:
  `'proxy_set_header Authorization "Bearer $uc2_gateway_key";'` in place of
  the empty header, then rerun the script so `conf/generated/uc2.conf` carries
  it, and reload nginx.

How the key is made differs from UC-15's. UC-15 keeps a hash and makes the
key per machine with `api.keys add`. UC-2 keeps the plain value in its `.env`:
whoever runs UC-2 generates one (`python scripts/chg033_gateway_key.py`
prints a fresh value), puts it in `GATEWAY_KEY` there, and hands the same
value to the gateway's `secrets.conf` out of band. It never goes in a
repository or in the browser. `GATEWAY_KEY_PREVIOUS` lets the two sides
change the key later without downtime.

Order on the day: gateway first (send the key; UC-2 ignores it while its
check is off), reload, then set `GATEWAY_KEY` in UC-2's `.env` and restart
UC-2. The reverse order refuses every call in between. Details in UC-2's
`docs/chg_033_gateway_key_check.md`.

## 7. The answer TASKLIST item 15 waits on: UC-2's in-process scheduler

TASKLIST item 15 (start scripts for Windows) has been paused since
2026-11-30 "waiting on Abeer's answer on UC-2's in-process scheduler (runs due
crawls, writes to the DB)", and the README's "what's not done yet" carries the
same note. This is that answer. Since CHG-035 (2026-12-14) the API process
runs crawls only when told to:
`API_SCHEDULER=on` in UC-2's `.env` starts the scheduler thread inside the
API process, `API_SCHEDULER=off` starts none, and the scheduler can run as
its own process with `python scheduler/scheduler.py`. For an installation
behind the gateway the intended layout is the API with `API_SCHEDULER=off`
and one scheduler process beside it, so a second API instance or a restart
never doubles a crawl. The start scripts need nothing more than that
variable and the second process. Details in UC-2's
`docs/chg_035_scheduler_off_switch.md` and README section 7.

## Verification after the changes

Signed in as an account holding `UC2.LIBRARY:VIEW` and `UC2.SYNC:EDIT`:

| Call through the gateway | Expected |
|---|---|
| `GET /crawlerapi/sync/scope` | 200, `{"set": false, ...}` on a fresh installation |
| `PUT /crawlerapi/sync/scope` `{"country":"Egypt","regulators":["Central Bank of Egypt (CBE)"]}` | 200, `keys: ["CBE"]`, `jobs_out_of_scope` listing every other job |
| `DELETE /crawlerapi/sync/scope` | 200, `cleared: true` |
| `PUT /crawlerapi/scheduler/jobs/monitor_cbe` `{"mode":"off"}` then `{"mode":"default"}` | 200 each; `GET /crawlerapi/scheduler/jobs` shows `source` as `app` then `config` |
| `GET /crawlerapi/regulations/<held id>/review` | 200 with `held` and `guard` |
| `GET /policyapi/health` as an administrator | 200 `{"status":"ok"}` |

Signed in as an account without `UC2.SYNC:EDIT`: the three writes answer 403
with the gateway's refusal body, and the Sync page shows them as read-only.
