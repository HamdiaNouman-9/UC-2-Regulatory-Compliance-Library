# CHG-033: calls to the library API must come through the suite gateway (2026-12-10)

Branch `feature/chg-033-gateway-key-check`, from `main` at ae751ba.
Use case UC-02. Register row CHG-033, dated 2026-12-10.

## What was wrong

Since 2026-12-09 the suite's front end reaches this API only through the
suite gateway, which checks the sign-in cookie, the route's permission and
the rate limit, and forwards the call with the person's identity in headers
(`X-User-ID`, `X-User-Roles`, and so on). The API trusted those headers but
had no way to tell whether a call had actually been through the gateway:
anything that reached port 8000 was served, headers or not. The protection
was placement only. Anyone on the network who could reach the port skipped
every gateway check and could start crawls, set versions active, release or
reject held rows and delete analyses.

Of the three services behind the gateway only UC-15 verified its caller: it
answers only calls carrying `Authorization: Bearer <key>` with a key it knows,
and the gateway adds that header from its secrets file. UC-2 and UC-108 did
not. For UC-2 the gateway even strips the header
(`proxy_set_header Authorization ""` in `gateway/build_limits.py`).

Measured 2026-12-10 on this laptop, every service running and the gateway on
8080, before the change:

| call | answer |
|---|---|
| `GET /regulations?limit=1` straight to port 8000, no sign-in, no header | 200 |
| `POST /trigger/regulators` straight to port 8000 | accepted |
| the same two through the gateway with no sign-in | 401 from the gateway |

## The change

1. **`apis/gateway_key.py`** (new). One HTTP middleware. When keys are
   configured, every request except `GET /health` must carry
   `Authorization: Bearer <key>` equal to one of them (constant-time compare,
   `hmac.compare_digest`); otherwise 401 with the usual `{"detail": ...}`
   body and `WWW-Authenticate: Bearer`. The refusal is logged with method,
   path and caller address; the key presented is never logged. With no key
   configured the check is off and a warning says so at start-up.
2. **Two keys**, `GATEWAY_KEY` and `GATEWAY_KEY_PREVIOUS`, read from `.env`
   at start-up, blanks dropped. The second exists for rotation: the new key
   goes in as current and the old one as previous, the API is restarted, the
   gateway is changed, then the previous one is removed. No window in which
   one side has a key the other refuses.
3. **`apis/pipeline_api.py`**: two lines, the import and
   `gateway_key.install(app)`. Placed inside the CORS middleware (added last,
   so outermost: a browser preflight is still answered) and outside the
   request counter, so a refused call is logged, not counted against a route
   in `/metrics`. The review router (`run_results_api`) is included in the
   same app, so it is behind the check too.
4. **`scripts/chg033_gateway_key.py`**: prints a new key
   (`secrets.token_urlsafe(32)`). The value goes in exactly two places, the
   API's `.env` and the gateway's secrets file.
5. **README** sections 1 and 6 and the security note in section 2.

**Fix, 2026-12-15** to `apis/gateway_key.py` (found by the gateway owner's security test, report §3): the suite starts this API with uvicorn's `--root-path /crawlerapi`, under which the request path arrives as `/crawlerapi/health`, so the open-path check compared the wrong string and a monitoring probe without the key got 401. The check now compares the path with the root path removed (`app_path`). Nothing was exposed; every other route behaved as intended.

Live, 2026-12-15, a copy of the API on port 8001 with a test key and `--root-path /crawlerapi`: `GET /health` without a key 200; `GET /regulations` 401 without the key, 200 with it; `GET /metrics` without a key 401.

Nothing else changes: no route, no model, no database access, no front-end
change. The front end's calls already go through the gateway, which will add
the header for it.

## What stays open and why

- `/health` returns the database's reachability and a timestamp, no data.
  Host monitoring probes it without a key, as it does for UC-15.
- The bundled web page at `/` (`web/`) calls this API directly from the
  browser, with no gateway in the path. With the check on, its calls are
  refused. The suite's own front end is the user interface; the bundled page
  remains usable with the check off (a developer's own copy) or by serving
  it through the gateway. This is by design, not an omission: the bundled
  page holding the key would put the key in a browser.
- `/docs` and `/openapi.json` are behind the check as well. The gateway does
  not list them, so they were already unreachable through it.
- The gateway's `auth_request` identity headers are still trusted as sent.
  The key proves the call came through the gateway; the gateway is what sets
  those headers, so the two together close the gap. A key in the browser
  would reopen it, which is why neither the front end nor the bundled page
  ever receives it.

## Release order

1. This change, with no `GATEWAY_KEY` set. The warning at start-up is the
   reminder. Nothing refuses anything yet.
2. The gateway owner: `set $uc2_gateway_key "..."` in `gateway/secrets.conf`
   (and its example), and in `gateway/build_limits.py` the `uc2` entry of
   `EXTRAS` becomes
   `proxy_set_header Authorization "Bearer $uc2_gateway_key";` in place of
   the empty value; rerun the script, `nginx -t`, reload. Their repository,
   their change.
3. The same value as `GATEWAY_KEY` in this API's `.env`, restart. The log
   says `gateway key check ON (1 key)`.
4. Check: a call straight to the port answers 401; the front end, through
   the gateway, is unchanged.

The same shape is open to the policy module (UC-108); that is its
developer's change.

## Verified

- `tests/test_chg033_gateway_key.py`: 27 tests, no database. Reading the
  configuration (order, blanks, unset, process environment); the header
  (scheme case, Basic, bare value, empty); the compare (current, previous,
  prefix, longer, empty); on a small app: no header, wrong key, wrong
  scheme, current and previous key, writes, `/health` open (also under
  `--root-path /crawlerapi`), unknown path refused before routing, check off with no key and its warning, no warning
  when on, refusal logged without the key, keys changed after install; on
  the real API object: the check is installed, the root route refuses and
  serves by key.
- Live, 2026-12-10, two copies of the API from this branch: port 8001 with
  `GATEWAY_KEY=test-current-key` and `GATEWAY_KEY_PREVIOUS=test-previous-key`,
  port 8000 with neither.

  | call to 8001 (check on) | answer |
  |---|---|
  | `GET /regulations?limit=1`, no header | 401, `WWW-Authenticate: Bearer`, detail text |
  | `Authorization: Bearer wrong` | 401 |
  | `Authorization: Bearer test-current-key` | 200 |
  | `Authorization: Bearer test-previous-key` | 200 |
  | `Authorization: Basic test-current-key` | 401 |
  | `GET /health`, no header | 200 |
  | `GET /metrics`, no header | 401 |
  | `POST /trigger/regulators`, no header | 401 |
  | log | `refused GET /regulations from 127.0.0.1: no valid gateway key` |

  | call to 8000 (check off) | answer |
  |---|---|
  | start-up log | `GATEWAY_KEY is not set: the gateway key check is OFF ...` |
  | `GET /regulations?limit=1`, no header | 200 |
  | through the gateway after sign-in, `/crawlerapi/regulations?limit=1` | 200 |

- Full suite on the branch, 2026-12-10: 34 failed / 936 passed / 2 skipped /
  32 errors; the same failing and erroring names as the main baseline
  recorded at the integration merge (35 / 909 / 32) minus the DOMPurify hash
  test that ae751ba fixed, plus the 26 new passes. Figures and the comparison
  in `docs/chg_033_handoff_2026-12-10.md`.
