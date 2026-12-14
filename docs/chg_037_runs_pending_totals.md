# CHG-037: pending totals on GET /runs

Change id CHG-037. Branch `feature/chg-037-runs-pending-totals`.

## Why

The suite's Overview tile "Updates to review" and the Update Queue's counts
summed the per-run pending counts of the newest 100 runs, because `GET /runs`
gave no figure for the whole list. With nine runs stored the sum is exact; once
more than 100 syncs have run it would silently stop at the page. The crawler's
`GET /metrics` holds the whole-library figure, but the gateway allows it only
with SUITE.HEALTH:VIEW, which a compliance officer does not hold. The run
listing, which every library reader may call, now carries the total itself.

## What changed

- `storage/run_store.py`: `pending_sql(where)` builds one GROUP BY over
  `run_changes` for the run ids the listing's own WHERE clause selects;
  `pending_totals(cur, where, args)` runs it and returns
  `{new, modified, deleted, runs}`; `list_runs` calls it with the same clause
  and arguments as the count and the page, and adds the block as `pending`.
- `apis/run_results_api.py`: the route's docstring describes the block. No new
  parameter, no new route.
- `tests/test_chg037_runs_pending_totals.py`: 9 checks on the SQL, the
  aggregation, the listing with a scripted cursor, and the route with the store
  replaced. No database.
- `README.md` section 10.

## Behaviour

- `pending` respects the listing's filters: `GET /runs?job=cbe` sums CBE's runs
  only; no filters, every run.
- `limit` and `offset` do not affect it.
- `runs` counts distinct runs with at least one pending change, so a queue can
  say "N syncs await review" without reading every page.
- A change type the store does not know is left out of the sum.

## Gateway

No change. `GET /runs` is already allowed under UC2.LIBRARY:VIEW; the response
only gains a field.

## Front end

The Overview's "Updates to review" tile and the Update Queue's counts read
`pending` when the API returns it and fall back to summing the page when it does
not, so the page works against an API copy from before this change.

## Verify

On a copy with runs stored:

    GET /runs?limit=1            -> pending sums every run, one run in the page
    GET /runs?job=zz_guard_test  -> pending sums that job's runs only
    GET /runs?state=failed       -> pending is all zeros when failed runs hold none

The three figures, added up, match the per-run `changes.*.pending` of every
page read together.
