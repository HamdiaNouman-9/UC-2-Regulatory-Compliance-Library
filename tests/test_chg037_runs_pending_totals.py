"""CHG-037: GET /runs carries the pending totals over every run its filters match.

A client that wants "changes awaiting review" used to sum the per-run counts of
the page it fetched, so the figure stopped at the page's limit. The listing now
runs one more GROUP BY over run_changes for the whole filtered set and returns
it as `pending`. The SQL builder and the aggregation are checked on their own;
the listing is checked with a cursor that answers its five statements; the
route with FastAPI's test client and the store replaced. No database.
"""
import os
import sys

from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from apis.pipeline_api import app  # noqa: E402
from storage import run_store  # noqa: E402


# ---- the SQL ------------------------------------------------------------------

def test_pending_sql_counts_pending_rows_of_the_filtered_runs_by_type_and_run():
    sql = run_store.pending_sql("job = ?")
    assert sql.startswith("SELECT change_type, run_id, COUNT(*) FROM run_changes")
    assert "decision = 'pending'" in sql
    assert "run_id IN (SELECT run_id FROM run_results WHERE job = ?)" in sql
    assert sql.endswith("GROUP BY change_type, run_id")


def test_pending_sql_takes_the_listing_clause_as_it_is():
    assert "WHERE 1=1)" in run_store.pending_sql("1=1")
    assert "WHERE state = ? AND alert_level = ?)" in run_store.pending_sql("state = ? AND alert_level = ?")


# ---- the aggregation ----------------------------------------------------------

class PendingCursor:
    def __init__(self, rows):
        self.rows = rows
        self.executed = []

    def execute(self, sql, *args):
        self.executed.append((" ".join(sql.split()), args))

    def fetchall(self):
        return list(self.rows)


def test_totals_sum_by_type_and_count_distinct_runs():
    cur = PendingCursor([("new", 27, 2), ("new", 26, 3), ("modified", 26, 1), ("deleted", 25, 4)])
    assert run_store.pending_totals(cur, "1=1", []) == {"new": 5, "modified": 1, "deleted": 4, "runs": 3}


def test_totals_are_zero_with_no_pending_rows():
    assert run_store.pending_totals(PendingCursor([]), "1=1", []) == {"new": 0, "modified": 0, "deleted": 0, "runs": 0}


def test_totals_ignore_a_type_the_store_does_not_know():
    cur = PendingCursor([("renamed", 9, 7), ("new", 9, 1)])
    assert run_store.pending_totals(cur, "1=1", []) == {"new": 1, "modified": 0, "deleted": 0, "runs": 1}


def test_totals_pass_the_filter_arguments_through():
    cur = PendingCursor([])
    run_store.pending_totals(cur, "job = ? AND state = ?", ["cbe", "finished"])
    (sql, args), = cur.executed
    assert args == ("cbe", "finished")
    assert "WHERE job = ? AND state = ?)" in sql


# ---- the listing --------------------------------------------------------------

class ListingCursor:
    """Answers the listing's statements: table creation, the count, the page, the
    per-run counts and the pending totals. Three runs exist; the page asked for
    holds one."""

    def __init__(self):
        self.executed = []
        self._rows, self._one = [], None

    def execute(self, sql, *args):
        flat = " ".join(sql.split())
        self.executed.append((flat, args))
        if flat.startswith("SELECT COUNT(*) FROM run_results"):
            self._one = (3,)
        elif "FROM run_results WHERE" in flat and "OFFSET" in flat:
            self._rows = [(27, "cbe", "CBE", "finished", None, None, 2.0, None, None, "info", "[]")]
        elif "GROUP BY run_id, change_type, decision" in flat:
            self._rows = [(27, "new", "pending", 2), (27, "new", "accepted", 3)]
        elif "GROUP BY change_type, run_id" in flat:
            self._rows = [("new", 27, 2), ("new", 26, 4), ("modified", 25, 1)]
        else:
            self._rows = []

    def fetchone(self):
        return self._one

    def fetchall(self):
        return list(self._rows)


class ListingConn:
    def __init__(self, cur):
        self.cur = cur

    def cursor(self):
        return self.cur

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class ListingRepo:
    def __init__(self, cur):
        self.cur = cur

    def _get_conn(self):
        return ListingConn(self.cur)


def test_listing_sums_pending_over_every_matching_run_not_the_page():
    cur = ListingCursor()
    out = run_store.list_runs(ListingRepo(cur), limit=1)
    assert out["total"] == 3 and len(out["runs"]) == 1
    assert out["runs"][0]["changes"]["new"] == {"total": 5, "pending": 2}
    assert out["pending"] == {"new": 6, "modified": 1, "deleted": 0, "runs": 3}


def test_listing_applies_the_same_filters_to_the_pending_totals():
    cur = ListingCursor()
    run_store.list_runs(ListingRepo(cur), job="cbe", state="finished", limit=1)
    pending = [(sql, args) for sql, args in cur.executed if "GROUP BY change_type, run_id" in sql]
    assert len(pending) == 1
    sql, args = pending[0]
    assert "WHERE 1=1 AND job = ? AND state = ?)" in sql
    assert args == ("cbe", "finished")


# ---- the route ----------------------------------------------------------------

def test_route_returns_the_pending_block_the_store_built(monkeypatch):
    seen = {}

    def fake_list_runs(repo, **kw):
        seen.update(kw)
        return {"total": 0, "limit": kw["limit"], "offset": kw["offset"], "runs": [],
                "pending": {"new": 0, "modified": 0, "deleted": 0, "runs": 0}}

    monkeypatch.setattr(run_store, "list_runs", fake_list_runs)
    r = TestClient(app).get("/runs?limit=1&job=cbe")
    assert r.status_code == 200
    assert r.json()["pending"] == {"new": 0, "modified": 0, "deleted": 0, "runs": 0}
    assert seen["job"] == "cbe" and seen["limit"] == 1
