"""CHG-036: search, published-date range and sort on GET /regulations.

The helpers in apis/list_query.py are pure, so the SQL they build is checked
directly. The route is checked through FastAPI's test client for the part that
needs no database: a bad parameter is refused with 422 before any query runs.
"""
import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from apis import list_query as lq  # noqa: E402
from apis.pipeline_api import app  # noqa: E402


# ---- search ------------------------------------------------------------------

def test_no_search_text_means_no_clause():
    assert lq.search_clause(None) == (None, [])
    assert lq.search_clause("   ") == (None, [])


def test_search_matches_every_listed_column_with_the_same_needle():
    clause, params = lq.search_clause("basel")
    assert clause.count("LIKE ?") == len(lq.SEARCH_COLUMNS)
    for column in lq.SEARCH_COLUMNS:
        assert f"{column} LIKE ?" in clause
    assert params == ["%basel%"] * len(lq.SEARCH_COLUMNS)


def test_search_is_literal_the_wildcards_are_bracketed():
    assert lq.like_pattern("100%_[a]") == "%100[%][_][[]a]%"


def test_search_text_too_long_is_refused():
    with pytest.raises(lq.ListQueryError):
        lq.search_clause("x" * (lq.Q_MAX + 1))


# ---- dates -------------------------------------------------------------------

def test_date_range_is_inclusive_on_both_ends():
    clauses, params = lq.date_clauses("2026-01-01", "2026-01-31")
    assert clauses == [f"{lq.PUBLISHED} >= ?", f"{lq.PUBLISHED} < ?"]
    assert params == ["2026-01-01", "2026-02-01"]   # the whole of the 31st counts


def test_one_sided_ranges():
    assert lq.date_clauses("2026-01-01", None) == ([f"{lq.PUBLISHED} >= ?"], ["2026-01-01"])
    assert lq.date_clauses(None, "2026-01-01") == ([f"{lq.PUBLISHED} < ?"], ["2026-01-02"])
    assert lq.date_clauses(None, None) == ([], [])


@pytest.mark.parametrize("bad", ["01/02/2026", "2026-13-01", "yesterday", "2026-1-1x"])
def test_a_date_not_written_as_iso_is_refused(bad):
    with pytest.raises(lq.ListQueryError):
        lq.parse_date(bad, "published_from")


def test_a_range_that_ends_before_it_starts_is_refused():
    with pytest.raises(lq.ListQueryError):
        lq.date_clauses("2026-02-01", "2026-01-01")


# ---- sort --------------------------------------------------------------------

def test_default_sort_is_created_at_newest_first():
    assert lq.order_sql(None, None) == f" ORDER BY CASE WHEN {lq.CREATED} IS NULL THEN 1 ELSE 0 END, {lq.CREATED} DESC"


@pytest.mark.parametrize("key", list(lq.SORT_COLUMNS))
def test_every_sort_column_puts_missing_values_last_and_breaks_ties_by_created_at(key):
    sql = lq.order_sql(key, "asc")
    expr = lq.SORT_COLUMNS[key]
    assert sql.startswith(f" ORDER BY CASE WHEN {expr} IS NULL THEN 1 ELSE 0 END, {expr} ASC")
    if key != "created_at":
        assert sql.endswith(f", {lq.CREATED} DESC")


def test_sort_and_order_are_case_insensitive():
    assert lq.order_sql("Title", "ASC") == lq.order_sql("title", "asc")


@pytest.mark.parametrize("sort,order", [("id", "asc"), ("document_html", "desc"), ("title", "up"), ("title; DROP TABLE", "asc")])
def test_an_unknown_sort_or_order_is_refused(sort, order):
    with pytest.raises(lq.ListQueryError):
        lq.order_sql(sort, order)


# ---- all together ------------------------------------------------------------

def test_list_filters_combine_search_then_dates_in_parameter_order():
    clauses, params = lq.list_filters("aml", "2025-01-01", "2025-12-31")
    assert len(clauses) == 3 and clauses[0].startswith("(") and clauses[1].startswith(lq.PUBLISHED)
    assert params == ["%aml%"] * len(lq.SEARCH_COLUMNS) + ["2025-01-01", "2026-01-01"]


# ---- the route refuses bad values before touching the database --------------

client = TestClient(app)


@pytest.mark.parametrize("query", [
    "sort=id", "order=sideways", "published_from=01/01/2026", "published_to=2026-02-30",
    "published_from=2026-02-01&published_to=2026-01-01",
])
def test_route_answers_422_for_a_bad_list_parameter(query):
    r = client.get(f"/regulations?{query}")
    assert r.status_code == 422, r.text


def test_route_answers_422_for_search_text_over_the_limit():
    r = client.get("/regulations?q=" + "x" * 201)
    assert r.status_code == 422
