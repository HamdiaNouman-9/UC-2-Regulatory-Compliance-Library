"""Search, published-date range and sort for GET /regulations (CHG-036).

The list is paged by limit and offset, so anything the page does to its rows
(search, date range, sort) only ever saw one page. These helpers turn the
query parameters into SQL fragments so the database applies them across every
row before paging. Pure functions: no database, so they are tested directly.

    q               text, matched case-insensitively (SQL Server LIKE) against
                    the title, reference number, reference key, regulator,
                    folder title and stored category
    published_from  ISO date; rows published on or after it
    published_to    ISO date; rows published on or before it
    sort            one of SORT_COLUMNS; created_at when unset
    order           asc or desc; desc when unset

A missing value (NULL published date, empty title) sorts after every real value
in either direction, so a date sort never hides a third of the library behind
its blank rows. Ties fall back to created_at, newest first.
"""
from datetime import date, timedelta
from typing import List, Optional, Tuple

Q_MAX = 200
ORDERS = ("asc", "desc")

PUBLISHED = "TRY_CONVERT(DATETIME, r.published_date, 103)"
CREATED = "TRY_CAST(r.created_at AS DATETIME)"

SORT_COLUMNS = {
    "created_at": CREATED,
    "published_date": PUBLISHED,
    "title": "r.title",
    "regulator": "r.regulator",
    "reference_no": "NULLIF(COALESCE(NULLIF(r.reference_no, ''), r.ref_key), '')",
    "category_title": "cc.title",
}

SEARCH_COLUMNS = ("r.title", "r.reference_no", "r.ref_key", "r.regulator", "cc.title", "r.category")


class ListQueryError(ValueError):
    """A parameter the caller sent cannot be used; the message says why (HTTP 422)."""


def parse_date(value: Optional[str], name: str) -> Optional[date]:
    if value is None or not str(value).strip():
        return None
    try:
        return date.fromisoformat(str(value).strip())
    except ValueError:
        raise ListQueryError(f"{name} must be a date written YYYY-MM-DD, not {value!r}")


def like_pattern(q: str) -> str:
    """A LIKE needle that matches the text literally: the three LIKE wildcards are bracketed."""
    escaped = q.replace("[", "[[]").replace("%", "[%]").replace("_", "[_]")
    return f"%{escaped}%"


def search_clause(q: Optional[str]) -> Tuple[Optional[str], list]:
    text = (q or "").strip()
    if not text:
        return None, []
    if len(text) > Q_MAX:
        raise ListQueryError(f"q is longer than {Q_MAX} characters")
    needle = like_pattern(text)
    clause = "(" + " OR ".join(f"{column} LIKE ?" for column in SEARCH_COLUMNS) + ")"
    return clause, [needle] * len(SEARCH_COLUMNS)


def date_clauses(published_from: Optional[str], published_to: Optional[str]) -> Tuple[List[str], list]:
    start = parse_date(published_from, "published_from")
    end = parse_date(published_to, "published_to")
    if start and end and start > end:
        raise ListQueryError("published_from is after published_to")
    clauses: List[str] = []
    params: list = []
    if start:
        clauses.append(f"{PUBLISHED} >= ?")
        params.append(start.isoformat())
    if end:
        # on or before `end`: strictly before the next day, so the whole day counts
        clauses.append(f"{PUBLISHED} < ?")
        params.append((end + timedelta(days=1)).isoformat())
    return clauses, params


def list_filters(q: Optional[str], published_from: Optional[str], published_to: Optional[str]) -> Tuple[List[str], list]:
    """WHERE fragments (without the keyword) and their parameters, in order."""
    clauses: List[str] = []
    params: list = []
    clause, needles = search_clause(q)
    if clause:
        clauses.append(clause)
        params.extend(needles)
    more, dates = date_clauses(published_from, published_to)
    clauses.extend(more)
    params.extend(dates)
    return clauses, params


def order_sql(sort: Optional[str], order: Optional[str]) -> str:
    key = (sort or "created_at").strip().lower()
    direction = (order or "desc").strip().lower()
    if key not in SORT_COLUMNS:
        raise ListQueryError(f"sort must be one of {', '.join(SORT_COLUMNS)}, not {sort!r}")
    if direction not in ORDERS:
        raise ListQueryError(f"order must be asc or desc, not {order!r}")
    expr = SORT_COLUMNS[key]
    tie = "" if key == "created_at" else f", {CREATED} DESC"
    return f" ORDER BY CASE WHEN {expr} IS NULL THEN 1 ELSE 0 END, {expr} {direction.upper()}{tie}"
