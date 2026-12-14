# CHG-036: search, date range and sort on GET /regulations

Change id CHG-036. Branch `feature/chg-036-regulations-list-query`.

## Why

The Compliance Rule List in the suite's front end pages the library through
`GET /regulations` (limit and offset) with the country and regulator filters the
route already had. Its search box, published-date range and column sort worked
on the page in hand, because the route had no parameter for any of them. A
search for a word on page 1 could not find a record on page 4. The analysis
module's register routes already take a text query and page server-side; this
brings the library route to the same rule: a list the API pages, the API also
searches and sorts.

## What changed

- `apis/list_query.py` (new): pure helpers that turn `q`, `published_from`,
  `published_to`, `sort` and `order` into SQL fragments and parameters, and
  refuse values they cannot use with `ListQueryError`.
- `apis/pipeline_api.py`, `get_regulations`: the five parameters; validation
  first (a bad value is `422`, before any query); one `FROM regulations r LEFT
  JOIN compliancecategory cc` shared by the page query, the count and the
  per-country totals, so the search can see the folder title and the numbers
  agree; the total is summed from the per-regulator GROUP BY instead of a
  separate COUNT (one LIKE scan fewer); `ORDER BY` from `order_sql`; `position` on every row of the
  page; the `filters` object echoes the parameters; the Arabic cache key
  includes them.
- `tests/test_chg036_regulations_list_query.py`: 30 checks on the helpers and on the
  route's refusals, no database.
- `README.md` section 7.

## Behaviour

- The default call is unchanged: no parameters, `created_at` newest first.
- Rows with no value for the sort column come last whichever direction is
  asked, then `created_at` newest first breaks ties.
- `q` is matched literally: `%`, `_` and `[` are escaped before the LIKE.
- `published_to` is inclusive: the filter is "before the next day".
- `published_from` after `published_to` is refused rather than returning nothing.

## Gateway

No change. The route already exists in the gateway's uc2 rules; it only gains
query parameters.

## Front end

The rule list sends the search text (after a short pause in typing), the date
range and the sorted column to the route, and sorts the page it gets back by
`position`. The page-only filtering is gone; the note under the filters says
the search, range and sort cover every regulation matching the country and
regulator filters.
