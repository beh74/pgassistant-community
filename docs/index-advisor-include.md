# Index Advisor and covering indexes (`INCLUDE`)

The Index Advisor can suggest a covering variant of a B-tree index already used
by a query. A covering index keeps the search columns as keys and adds the
other columns required by the query with `INCLUDE`. In some cases, PostgreSQL
can then answer the query with an `Index Only Scan` without reading table
rows.

## How recommendations are evaluated

For each `Index Scan` found in a query plan, the Advisor:

1. Checks that the query has significant workload: at least 1,000 calls, 5
   seconds of total execution time, or 5 ms of mean execution time.
2. Checks that the index in use is a B-tree and reads its key columns and any
   existing `INCLUDE` columns.
3. Uses `pglast` to identify the table columns required by the query's result
   and operations.
4. Skips the recommendation if all columns are already covered, a compatible
   index already covers the query, or column references are ambiguous or use
   `SELECT *`.
5. Checks table statistics and estimates the size of the columns to add. It
   skips the recommendation if fewer than 50% of table pages are all-visible,
   the estimated payload exceeds 256 bytes per row, or the total estimated
   payload exceeds 64 MiB.

These thresholds are conservative safeguards. The payload estimate uses
average column widths and null fractions from `pg_stats`, along with
PostgreSQL's estimated row count. It is a lower-bound estimate of the added
payload, not the final on-disk index size.

## Output and limitations

A recommendation lists the columns to add with `INCLUDE`, the estimated
payload, and SQL to create the index concurrently (`CREATE INDEX
CONCURRENTLY`). It is marked for review: the Advisor does not create the index,
and the analyzed plan does not guarantee a performance improvement. An
index-only scan also depends on page visibility at execution time, parameter
selectivity, and the planner's choice.

Adding columns increases index size and write costs. When available, the
Advisor displays the table's HOT update ratio to help assess this trade-off.
Ambiguous references and queries using `SELECT *` are skipped to avoid
producing an incomplete list of columns.

The `INCLUDE` feature is available starting with PostgreSQL 11. The Query
Index Advisor analyzes queries using generic plans and requires PostgreSQL 16
or later.
