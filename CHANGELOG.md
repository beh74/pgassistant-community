## [4.2.2] - 2026-12-17

- Prevent nested `EXPLAIN` statements in Rank Queries, Query Activities and Query Analyze (#24).
- Show the PostgreSQL error message and SQLSTATE code when generic plan generation fails.
- Display boolean values as `TRUE` and `FALSE` in Query Analyze suggestions and Table Advisor statistics.

## [4.2.1] - 2026-12-13

- Fix dark-mode rendering in the LLM chat, Mermaid graphs.
- Add PDF export for LLM chat conversations, including the initial prompt and visible thinking output.
- Document recommended parameters for selected LLMs.
- Include table and column statistics in table design LLM prompts.


## [4.2] - 2026-12-11

- This release focuses on LLM usage, introducing a chat-style interface and configurable LLM-specific settings.
- I will document Qwen 4 usage : what specific parameter you should use with the new Qwen 4 model.

## [4.1] - 2026-12-05

- Implement Feature request: logout button & move multi-db option #23
- Database connexion : Encode passwords with reserved characters such as @, /, ?, #, or % when the password is part of the URI
- Add a Docker Compose deployment with HAProxy; see [pgAssistant behind HAProxy](docker-compose/behind_a_proxy/README.md).
- Table advisor : add table statistics from pg_stat_all_tables
- Index Advisor: identify opportunities to add `INCLUDE` columns to an already-used B-tree index, estimate the added payload size, and show the SQL for review when an index-only scan may be possible.

## [4.0] - 2026-11-08

- Refresh the visual identity with new logos, favicons, and consistent styling across the application.
- Add light, dark, and system appearance modes with saved preferences.
- Streamline Dashboard, Global Advisor, Executive Plan, Index Advisor, and cache views with clearer priorities, compact cards, and easier access to details and SQL.
- Improve Dashboard workload rankings, missing-statistics handling, and table-size shares in database and cluster views.
- Executive Plan history: expose persistent recommendations alongside new, modified, and corrected findings.
- Fix workload average-time changes to reflect consecutive intervals while retaining shared-query comparisons separately.
- Update documentation screenshots to match the new interface.

## [3.8.8] - 2026-11-02

- Dashboard design refactoring
- Remove obsolete pages and unused modules, functions, and navigation links.

## [3.8.7] - 2026-10-31

- pgTune: update tuning rules to follow the newer upstream pgTune algorithm, including data-size input in the UI and APIs, revised maintenance memory, and additional PostgreSQL recommendations. Keep LZ4 compression and I/O method changes commented out in Docker Compose and generated SQL pending compatibility checks.
- pgTune: Add a Huge Pages recommandation  
- pgTune: Add a postgresql.conf Tab to dislay a recommended postgresql.conf file

## [3.8.6] - 2026-10-26

### Bug fixes

- Automatically initialize `pg_stat_statements` when an advisor needs statistics and the extension is missing from the database used to read them. Loading the module through `shared_preload_libraries` does not create the extension in each database; pgAssistant now runs `CREATE EXTENSION IF NOT EXISTS pg_stat_statements;` before retrying the catalog lookup. This fixes Executive Plan / Parameter Advisor failures during Collector runs when the module is loaded but the extension has not been initialized. Existing installations are left unchanged. If the connection is read-only or the role lacks permission to create the extension, pgAssistant returns an explicit error so an administrator can initialize it manually.

## [3.8.5] - 2026-10-19

## Bug fixes

- Collector API: filter ranked queries by the database specified in `db_uri`, preventing cross-database results.
- Rank Queries / Workload Insights: exclude invalid chart values, keep axes non-negative, and show percentage changes in query history tooltips.
- Workload Insights: preserve gaps in timeline charts and support keyboard selection of measurements.
- Database explorer: wrap long index names and keep the Details action visible while scrolling.


## [3.8.4] - 2026-10-05

## Bug fixes

- pgTune: align the maximum memory accepted in MB with the existing 9999 GB limit (10,238,976 MB), allowing automatically detected Docker/host memory above 9999 MB while preserving the 512 MB minimum.

- Workload Insights: measure calls and call-weighted execution time between consecutive collections, excluding new, missing, ambiguous and reset counters. Compare intervals on a shared query population, expose coverage, duration and calls/minute, and preserve comparisons across period filters. First collections are baselines, not historical activity. The Collector API is unchanged.

## [3.8.3] - 2026-10-04

- Index Advisor : use pg_last in fuction parse_simple_filter_predicates for better filter parsing.
- Correct Issue 22 : https://github.com/beh74/pgassistant-community/issues/22
- DB Design : add Generate PDF Report
- api v2 : add a route to generate the executive plan PDF Report (/api/v2/executive-plan/report.pdf) 

## [3.8.2] - 2026-09-20

- Index Advisor: improve alternative index recommendations for existing indexed paths, including generic bitmap plans and cumulative scan costs across execution loops.
- Support null checks, simple `IN`/`ANY` filters, quoted identifiers, and partial `AND` analysis with review-only recommendations.
- Report the index used by bitmap scans and avoid generated index-name collisions with known table indexes.
- Centralize index advisor thresholds

## [3.8.1] - 2026-09-16

- Add session-independent `POST /api/v2/pgtune` and `POST /api/v2/executive-plan` endpoints, optional Bearer authentication via `PGA_API_TOKEN`, Swagger UI at `/api/v2/docs`, and an API integration guide.
- Reorganize navigation into collapsible Advisors, Query activity, Database explorer, and Settings menus, with direct access to Dashboard, Executive Plan, and Workload Insights.
- Compact the connected-database panel and connection page, including expandable connection details on desktop and mobile.
- Collector target selection: test the connection currently entered in the form, honor the URI, refresh matching targets when opening the Collector tab, and save the selection when connecting.

## [3.8.0] - 2026-09-09

# Change Log

- Implement **Workload Insights** !
- Review executive plan history : let the user clik on one point to display the diffrences from previous collection.
- Persist the detected PostgreSQL version and important tuning settings in Executive Plan payloads so Collector workload correlations can automatically flag upgrades and configuration changes.
- Clamp pgTune worker and parallel-worker settings to the supplied CPU count, including one- and two-CPU instances.
- Accept PostgreSQL beta, release-candidate, and development version strings such as `19beta3` across version analysis and pgTune, including PostgreSQL 19 parameter generation, and report unreleased branches as review-only instead of failing.

## [3.7.0] - 2026-09-02

## Improvements

- Add Collector-backed history for Executive Plan recommendations and per-query execution metrics.
- Add Rank Queries workload evolution using Collector snapshots, with activity-normalized charts and call-weighted gains and regressions.

## Bug fixes

- Fix docker image image CVE(s)

## [3.6.5] - 2026-08-11

## Improvements

- pgTune: add `/api/v1/pgtune/resources` to detect the CPU count, memory limit, and environment visible to the PostgreSQL server process, including cgroup v1/v2 limits and Docker, Kubernetes, Podman, LXC, virtual machines, cgroup-constrained services, and host environments.
- pgTune: add a **Detect** action to the pgTune form to populate CPU and memory automatically and display the detected environment.
- Parameter Advisor: calculate a pgTune baseline from automatically detected CPU and memory, using **Web application** and **SSD** as the default workload and storage assumptions.
- Executive Plan: include the consolidated pgTune recommendation in the PostgreSQL parameter-tuning phase, with explicit pgTune provenance, detected resources, assumptions, and restart requirements.

## Bug fixes

- pgTune: clarify when resource detection may be unavailable because the connected PostgreSQL role cannot read the required Linux system files.
- pgTune: replace Bash associative arrays in `pgtune.sh` so parallel-worker recommendations also work with Bash 3 on macOS.

## [3.6.4] - 2026-08-10

- LLM settings: add an explicit opt-in to bypass SSL certificate verification for trusted internal endpoints using self-signed certificates.
- LLM settings: expose safe upstream HTTP, timeout, and response-format errors when model discovery fails, and accept providers returning a single model object.

## [3.6.3] - 2026-08-09

## Improvements

- Query activity: display an immediate waiting page while `pg_stat_statements` entries are loaded, parsed, filtered, and prepared for display.
- Query activity: add a **By table** tab grouping statement counts, calls, processed rows, and execution time by physical relation and operation type (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, or `OTHER`).
- Query activity: add a per-table zoom action that opens the Statements tab filtered to the selected physical relation.
- Query activity: add a Graph tab showing workload tables, PK/FK relationships, query-used columns, and relative total execution time as a color scale.
- DB Design: enrich the LLM schema digest with the top 20 tables by `pg_stat_statements` calls, including workload metrics grouped by statement type, and display a waiting state during LLM analysis.
- Executive Plan: optionally include the LLM-generated DB Design analysis in the PDF report, with native rendering for Markdown headings, lists, emphasis, links, and SQL code blocks.
- Table Advisor: add an on-demand table and column workload modal backed by a pglast API, with statement, call, execution-time, and SQL-context metrics.
- Table Advisor: display the internal column role `projection` as the DBA-friendly `SELECT` label, with a concise explanation.
- Table Advisor: add a Column Statistics modal backed by a `pg_stats` API, with readable planner metrics and a dropdown limited to the ten most common values.
- Global Advisor: identify the tables responsible for significant PostgreSQL buffer-cache misses, with volume, read-share, and observation-age safeguards.
- Executive Plan: schedule buffer-cache investigation as an OPS validation task after schema, query, and index improvements.

## Bug fixes

- Query activity: merge qualified and unqualified references when they resolve to one physical relation, and exclude PostgreSQL internal relations from statement and per-table views.
- Docker image: optimize Docker image size


## [3.6.2] - 2026-08-08

## Improvements

- Table Advisor: add a fillfactor advisor based on the effective table fillfactor and PostgreSQL update statistics, including HOT updates, non-HOT updates, HOT ratio, confidence, and a controlled recommendation.
- Table Advisor : add a menu to see all queries relative to a table.
- Table Advisor: add a compact, color-coded icon action bar for RFC checks, convention checks, index statistics, related queries, and Tetris, with hover labels and accessible names.
- Query analysis: use PostgreSQL's native grammar through `pglast` as the primary parameter-to-column parser, with support for casts, `IN`, `BETWEEN`, reversed predicates, aliases, subqueries, `UPDATE` assignments, and `INSERT` values.

## Bug fixes

- Table Advisor: classify large tables with exactly zero dead tuples as `NO_BLOAT` instead of incorrectly displaying `Low bloat`.
- Query activity: preserve schema-qualified table names and match table filters by parsed relation rather than by approximate SQL text or an unqualified name.
- Query activity: exclude CTE aliases from the displayed list of physical tables and avoid false matches between same-named tables in different schemas.

## [3.6.1] - 2026-08-04

## Improvements

- Add Executive Plan PDF reporting with DEV and/or OPS audience filtering, pgAssistant branding, ordered work packages, advisor source badges, maintenance information, and executable SQL commands.

## Bug fixes

- Fix first-start LLM configuration: initialize empty persisted settings from non-empty environment variables instead of overwriting the container configuration with blank values.

## [3.6.0] - 2026-08-03

## Improvements

- Add Executive plan : Consolidated and ordered implementation plan built from Global Advisor, Index Advisor, Parameter Advisor, and Autovacuum Tuning.
- Autovacuum tuning : change default from 7 days to 30 days 

## Bug fixes

- Fix Parameter Advisor in multi-database mode: read `pg_stat_statements` from the monitoring database, filter statistics for the selected database, and generate query plans on that selected database.

## [3.5.2] - 2026-08-02

## Bug fixes

- Fix Multidatabase DDL tools: use the selected active database for query analysis, LLM table helpers, DDL generation, and Tetris
- Fix duplicate index detection: report a redundant non-unique index covered by a unique index even when the redundant index has recorded scans

## Improvements

- Add a partially duplicate low-usage index advisor to identify wider indexes whose leading columns are already covered by a narrower index
- Add Executive Plan to consolidate, group, assign, and order recommendations from Global, Index, Parameter, and Autovacuum advisors
- Add an About dialog with the pgAssistant version, project information, documentation, and a GitHub link.

## [3.5.1] - 2026-07-31

## Bug fixes

- Fix Multidatabase: Make the dropdown sorted by dbname #19
- Fix mermaid size limit : Maximum text size in diagram exceeded #18
- Fix global advisor / Abnormally long-running transaction : Multidatabase: Abnormally long-running transaction not limited to selected database #20
- Fix Multidatabase dashboard: read pg_stat_statements from the monitoring database and show a warning when unavailable #17
- Fix Dockerfile exposed port: align EXPOSE with the Gunicorn and Docker Compose port 5005

## Improvements

- Database connection form: organize general settings and connection options into separate tabs

## [3.5.0] - 2026-07-28

## Improvements

- Multi database mode : added a bouton to list and analyse all databases in your postgres instance

- Autovacuum tuning : Analyse all tables and autovacuum parameters, executing analyse, vacuum and alter table

## [3.4.5] - 2026-07-26

## Bug fixes

On database connexion, pgAssistant checks pg_catalog.pg_extension : if you use pgAssistant with a read only role.

## [3.4.4] - 2026-07-19

## Improvements

- Global advisor : added a new advisor : Abnormally long-running transaction. pgAssistant will recommand to run pg_terminate_backend and change idle_in_transaction_session_timeout or/and transaction_timeout.

- Dababase report API : review report by using query ranking, global advisor and index advisor


## [3.4.3] - 2026-07-18

## Improvements

- Favicon design

## Bug fixes

- https://github.com/beh74/pgassistant-community/issues/10
- https://github.com/beh74/pgassistant-community/issues/12


## [3.4.2] - 2026-07-07

## Improvements

- Global Advisor: table names now open the table index statistics view when schema and table information are available.
- Global Advisor: existing indexes targeted by index cleanup recommendations now open the same index statistics zoom used by the query Index Advisor.

## Bug fixes

- Index Advisor: fixed composite index column ordering when PostgreSQL reports negative `n_distinct` values. Negative values are now interpreted as a fraction of table rows before comparing column cardinality.


## [3.4.1] - 2026-07-05

## Bug fixes

- Fixed potential `bigint out of range` errors in table health, table size, and Global Advisor queries on very large databases.
See Bug report: [bigint out of range #9](https://github.com/beh74/pgassistant-community/issues/9)


## [3.4] - 2026-06-28

## Improvements

- Table advisor: improved support for PostgreSQL partitioned tables by listing partition parents as logical tables instead of showing each child partition as an independent table.
- Table advisor: aggregates row counts, dead tuples, table size, index size, and bloat indicators across partition trees.
- Database schema LLM analysis: improved partitioned table handling in the compact schema digest, including partition counts and aggregated table statistics.
- Query table statistics: resolves partition children back to their root table before building LLM query context.
- Parameter advisor: added workload analysis for PostgreSQL 16+ generic plans from `pg_stat_statements`, with temp/cache/plan signals and pgTune-style parameter recommendations : experimental feature.
- Index advisor : Runs PostgreSQL generic plans for the top ranked queries, then checks whether safe index recommendations are available.

## [3.3] - 2026-06-28

## Improvements

- LLM Settings: added editable prompt templates for table RFC/standards analysis and SQL naming convention checks.
- Index API: added database-wide user index statistics endpoints:
  - `/api/v1/database_indexes_stats`
  - `/api/v1/database_indexe_stats`
- Indexes advisor: added `/indexes.html` to load database-wide index statistics asynchronously and display them as cards with search, filters, sorting, and pagination.
- DB Design: added `/database_analyze_llm.html` under **Schema & design** to analyze database relationships through a compact LLM-oriented schema digest.
- LLM: removed pgAssistant's conservative Ollama output cap so responses are no longer shortened by a small `num_predict` budget.
- Query tuning: added `/api/v1/query_parameter_advisor` and `/query_parameter_advisor.html` to run PostgreSQL 16+ generic plans across the pg_stat_statements workload, aggregate temp/cache/plan signals, and propose pgTune-style parameter reviews.

## Bug fixes

- Indexes advisor: fixed truncated index definitions by letting definition blocks grow with their content.
- LLM: added a warning when Ollama still stops generation because the model/provider context limit is reached.


## [3.2] - 2026-06-23

A Lot of work in this new release !

## Improvements

- Index advisor: added support for simple `GROUP BY` patterns, including `Aggregate -> Scan` and `Aggregate -> Sort -> Scan` plans.
- Index advisor: prevents `GROUP BY` sort nodes from being reported as `ORDER BY` recommendations.
- Analyze Query: added a PostgreSQL 16+ **Generic plan** button to run `EXPLAIN (GENERIC_PLAN TRUE, VERBOSE TRUE, SETTINGS TRUE, FORMAT JSON)` without providing query parameter values.
- Analyze Query: added a notice when a generic plan is displayed, since runtime timings, buffers, WAL, and actual row counts are not available.
- Analyze Query: improved detection of query parameters and their related columns for common PostgreSQL patterns, including parameters on either side of comparisons, casts, `BETWEEN`, `IN`, `ANY`, `UPDATE`, and `INSERT`.
- Analyze Query: improved table alias resolution when mapping query parameters to columns.
- Dashboard: replaced the four legacy schema-design checks with asynchronous DEV Global Advisor recommendations grouped by recommendation type.
- Dashboard: added a DEV advisor database score returned by the API and based on **relative penalties** by recommendation type.
- Dashboard: added contextual help explaining how the DEV advisor score is calculated.
- Dashboard: database version now opens a Global Advisor powered PostgreSQL version check instead of only linking to generic release notes.

## Bug fixes

- Fixed generic plan failures for `pg_stat_statements` normalized typed literals such as `DATE $1`, `TIMESTAMP $1`, and `INTERVAL $1` by rewriting them as explicit casts like `$1::date`, `$1::timestamp`, and `$1::interval`.
- Fixed parameter extraction inconsistencies by using the same ordered parameter extractor in the analyze route and parameter mapping logic.
- Fixed parameter type lookup for schema-qualified table names when resolving parameter suggestions.
- Reduced dashboard load cost by removing the legacy schema issue queries from the initial database overview request.

## [3.1] - 2026-06-21

## Improvements

- Added index statistics in index advisor and table advisor
- Added team (DEV or OPS) in the global advisor, user can filter advices by team

## Bug fixes

- On query analyze, the Analyze with LLM is no longer working.

## [3.0.0] - 2026-06-19

## Improvements

Review all the GUI with a more modern design.
Split route.py code.

## [2.9.5] - 2026-06-17

## Bug fixes

pgTune : docker compose should use /var/lib/postgresql volume with postgresql 18 and 19 versions.

## Improvements

pgTune : UI refactoring for better presentation and usage

## [2.9.4] - 2026-06-16

## Bug fixes

### Database connection

- Prioritized `db_uri` when connecting to the database, when provided.

- Preserved full PostgreSQL connection strings instead of relying only on decomposed connection fields such as host, port, database, user, and password.

- Allowed users to pass libpq-compatible connection options through the PostgreSQL URI.

- Fixed connection issues when `pg_stat_statements` is installed in a schema that is not part of the default `search_path`.

- Improved support for custom session-level settings such as `search_path`.

Sample connexion : 

```
postgresql://postgres:demo@host.docker.internal:5421/demo?options=-c%20search_path%3Dapp%2Cbookings
```

## [2.9.3] - 2026-06-12

## Improvements

- Index advisor: recommends indexes for queries using `ORDER BY`, including index column order and sort direction when relevant.
- Analyze Query : explains column statistics to the user. 

## [2.9.2] - 2026-06-07

## Improvements

### Global Advisor

- Improved invalid index recommendations by preferring REINDEX INDEX and handling failed REINDEX CONCURRENTLY artifacts such as _ccnew and _ccold.
- Improved unused index checks by exposing the statistics reset date and observation age.
- Updated generic unused index detection to require at least 24 hours of statistics and meaningful table activity before recommending removal.
- Improved duplicate index detection to keep the most-used equivalent index.
- Kept statistics age informational for structurally redundant indexes, without requiring an arbitrary observation period.

### DBA Corner

- Add a DBA Corner menu · **Tables Health** - Review table activity, dead tuples, statistics freshness, and recent maintenance.


## Bug fixes

- Fixed advisor rules that only inspected the public schema. They now include all user schemas while excluding PostgreSQL system, TOAST, and temporary schemas.


## [2.9.1] - 2026-06-06

## Global Advisor

- Query Important PostgreSQL settings disabled or suboptimal - Use postgresql version to determine parameter value
- Query Tables never vacuumed - Add a minimum table size, a minimum of dead tuples
- Add an upgrade advisor to :
    - upgrade postgres to the latest release (using https://www.postgresql.org/versions.json)
    - tell the user that postgres version is no longer supported. Sample : PostgreSQL 13.23 is the latest minor release of the 13 branch, but this branch is no longer supported. Plan a major upgrade to a supported PostgreSQL version. End of life date: 2025-11-13.

## Table definition helper

- Review design

## [2.9.0] - 2026-05-24

## Improvements

- Adding 2 api end points used by pgassistant-collector (see https://github.com/beh74/pgassistant-collector and https://github.com/beh74/pgassistant-grafana)

## [2.8.4] - 2026-05-10

## Improvements

- Index advisor: identify potentially better indexes, even when an execution plan node already uses an existing index.

- Analyze query: enrich the LLM prompt with column statistics collected by the advisor.

- Rank queries: improve workload prioritization by giving more weight to execution frequency and total workload impact, while reducing noise from low-impact one-off queries.

## Bug Fixes

- Global advisor: recommend `ANALYZE` or `VACUUM` only when the latest maintenance operation is older than 6 days. Looking to apply parameters in global advisor


## [2.8.3] - 2026-05-07

## Improvements

- Added a recommandation on sequences : Sequence is close to its maximum value
- Added support of qwen 3.6 model

## [2.8.2] - 2026-05-03

## Improvements

- Added recommandations to [Global Advisor](advisor.md) - Total of 14 differents recommandations
- Global Advisor : Added a button to view all suggested recommendations and copy them in one click.
- Global Advisor : Added a summary 

## [2.8.1] - 2026-04-29

## Bug Fixes

- Fixed missing `re` import causing a `NameError` when extracting query parameters using regular expressions.

- Fixed connection form validation when using **Connection URI**:  
  the browser native validation was preventing form submission before URI parsing.  
  The form now correctly fills connection fields from the URI before validation, allowing a seamless one-click connection.


## [2.8.0] - 2026-04-28

## Improvements

- Introduced **Global Advisor (initial version)**  
  A first implementation of a global analysis engine that aggregates multiple database signals (queries, schema, statistics) to provide higher-level recommendations.  
  This feature is experimental and will evolve in future releases with more advanced diagnostics and prioritization logic.

- Improved issue detection and accuracy:
  - **Datatype mismatch on foreign keys**  
    Enhanced detection logic to better identify inconsistencies between referencing and referenced columns, reducing false positives and improving recommendation relevance.
  
  - **Missing indexes on foreign keys**  
    Optimized analysis to more reliably detect absent indexes on foreign key columns, with clearer and more actionable recommendations.

## [2.7.5] - 2026-21-04

## Bug Fix

- Bundle Mermaid.js locally to eliminate external CDN dependency
- Bundle Bootstrap Icons locally to eliminate external CDN dependency

## [2.7.4] - 2026-20-04

## Improvements

- UI/UX refinements across the application.


## [2.7.3] - 2026-15-04

## Improvements

- Improved **Rank Queries** scoring by taking workload share into account:
  - ranking now gives more weight to queries representing a large share of total execution time
  - call frequency and I/O share are better reflected in the priority score
- Added new **Rank Queries** workload metrics in query cards:
  - load share
  - calls share
  - I/O share
- Improved **Rank Queries** UI with a more adaptive card layout for wide screens


## [2.7.2] - 2026-09-04

## Improvements

- Refactored Rank Queries
- Improved query parameter detection, including better type inference from PostgreSQL
- Enhanced SQL Advisor: Automatically orders multi-column index candidates using pg_stats (cardinality-aware) ; Displays column statistics systematically when candidate columns are detected
- Continued UI/UX refinements across the application.


## [2.7.1] - 2026-09-04

## Improvements

- Continued UI/UX refinements across the application.

## Bug Fixes

- Fixed a search issue in the Table Definition Helper that prevented some tables from being found correctly.

## [2.7] - 2026-05-04

## Improvements

- Many UI/UX improvements : We’ve hidden a bunch of “Easter eggs” in this release… except they’re all actual features and improvements. Happy hunting!
- Advisor code refactor
- Play tetris is now handling numeric data types


## [2.6.1] - 2026-03-04

## Improvements
- Major improvements on Advisor:
  - Added support for detecting and reporting actual access paths (Seq Scan, Index Scan, Bitmap, etc.)
  - Display of used index name and full index definition when applicable
  - Detection of planner misestimation (gap between estimated vs actual rows)
  - Improved visibility of filters and candidate columns extracted from execution plans
  - Systematic inclusion of column statistics (n_distinct, null_frac, MCV, histogram)
  - More robust handling of predicates without requiring full SQL parsing
  - Enhanced recommendations with better contextual explanations
  - UI improvements: clearer grouping of information (access path, filter, stats, index usage)
  - Recommendations are now sorted by confidence (SAFE > REVIEW > NONE) for better prioritization

## Bug Fixes
- On top queries, reset pg_stat_statements produces an error

## [2.6] - 2026-28-03

### Added
- Introduced **SQL Advisor**, a new **safe-by-design** advisor focused on SQL query analysis and guidance.
  It is designed to provide helpful recommendations while staying conservative and avoiding risky automated actions.

### Improved
- Top queries are now displayed as **cards**, making them easier to scan, compare, and review visually.

## [2.5.3] - 2026-16-03

## Improvements
-	Improved the accuracy of SQL query parameter discovery, leading to better detection and typing of query parameters.

## Bug Fixes
-	Fixed pagination issues in the Table Pagination Helper view where all tables could be displayed instead of the selected page.
-	Improved DDL extraction by properly quoting schema and table names when calling pg_dump

## User Interface
-	Added a modal dialog when executing a SQL suggestion. The dialog now displays:
- the SQL query being executed,
-	the execution status,
- the execution time,
-	and the execution result.


## [2.5.2] - 2026-28-02

### Features

- Added a [full menu](media/tools.png?raw=1) (click on the pgAssistant menu to open it)
- Optimized some queries
- Menu refactoring : no more submenus / using the main menu with filter
- Review the Table definition helper with card, table size and table rows (estimated)

### Bug fixes

- On analyze form, lookup on column values are not unique ;

## [2.5.1] - 2026-26-02

### Features

### Improved Analyze Query – Extended DDL Scope

The **analyze query** logic has been deeply reworked to improve schema context resolution.

The DDL provided to the LLM now includes:

- All tables detected through SQL syntactic analysis  
- **Plus** all tables effectively used during query execution by the `ANALYZE` query  

In particular, when a query references views, the system now also includes:

- The view definitions  
- The underlying tables used by those views  

This extended DDL scope ensures the LLM receives a complete structural representation of the effective data model involved in the query, significantly improving analysis accuracy for queries involving views and indirect dependencies.

### Analyze Query UI Improvements

The **Analyze Query** form has been redesigned to improve readability and navigation.  
It now includes three dedicated tabs:

- **Query Plan Insights**
- **Relational View**
- **Statistics**

This tab-based layout provides clearer separation of concerns and enhances the overall analysis workflow.

## [2.5.0] - 2026-18-02

### Features

- On analyze query form, added a **Relational View** between the tables involved in the query.
- On analyze query form, added a link to explain.dalibo.com (PEV2 tool)
- On analyze query form, classifies a dominant factor:
      - planner dominated
      - execution dominated
      - io dominated
      - cpu dominated
- Added a **Relational View** to the Table Definition Helpers to visualize foreign key dependencies.

### Bug fixes

- get_genius_parameters fails sometimes if the query is using ARRAY expression.

## [2.4.1] - 2026-08-02

### Features

- Introduced adaptive LLM context handling. pgAssistant now estimates prompt size and automatically selects safe context limits and output budgets depending on the LLM model family. This optimizes large query-analysis prompts (DDL, statistics, EXPLAIN JSON), avoids silent truncation on long inputs, and improves compatibility with both Ollama and OpenAI-compatible providers.
- Added "LLM Query" on all LLM forms


### Bug fixes

- Menu DBA Corner / Database report : menu is not selected after report generation.


## [2.4.0] - 2026-07-02

### Features

- Added a **DBA Corner** menu (initial feature: tables requiring ANALYZE and database report)
- Reporting API: added a **Tables requiring ANALYZE** section
- ANALYZE query: refactored with execution plan insights (by node type, table, index, and top-cost nodes)
- Table Definition Helper: added **Column Tetris** support. Column Tetris is a physical row layout optimization technique in PostgreSQL that reorders table columns to minimize internal padding caused by alignment constraints in heap tuples.
- Foreign key missing index detection is now stricter: only fully matching indexes are considered valid.
- Updated the LLM Analyze form to display the query sent to the LLM in an accordion layout.

### Bug fixes

- When LLM API calls fails, http 500 error. Display the error.


## [2.3.1] - 2026-23-01

### Features

- UI improvement of tables, minor changes of icons, colors and sizes

### Bug fixes

- UI : issues with text and icons alignment in Dashboard, generic header and left menu

## [2.3] - 2026-17-01

### Features

- UI/UX : left menu refactor (and bugs correction); on all forms use the new color scheme
- LLM on analyze queries : add last_vacuum, last_autovacuum, last_analyze, last_autoanalyze in the prompt

### Bug fixes

- Postgresql 18 top queries : adjust column orders

## [2.2.3] - 2026-14-01

### Features

- Aesthetical improvement of the Dashboard

## [2.2.2] - 2025-30-12

### Features

- Adding Postgresql 18 support.

### Bug fixes

- **pgTune** docker-compose.yml file : with swarm mode, shmsize is in bytes ;

## [2.2.1] - 2025-17-12

### Features

- Visual upgrade of the database connexion page. Change of colors, icons, alignment in the connexion form.

## [2.2.0] - 2025-08-12

### Features

- **Improved parameter detection in the Analyze form**
  The parameter extraction engine has been significantly enhanced to provide more accurate column and datatype mapping for SQL queries using positional parameters (`$1`, `$2`, …).
  Improvements include:  
     - better parsing of SQL expressions via SQLGlot  
     - support for parameters inside expressions (`$1 - discount`, arithmetic operations, functions, etc.)  
     - support for casted parameters (e.g. `$1::date`, `$2::numeric`)  
     - handling of `IN (...)`, `NOT IN (...)`, and `BETWEEN ... AND ...` clauses  
     - fallback strategies to ensure robust behavior even on complex or unusual queries  
  These enhancements allow pgAssistant to properly pre-fill the Analyze form with the correct column types.

### Bug fixes

- **Report API** now returns an error when pgAssistant cannot connect to the database ;
- **Analyze form** now have a better detection of string parameters (like uid, jdon, etc)


## [2.1.0] - 2025-22-10

### Features

- **Code Suggestions Section**  
  When pgAssistant generates recommendations, the form now includes a dedicated **“Code suggestions”** section grouping all actionable statements.  
  A convenient **“Copy”** button lets users export them instantly.  
  *(Thank you Manon for the great idea!)*

- **Bgwriter & Checkpointer Insights**  
  The reporting API now exposes **pg_stat_bgwriter** (and pg_stat_checkpointer for PG17+) metrics along with detailed recommendations to improve checkpoint and background writer performance.

- **Database Uptime on Dashboard**  
  The main dashboard now displays the database uptime, with a clean human-readable format.

- **Shared Buffers Display + pgTune Link**  
  The dashboard shows the current `shared_buffers` value and provides a quick link to **pgTune** to help tune memory settings.

- **DDL & Utility Queries on Profile Page**  
  The main dashboard (database profile) now includes a curated set of **DDL and maintenance queries** to help assess and understand a database instance quickly.

- **Support for Standard PostgreSQL Connection URI**  
  The connection form now accepts **PostgreSQL URI strings**  
  (e.g. `postgresql://user:password@host:port/dbname`)  
  and automatically fills all connection fields.

- **Unused Index Detection Improved**  
  The “unused indexes” analysis now **excludes indexes supporting primary keys or unique constraints**, preventing false positives.

- **New Statistics Reset Endpoint**  
  The API includes a new endpoint to **reset PostgreSQL statistics**, useful for baselining or performance tests. POST end point : /api/v1/pg_stat_statements_reset

## [2.0.3] - 2025-12-10

### Bug Fixes
- Fixing issue : Can't analyze queries #2

## [2.0.2] - 2025-11-10

### Bug Fixes
- Inconsistent behaviour tables with missing primary keys #1 (thanks to rillekille : Rickard Hökros)
- Database version is not rendered in the database report API.

## [2.0.1] - 2025-11-10

### Features
- Add usefull informations on the database report (uptime, database profile). 

## [2.0] - 2025-11-09

### Features
- Add an API route to generate a database report. For example :
```
curl -X POST http://localhost:8080/api/v1/report \
  -H "Content-Type: application/json" \
  -d '{
    "db_config": {
      "db_host": "host.docker.internal",
      "db_port": 5420,
      "db_name": "northwind",
      "db_user": "postgres",
      "db_password": "demo"
    }
  }'
```

The database report is currently returned in Markdown format, but this API will be enhanced with additional formats soon.
For security reasons, we highly recommend deploying pgAssistant behind a reverse proxy like HAProxy or Nginx, and enabling HTTPS for all communications.


## [1.9.9] - 2025-10-19

### Features
- Use AI to verify table compliance with your SQL guidelines (like naming conventions) - Just provide a valid URL to your guidelines. This new functionnality is added on the Table definition helper menu.
- Add a new environment variable to store a valid URL to your guidelines : LLM_SQL_GUIDELINES 

## [1.9.8.2] - 2025-10-13

### Bug Fixes
- pgTune : workmem parameter fix according to pgTune formula; refactoring bash script pgtune.sh
- Main dashboard : got an error if database cache ratio is null

### Features
- pgTune : on docker-compose.yml generation : adding volume, shm_size and healthcheck 
- pgTune : adding Kubernetes deployment -> prototype

## [1.9.8.1] - 2025-09-15
- Minor changes on the UI 

## [1.9.8] - 2025-09-06

### Features
- Re-factoring LLM prompt for query optimization giving server parameters and table statistics ; optimize the prompt

### Bug Fixes
- Removing 'restrict' output from pg_dump

## [1.9.7] - 2025-08-08

### Features
- Re-factoring LLM API Calls to detect the use of ollama
- Re-factoring the LLM settings form
- With Lighthouse, optimize the UI

## [1.9.6] - 2025-07-30

### Features
- A new blog built with Hugo is now available for pgAssistant. It covers usage tips, performance advice, and deployment best practices. [Check it out](https://beh74.github.io/pgassistant-blog/). 
    - Source code is [here](https://github.com/beh74/pgassistant-blog/tree/main/content). Everyone is welcome to contribute!
    - The site is automatically deployed to GitHub Pages using a GitHub Actions workflow. Any push to the main branch triggers a rebuild and redeploy. 
    - Work in progress !
- Prefix all queries performed by pgAssistant with : /* launched by pgAssistant */ 
- Optimizing the issue "Indexe missing on foreign keys" by giving recommandations, depending on the size of the referenced table [documentation here](https://beh74.github.io/pgassistant-blog/doc/issue_index_fk/).
- Experimental : Add a vacuum query to try to optimize the default vacuum parameters for each table. See : [documentation here](https://beh74.github.io/pgassistant-blog/post/vaccum/)


## [1.9.5] - 2025-07-20

### Features
- Add top 5 clients on dashboard
- Add issues on dashboard
- Add max connections on dashboard
- Trying to improve the Dashboard UI 

## [1.9.4] - 2025-07-18

### Bug Fixes
- Top 50 queries were not working correctly with PostgreSQL v17

### Features
- Removed unnecessary SQL code from `pg_dump` output
- Refactored LLM response rendering in HTML5 with code copy functionality

## [1.9.3] - 2025-07-14
### Bug Fixes
- On very simple queries, Sqlglot cannot determine which table a column corresponds to
- Some sql queries cause sqlglot to crash during parsing (mainly when using DATE expressions)

## [1.9.2] - 2025-07-12
### Bug Fixes
- Parenthesis are not well interpreted when analyzing a query
- Upgrade node-sass package : security advisor
### Features
- Add a new form to edit [LLM settings](media/llm_settings.png) (URI, models and api key)

## [1.9.1] - 2025-06-30
- Upgrading to alpine 3.22
- Code comments


## [1.9] - 2025-02-28
### Features
- Analyze query, analyze parameter query with sqlglot : gives good results now.
- Analyze query, use pg_stats to get the most common values of a given parameter. See sample [here](media/analyze_parameters.png)
- Analyze query, get the indexe coverage of each table and column of the query. See sample [here](media/index_coverage.png)
- On dashboard, add a link on Hit Cache Ratio zooming on cache usage by table. Quick access on top queries with low usage of cache / index cache. See sample [here](media/cache_usage.png)
- On table menu, add Statistics of table columns
- Round some metrics on top queries
### Bug Fixes
- Remove not necessary javascript librairies

## [1.8] - 2025-02-15
### Features
- Help dev to find a primary key. See a sample result here on [primary key issues](media/issue_missing_pk.png);
- For each table and schema, ask the LLM if the table definitions comply with relevant RFC(s). See sample [here](media/table_structure.png)
- Somebody notice that on foreign keys issues (missing indexes), the suggest query did not use the CREATE INDEX **CONCURRENTLY**. pgAssistant should be used BEFORE to get in production, but a quick copy/paste maybe dangerous. 
### Bug Fixes
- With postgresql v17, pgTune is not working

## [1.7.2] - 2025-02-13
### Features
- Enable pg_stat_statment at connexion.
- Some LLM seams to forget that primary keys are always indexed. Changing the LLM prompt to fix that. 
### Bug Fixes
- Fix issues/7
- Fix issues/5 (I hope so)

## [1.7.1] - 2025-02-07
### Features
- Add comments on EXPLAIN ANALYZE to help dev understand the output of an EXPLAIN ANALYZE result.
- In the statistics view, add columns involved in the queries and operation types. Next step in v1.8: check if indexes exist on these columns (goal: recommend missing indexes to optimize queries).
### Bug Fixes
- Top queries bug with postgresql 17 : pg_stat_statements missing columns with this version
- Upgrade base docker image to get the latest postgresql client : v17.  
- Filter queries that can not be used in an EXPLAIN ANALYZE query 

## [1.7] - 2025-01-26
### Features
- On analyze query, try to identify data type of a parameter. Try to get 10 values of this parameter to help the user provide parameters
- Use sql-formatter to format SQL
- Adding an issue query : find foreign keys with wrong data type
- Adding autovacuum=on to docker-compose parameter
### Bug Fixes
- When a query has more than 9 parameters, parameter replacement fails.

---

## [1.6] - 2025-01-24
### Features
- Run Pg Assistant recommandations on database
### Bug Fixes
- Missing indexes on FK.

---

## [1.5.1] - 2024-12-15
### Features
- Optimize LLM queries
- Optimize gunicorn configuration.

---

## [1.5] - 2024-12-08
### Features
- Enabled support for **local LLMs** like **Ollama**.
- Enhanced LLM prompts with **Markdown formatting**.

### Documentation
- Add specific documentation for **LLM usage**.

---

## [1.4] - 2024-12-06
### Features
- Added **table statistics** display.
- Introduced **ranked queries** functionality.


---

## [1.3] - 2024-11-29
### Features
- Introduced the ability to use **DDL** to query LLMs.
- Improved LLM responses with **Markdown formatting**.

### Optimization
- Optimized the Docker image.

---

## [1.2-1] - 2024-08-18
### Features
- Added loading spinners for better user feedback.

### Bug Fixes
- Fixed dashboard bug for PostgreSQL versions < 14 (conflict counting issue).

---

## [1.2] - 2024-08-14
### Features
- Implemented **Bootstrap Data Tables** for enhanced UI.
- Added estimated rows count to the dashboard.

---

## [1.1] - 2024-08-11
### Features
- Added a menu to browse all queries in `myqueries.json`.
- Integrated **pgTune** for PostgreSQL tuning ([pgTune](https://pgtune.leopard.in.ua/)).


## [1.0.0] - 2024-08-04
- **Initial Release**: Repository initialized!
