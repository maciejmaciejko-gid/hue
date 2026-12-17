# Flink SQL in Hue: changes compared to Hue 4.12.0

This document describes what this version of Hue changes compared to the original `release-4.12.0`
and which use cases it enables. Most of the changes are about the editor, autocomplete and metadata previews for
Apache Flink (the `flink` connector, SQL Gateway).

The full syntax supported by the editor is described in
[FLINK_SYNTAX_SUPPORT.md](FLINK_SYNTAX_SUPPORT.md).

## Contents

1. [Use cases at a glance](#use-cases-at-a-glance)
2. [Changes](#changes)
3. [Configuration](#configuration)
4. [Requirements and deployment](#requirements-and-deployment)
5. [Known limitations](#known-limitations)
6. [Tests](#tests)

## Use cases at a glance

| I want to…                                                  | Hue 4.12.0                                             | This version                                                                                     |
| ----------------------------------------------------------- | ------------------------------------------------------ | ------------------------------------------------------------------------------------------------ |
| write Flink DDL (`WATERMARK`, `METADATA`, `DISTRIBUTED BY`) | generic grammar without the Flink-specific syntax      | suggestions and validation based on the Flink 2.2 syntax                                         |
| use the `TUMBLE`, `HOP`, `CUMULATE` and `SESSION` windows   | not supported                                          | suggestions for the arguments and for the `window_start`, `window_end` and `window_time` columns |
| join a stream with a lookup table (`FOR SYSTEM_TIME AS OF`) | no suggestions after the clause                        | suggestions for the clause, the time column and the alias of the lookup table                    |
| drill down into `ROW`, `ARRAY` and `MAP`                    | no nested fields                                       | fields are suggested at any level, e.g. `a.info.items[1].geo.`                                   |
| use a CTE column with a nested type                         | no fields after the alias                              | `s.alt_1.` suggests the fields of the source type                                                |
| see the full type of a column                               | only `row`                                             | the full type, formatted with indentation on hover                                               |
| tell views from tables                                      | everything is a table                                  | labelled separately, `DROP VIEW` only suggests views                                             |
| work with multiple catalogs                                 | only the current catalog of the session is visible     | list of catalogs in the left panel, switch with a click or `USE CATALOG`                         |
| insert a table with dots in its name                        | every part gets its own backticks                      | the whole name in one pair: `` `events.auth.v1` ``                                               |
| check the arguments of a function                           | just `name()` for most functions                       | full signatures with all the variants after a refresh                                            |
| look at the data of a table or a view                       | sampled automatically                                  | sampled only on request, unless enabled in the configuration                                     |
| go from a query to its job                                  | no link                                                | link to the Flink UI in the query logs                                                           |
| see and stop running jobs                                   | only with `SHOW JOBS` and `STOP JOB` in the editor     | the Flink jobs page in the left sidebar                                                          |

## Changes

### 1. Flink SQL syntax in the editor

The Flink parsers have their own grammar, checked against a Flink 2.2 SQL Gateway, instead of the shared generic one.

- `CREATE`, `REPLACE`, `ALTER` and `DROP` for tables, views, databases, catalogs, functions and models, as far as Flink
  supports them.
- Column definitions: `WATERMARK FOR`, `METADATA FROM … VIRTUAL`, computed columns, `PRIMARY KEY … NOT ENFORCED`, and the
  table clauses `DISTRIBUTED BY`, `PARTITIONED BY`, `WITH (…)` and `LIKE`.
- `INSERT`, `UPDATE`, `DELETE`, `CALL`, `ANALYZE TABLE`, `EXPLAIN`, `COMPILE PLAN`, `SET` / `RESET`, `USE CATALOG`,
  `STOP JOB` and `EXECUTE STATEMENT SET`.
- `CREATE`, `ALTER` and `DROP MATERIALIZED TABLE`.
- Queries: window functions with and without `TABLE(…)`, `LATERAL TABLE`, process table functions, `MATCH_RECOGNIZE`,
  `INTERSECT` / `EXCEPT`, `VALUES`, scalar sub-queries, `JOIN … USING`, `WINDOW`, `QUALIFY`, `FILTER`, `GROUPING SETS`,
  `OVER` with a time range, `OFFSET` / `FETCH`.
- Functions with a special syntax, e.g. `EXTRACT(DAY FROM ts)`, `TRY_CAST`, `JSON_VALUE(… RETURNING …)`.
- Names with a catalog, `catalog.database.table`, are accepted everywhere.
- `SHOW …` and `DESCRIBE …`, including `SHOW TABLES IN catalog.database`.
- Lookup and temporal joins: `JOIN tbl FOR SYSTEM_TIME AS OF o.proc_time AS t ON …`. The clause is suggested after the
  joined table, followed by the columns of the left side of the join.
- Data types: `ROW<>`, `ARRAY<>`, `MAP<>`, `MULTISET<>`, `TIMESTAMP_LTZ`, `INTERVAL`.
- Words that Flink doesn't reserve (e.g. `model`, `job`, `catalog`, `schema`) can be used as regular names. Reserved ones
  (e.g. `user`, `value`, `date`) are inserted with backticks by autocomplete.
- Statements are split as in Flink: comments can end with `**/` and a backslash doesn't escape a quote.

**Use case:** create a Kafka table with keyword suggestions.

```sql
CREATE TABLE orders (
  id BIGINT,
  ts TIMESTAMP(3) METADATA FROM 'timestamp',
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND,
  PRIMARY KEY (id) NOT ENFORCED
) WITH ('connector' = 'upsert-kafka');
```

**Use case:** enrich a stream with the current values of a lookup table.

```sql
SELECT o.id, c.country
FROM orders AS o
JOIN customers FOR SYSTEM_TIME AS OF o.proc_time AS c ON o.customer_id = c.id;
```

### 2. Time windows

`TUMBLE`, `HOP`, `CUMULATE` and `SESSION` are suggested after `TABLE(`, and the columns of the table in
`DESCRIPTOR(…)`. The window columns are added to the suggestions outside of the function.

**Use case:** aggregate over windows.

```sql
SELECT window_start, window_end, SUM(price)
FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(bidtime), INTERVAL '10' MINUTES))
GROUP BY window_start, window_end;
```

### 3. Nested types

- The backend returns the full structure of `ROW`, `ARRAY`, `MAP` and `MULTISET`, so the fields can be expanded in
  autocomplete, the left panel and the table preview.
- The fields of an array element or a map value are suggested after `[1]` or `['key']`, as required by the Flink syntax.
- `column[1].*` isn't suggested, because Flink rejects such queries.
- Column names with dots are supported, e.g. `` `col.a`.x ``.
- Sample data can be fetched for a single nested field.

**Use case:** work with deeply nested JSON or Avro events without looking up the table definition.

```sql
SELECT a.location.alternatives[1].geo.city FROM events a;
```

### 4. CTEs and sub-queries

The columns of CTEs and sub-queries are traced back to their source columns, also through aliases, `[1]`, `.*`,
`select *` and other CTEs. This applies to all the dialects that use the same autocomplete.

**Use case:** the fields of the array element are suggested after `s.item.`

```sql
WITH source AS (
  SELECT a.info.items[1] AS item, a.info.details.* FROM db.events a
)
SELECT s.item. FROM source s;
```

This also fixes a bug where expanding nested fields could corrupt the cached schema of a table, after which further
suggestions for that table disappeared.

### 5. Catalogs

- The left panel has a catalog level above the databases. Clicking a catalog switches both the panel and the editor, and
  the next query runs in the selected catalog.
- The selected catalog and database are shown above the editor. A query always runs in this catalog and database, also
  after `USE` has been run in another tab. If the selected database can't be used, the query isn't executed and the editor
  shows an error.
- The database can be selected in the panel or above the editor, there is no need to run `USE`.
- The panel follows the statements run in the editor: `USE CATALOG a`, `USE a.b`, `USE b`, `CREATE CATALOG` and
  `DROP CATALOG`.
- The Table Browser has a catalog selector and starts with the last selected one. Names with spaces also work in the URL.
  The page of a table can be opened directly, e.g. from the preview or with F5, HiveServer2 isn't needed.
- Metadata, sample data and the list of functions come from the selected catalog.

**Use case:** browse the tables of Hive, JDBC and Kafka catalogs in one window without running `USE CATALOG` by hand.

### 6. Tables and views

- The connector also runs `SHOW VIEWS`, because `SHOW TABLES` in Flink returns tables and views together.
- Views are labelled in autocomplete, the left panel, the preview and the Table Browser.
- A name with dots is inserted in a single pair of backticks, e.g. `` shop.`events-aggregated.auth.v1` ``.

**Use case:** `DROP VIEW` only suggests views and `SHOW PARTITIONS` only suggests tables.

### 7. Table preview

- The "Type" column shows the full type. Hovering a nested type opens a scrollable tooltip with one field per line:

  ```
  ROW<
    `geo` ROW<
      `city` STRING,
      `lat` DECIMAL(10, 2)
    >,
    `tags` ARRAY<STRING>
  >
  ```

- The sample data of tables and views is only fetched after clicking refresh, in the preview or in the Table Browser. It's
  cached afterwards. Each sample starts a Flink job, which might never end if there is no new data in the source.
- A running sample is stopped when the preview is closed, when another level of the structure or another table is opened and
  when the user leaves the Table Browser or closes the browser tab.
- Automatic samples can be enabled separately for tables and for views with `auto_sample_tables` and `auto_sample_views`.

**Use case:** check the structure of an expensive view without running the query behind it.

### 8. Functions

- The refresh button in the right panel fetches the signatures of all the functions. Clicking a function only fetches its
  own signature.
- The list shows the name and at most 30 characters of the arguments, and an overloaded function is listed once. Clicking
  it shows all the variants with their full arguments.
- Arguments with a `ROW` type are formatted with one line per field, like the types in the table preview.
- Typing `database.` or `catalog.database.` suggests the user functions of that database of the selected catalog.
- Functions named like a keyword work, e.g. `LIKE`, `COALESCE` and `JSON_VALUE`. Fetching their signatures failed in
  4.12.0.
- The list and autocomplete use the catalog and database selected in the UI. User functions from outside the current
  database are inserted with their full name, e.g. `` `catalog`.`database`.`function`() ``.
- The functions of all the catalogs can optionally be listed (`list_all_functions`).

**Use case:** check the arguments of a function, including your own UDFs, without leaving the editor.

### 9. Query execution

- The query logs contain a link to the job in the Flink UI.
- Many comments at the start of a query don't slow down its analysis.

### 10. Flink jobs

- A new page in the left sidebar lists the jobs of the cluster, links them to the Flink Dashboard and can stop them. See
  [FLINK_JOBS_APP.md](FLINK_JOBS_APP.md).

**Use case:** find and stop a forgotten streaming job without leaving Hue.

### 11. Changes not related to Flink

- The autocomplete popup in the editor is as wide as its longest suggestion, up to the width of the window, instead of
  fixed size. Long table names are no longer cut off.
- New settings `gunicorn_max_requests` (1200 by default, the previously hardcoded value) and
  `gunicorn_max_requests_jitter` (0 by default).
- The Docker image contains `mozilla-django-oidc`, which is needed for logging in with OIDC.

## Configuration

```ini
[notebook]
[[interpreters]]
[[[flink]]]
name=Flink
interface=flink
options='{"url": "http://localhost:8083", "default_catalog": "default_catalog", "default_database": "default_database", "session_cluster_url": "http://localhost:8081", "list_all_functions": false, "enable_syntax_check": false, "auto_sample_tables": false, "auto_sample_views": false}'
```

| Option                | New | Description                                                                                                                                               |
| --------------------- | --- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `url`                 | no  | address of the SQL Gateway                                                                                                                                |
| `default_catalog`     | no  | catalog set when a session starts, listed first                                                                                                           |
| `default_database`    | no  | database set when a session starts                                                                                                                        |
| `session_cluster_url` | yes | address of the Flink UI used for the link in the logs, which show `undefined` without it                                                                  |
| `list_all_functions`  | yes | `true`: functions of all catalogs and databases, regardless of the selection in the UI; `false` (default): functions of the selected catalog and database |
| `enable_syntax_check` | yes | `true`: syntax errors are underlined in the editor; `false` (default): no underlining. Hue has to be restarted after a change                             |
| `auto_sample_tables`  | yes | `true`: the sample data of tables and their fields is fetched automatically; `false` (default): only on request                                           |
| `auto_sample_views`   | yes | same as above for views, the sample runs the query behind the view                                                                                        |

Hue has to be restarted after changing `auto_sample_tables` or `auto_sample_views`. The `allow_sample_data_from_views`
setting of the `[metastore]` section doesn't apply to Flink.

## Requirements and deployment

- **Flink 2.x** is needed to fetch function signatures. On 1.x only the descriptions built into Hue are shown.
- Telling views from tables requires `SHOW VIEWS IN <database>`. If Flink doesn't support it, views are shown as tables.
- The built JS files aren't in the repository. The backend and the frontend have to be deployed together:

  ```bash
  npm run less
  npm run webpack
  npm run webpack-workers
  ```

- After changing the grammar, generate the parsers with `node generateParsers.js flink` in `tools/jison`.
- After a deployment, restart Hue and refresh the list of tables in the left panel, because the old metadata stays in the
  browser cache.

## Known limitations

**Autocomplete**

- Tables of other catalogs (`catalog.database.table`) and their columns aren't suggested. Select the catalog in the panel
  to get suggestions for it.
- With `enable_syntax_check` some statements that Flink accepts are underlined too, e.g. `ADD JAR` and the module
  statements. They can still be executed.
- There are no suggestions for `BEGIN STATEMENT SET`, `ADD JAR` and the module statements. A statement set
  has to be selected as a whole to be executed. The other exceptions are listed in
  [FLINK_SYNTAX_SUPPORT.md](FLINK_SYNTAX_SUPPORT.md#scope-and-limitations).
- Fields aren't suggested for columns created from expressions, e.g. `upper(x) AS y`.
- `s.` doesn't list the columns of a sub-query with an asterisk, `FROM (SELECT * …) s`. It works for CTEs.

**Catalogs**

- All the editors and browser tabs of a user share one Flink session, which is switched to the catalog and database of
  the editor before each query.
- If the next query starts before the panel has followed a `USE CATALOG`, it runs in the previous catalog, the one shown
  above the editor. This mostly concerns a script that creates a catalog and uses it right away.
- When switching catalogs quickly, a late response may show the databases of the previous catalog.
- If the SQL Gateway is temporarily unavailable, the catalogs are hidden until the panel is refreshed manually.
- After `CREATE TABLE catalog.database.table` the list of tables has to be refreshed manually.

**Table Browser**

- The "View SQL" tab doesn't show the query of Flink views. Use `SHOW CREATE VIEW` to get it.

## Tests

```bash
# Frontend
npx jest

# Flink parsers, excluded by default in the Jest configuration
npx jest --testPathIgnorePatterns zzz -- parse/sql/flink parse/sql/generic

# Flink connector
build/env/bin/pytest desktop/libs/notebook/src/notebook/connectors/flink_sql_tests.py \
  desktop/libs/notebook/src/notebook/connectors/flink_sql_types_tests.py
```
