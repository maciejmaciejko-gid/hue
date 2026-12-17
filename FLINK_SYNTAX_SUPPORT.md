# Flink SQL syntax supported by the Hue editor

The Flink autocomplete and syntax parsers (`flinkAutocompleteParser.js`, `flinkSyntaxParser.js`) are generated from
the Jison grammar listed in `jison/structure.json`. The Flink-specific statements below are based on the
[Flink 2.2 SQL documentation](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/table/sql/overview/).

For every statement the parser:

- accepts the syntax without reporting syntax errors,
- suggests the keywords that can follow at the cursor,
- suggests databases, tables, views and columns where an existing object is expected (functions where a function name
  is expected in expressions).

Conventions: `[ ]` optional, `{ a | b }` alternatives, `...` repetition, `'…'` a string literal.

## Scope and limitations

Syntax errors are underlined in the editor only when `enable_syntax_check` is set to `true` in the `options` of the Flink
interpreter, see [FLINK_README.md](FLINK_README.md#configuration). It's off by default. "Reported" and "syntax error" below
describe the result of the syntax parser (`flinkSyntaxParser.js`). Unsupported syntax never prevents a statement from being
executed, but the suggestions after it can be missing.

Not supported on purpose, the syntax parser reports these as errors:

- `ADD JAR`, `REMOVE JAR`, `LOAD MODULE`, `UNLOAD MODULE`, `USE MODULES` (`SHOW JARS` and `SHOW MODULES` are supported),
- `BEGIN STATEMENT SET`, and statement sets in `EXPLAIN` and `COMPILE PLAN`,
- the commands of the SQL client: `HELP`, `QUIT`, `CLEAR`.

`EXECUTE STATEMENT SET BEGIN ... END` is accepted, but the editor splits statements at `;`, so it has to be selected as a
whole to be executed.

Names:

- Object names can have up to three parts, `[[catalog_name.]db_name.]object_name`. There are no suggestions for objects of
  other catalogs: nothing is suggested after `catalog.db.`, and the columns of `catalog.db.table` aren't known. Select the
  catalog in the left assist panel or with `USE CATALOG` to get suggestions for it.
- Catalog, model, job and jar names are accepted but not suggested. Functions are suggested in expressions, but not in
  statements like `DROP FUNCTION` or `DESCRIBE FUNCTION`.
- Words that Flink 2.2 reserves (e.g. `user`, `value`, `date`, `year`, `start`, `method`, `position`, `result`, `count`,
  `offset`, `language`) are reported when they are used as a name without backticks. Autocomplete inserts such names with
  backticks. Other keywords (e.g. `model`, `job`, `catalog`, `schema`, `view`, `status`, `asc`, `desc`) can be used as
  names. `if`, `map` and `placing` are valid names in Flink but need backticks in the editor.

Valid in Flink but reported as a syntax error:

- statements that the Flink 2.2 documentation doesn't describe or the planner rejects: `MERGE`, `UPSERT`,
  `CREATE OR REPLACE VIEW`, `UNIQUE` and `ENFORCED` constraints, `TABLESAMPLE`, `PIVOT`, `SELECT STREAM`,
- `ROWS column PRECEDING` (only a number is accepted), and `CASE ... END.field` without parentheses,
- `FOR SYSTEM_TIME AS OF` together with `MATCH_RECOGNIZE` on the same table.

Accepted by the editor but rejected by Flink:

- strings in double quotes, strings as aliases, binary strings with a lower case prefix (`b'x'`),
- `INTERVAL` as the type of a table column,
- a common table expression before `INSERT` (Flink expects it after, `INSERT INTO t WITH ...`),
- `EXCLUDE CURRENT ROW` in window frames.

The parser only knows the syntax. It doesn't check types, the number of arguments or whether an object exists.

Hints (`/*+ OPTIONS(...) */`, `/*+ STATE_TTL(...) */`) are handled like comments: no errors and no suggestions.

Column suggestions inside `CREATE TABLE` (e.g. in `PRIMARY KEY (...)` or `WATERMARK FOR ...`) aren't available, as the
columns are defined by the same statement.

## Splitting of statements

Flink has its own parser for splitting the editor text into statements, `parse/jison/flinkStatementsParser.jison`. Unlike
the shared one it handles comments that end with `**/`, and a backslash in a string is a regular character, as in Flink:
`SPLIT(a, '\')` is complete. A quote inside of a string is doubled, `'it''s'`.

## Grammar files

All the files are in `desktop/core/src/desktop/js/parse/sql/flink/`. The files listed with `../../generic/` in
`jison/structure.json` are shared with other dialects. To change one of these for Flink, copy it to `flink/jison/` and
replace the entry.

| File                                                             | Content                                                                                     |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `jison/sql.jisonlex`                                             | lexer: tokens, literals, operators                                                          |
| `jison/autocomplete_header.jison`, `jison/syntax_header.jison`   | operator precedence and the entry rules                                                     |
| `jison/sql_main.jison`                                           | names, tables, sub-queries, window specifications                                           |
| `jison/sql_valueExpression.jison`                                | expressions and operators                                                                   |
| `jison/sql_lenient_identifiers.jison`                            | keywords that autocomplete accepts as names                                                 |
| `jison/sql_strict_identifiers.jison`                             | keywords that the syntax parser accepts as names                                            |
| `reservedKeywords.js`                                            | reserved words without a token of their own                                                 |
| `jison/session/sql_session.jison`                                | `SET`, `RESET`, `USE`                                                                       |
| `jison/explain/sql_explain.jison`                                | `EXPLAIN`, `COMPILE PLAN`, `EXECUTE PLAN`, `EXECUTE SELECT`                                 |
| `jison/dml/sql_dml.jison`                                        | `DELETE`, `CALL`, `ANALYZE TABLE`, target of `UPDATE`                                       |
| `jison/job/sql_job.jison`                                        | `STOP JOB`                                                                                  |
| `jison/insert/sql_insert.jison`                                  | `INSERT` and `EXECUTE STATEMENT SET`                                                        |
| `jison/insert/sql_statement_set_end.jison`                       | `END` of a statement set (syntax parser only)                                               |
| `jison/show/sql_show.jison`                                      | `SHOW`                                                                                      |
| `jison/describe/sql_describe.jison`                              | `DESCRIBE` / `DESC`                                                                         |
| `jison/sql_ddl_common.jison`                                     | shared parts of DDL: `WITH (...)`, column definitions, watermark, primary key, distribution |
| `jison/create/sql_data_types.jison`                              | data types                                                                                  |
| `jison/create/sql_create.jison`                                  | `CREATE` and `REPLACE`                                                                      |
| `jison/alter/sql_alter.jison`                                    | `ALTER`                                                                                     |
| `jison/drop/sql_drop.jison`                                      | `DROP`                                                                                      |
| `jison/materialized_table/sql_materialized_table.jison`          | `CREATE`, `ALTER`, `DROP MATERIALIZED TABLE`                                                |
| `jison/select/*.jison`                                           | clauses of `SELECT`, joins, common table expressions, set operations                        |
| `jison/udf/udf_common.jison`, `jison/udf/aggregate_common.jison` | function calls, named arguments, `OVER`, `FILTER`, `WITHIN GROUP`                           |
| `jison/udf/sql_special_functions.jison`                          | functions with keywords in the arguments, e.g. `EXTRACT`                                    |
| `jison/udf/sql_json_functions.jison`                             | JSON functions                                                                              |
| `jison/sql_table_functions.jison`                                | table functions, `LATERAL`, process table functions, `ML_PREDICT`, `VECTOR_SEARCH`          |
| `jison/sql_window_tvf.jison`                                     | window table-valued functions                                                               |
| `jison/sql_system_time.jison`                                    | lookup and temporal joins (`FOR SYSTEM_TIME AS OF`)                                         |
| `jison/sql_match_recognize.jison`                                | `MATCH_RECOGNIZE`                                                                           |
| `jison/sql_nested_types.jison`                                   | nested types in queries (element access, constructors, `UNNEST`, `CAST`)                    |
| `jison/sql_interval.jison`                                       | interval literals                                                                           |
| `sqlParseSupport.js`                                             | actions of the grammar, suggestions                                                         |

Regenerate the parsers with `node generateParsers.js flinkAutocompleteParser flinkSyntaxParser flinkStatementsParser` in
`tools/jison`.

The words that autocomplete quotes with backticks are in `js/sql/reference/flink/reservedKeywords.ts`, the highlighted ones
in `js/ext/ace/mode-flink.js`.

## Session, plans, jobs and procedures

```sql
SET [ '<key>' = '<value>' ]              -- the quotes are optional
RESET [ '<key>' ]
USE CATALOG catalog_name
USE [catalog_name.]db_name

EXPLAIN [ PLAN FOR | <detail> [, ...] ] { <query> | <insert_statement> | EXECUTE <query> | CREATE TABLE ... AS <query> }
<detail>: ESTIMATED_COST | CHANGELOG_MODE | JSON_EXECUTION_PLAN | PLAN_ADVICE

COMPILE PLAN '<path>' [IF NOT EXISTS] FOR <insert_statement>
COMPILE AND EXECUTE PLAN '<path>' FOR <insert_statement>
EXECUTE PLAN '<path>'
EXECUTE <query>

STOP JOB '<job_id>' [ WITH SAVEPOINT ] [ WITH DRAIN ]

CALL [[catalog_name.]db_name.]procedure_name ( [ <argument> [, ...] ] )

ANALYZE TABLE [[catalog_name.]db_name.]table_name [ PARTITION ( key1 [= val1] [, ...] ) ]
  COMPUTE STATISTICS [ FOR COLUMNS column_name [, ...] | FOR ALL COLUMNS ]
```

## SHOW

```sql
SHOW CATALOGS [ [NOT] { LIKE | ILIKE } '<pattern>' ]
SHOW CURRENT CATALOG
SHOW CREATE CATALOG catalog_name

SHOW DATABASES [ { FROM | IN } catalog_name ] [ [NOT] { LIKE | ILIKE } '<pattern>' ]
SHOW CURRENT DATABASE

SHOW TABLES               [ { FROM | IN } [catalog_name.]db_name ] [ [NOT] LIKE '<pattern>' ]
SHOW VIEWS                [ { FROM | IN } [catalog_name.]db_name ] [ [NOT] LIKE '<pattern>' ]
SHOW MATERIALIZED TABLES  [ { FROM | IN } [catalog_name.]db_name ] [ [NOT] LIKE '<pattern>' ]
SHOW [USER] FUNCTIONS     [ { FROM | IN } [catalog_name.]db_name ] [ [NOT] { LIKE | ILIKE } '<pattern>' ]
SHOW PROCEDURES           [ { FROM | IN } [catalog_name.]db_name ] [ [NOT] { LIKE | ILIKE } '<pattern>' ]
SHOW MODELS               [ { FROM | IN } [catalog_name.]db_name ] [ [NOT] { LIKE | ILIKE } '<pattern>' ]

SHOW CREATE TABLE [[catalog_name.]db_name.]table_name
SHOW CREATE VIEW [[catalog_name.]db_name.]view_name
SHOW CREATE MATERIALIZED TABLE [[catalog_name.]db_name.]table_name
SHOW CREATE MODEL [[catalog_name.]db_name.]model_name

SHOW COLUMNS { FROM | IN } [[catalog_name.]db_name.]table_name [ [NOT] LIKE '<pattern>' ]
SHOW PARTITIONS [[catalog_name.]db_name.]table_name [ PARTITION (key1 = val1, ...) ]

SHOW [FULL] MODULES
SHOW JARS
SHOW JOBS
```

## DESCRIBE

```sql
{ DESCRIBE | DESC } [EXTENDED] [[catalog_name.]db_name.]table_name
{ DESCRIBE | DESC } DATABASE [EXTENDED] [catalog_name.]db_name
{ DESCRIBE | DESC } CATALOG [EXTENDED] catalog_name
{ DESCRIBE | DESC } FUNCTION [EXTENDED] [[catalog_name.]db_name.]function_name
{ DESCRIBE | DESC } MODEL [EXTENDED] [[catalog_name.]db_name.]model_name
{ DESCRIBE | DESC } JOB '<job_id>'
```

## DROP

```sql
DROP [TEMPORARY] TABLE [IF EXISTS] [[catalog_name.]db_name.]table_name
DROP [TEMPORARY] VIEW [IF EXISTS] [[catalog_name.]db_name.]view_name
DROP [TEMPORARY] MODEL [IF EXISTS] [[catalog_name.]db_name.]model_name
DROP [TEMPORARY | TEMPORARY SYSTEM] FUNCTION [IF EXISTS] [[catalog_name.]db_name.]function_name
DROP DATABASE [IF EXISTS] [catalog_name.]db_name [ RESTRICT | CASCADE ]
DROP CATALOG [IF EXISTS] catalog_name
DROP MATERIALIZED TABLE [IF EXISTS] [[catalog_name.]db_name.]table_name
```

## ALTER

```sql
ALTER TABLE [IF EXISTS] [[catalog_name.]db_name.]table_name {
    ADD { <schema_component> | ( <schema_component> [, ...] ) | [IF NOT EXISTS] <partition> [<partition> ...] | <distribution> }
  | MODIFY { <schema_component> | ( <schema_component> [, ...] ) | <distribution> }
  | DROP { column_name | ( column_name [, ...] ) | PRIMARY KEY | CONSTRAINT constraint_name | WATERMARK
         | [IF EXISTS] <partition> [, ...] | DISTRIBUTION }
  | RENAME column_name TO new_column_name
  | RENAME TO new_table_name
  | SET ( 'key' = 'value' [, ...] )
  | RESET ( 'key' [, ...] )
}

<schema_component>:
    column_name <column_definition> [ FIRST | AFTER column_name ]
  | [CONSTRAINT constraint_name] PRIMARY KEY ( column_name [, ...] ) NOT ENFORCED
  | WATERMARK FOR column_name AS <expression>

<partition>:
  PARTITION ( key1 = val1 [, ...] ) [ WITH ( 'key' = 'value' [, ...] ) ]

<distribution>:
    DISTRIBUTION BY [ HASH | RANGE ] ( column_name [, ...] ) [ INTO n BUCKETS ]
  | DISTRIBUTION INTO n BUCKETS

ALTER VIEW [[catalog_name.]db_name.]view_name RENAME TO new_view_name
ALTER VIEW [[catalog_name.]db_name.]view_name AS <query>

ALTER DATABASE [catalog_name.]db_name SET ( 'key' = 'value' [, ...] )

ALTER CATALOG catalog_name { SET ( 'key' = 'value' [, ...] ) | RESET ( 'key' [, ...] ) | COMMENT '<comment>' }

ALTER [TEMPORARY | TEMPORARY SYSTEM] FUNCTION [IF EXISTS] [[catalog_name.]db_name.]function_name
  AS '<identifier>' [ LANGUAGE { JAVA | SCALA | PYTHON } ]

ALTER MODEL [IF EXISTS] [[catalog_name.]db_name.]model_name
  { SET ( 'key' = 'value' [, ...] ) | RESET ( 'key' [, ...] ) | RENAME TO new_model_name }
```

In `ADD`, `MODIFY`, `DROP` and `RENAME` of a table the `column_name` can be a nested field, e.g. `ALTER TABLE t DROP r.x`.

```sql
ALTER MATERIALIZED TABLE [[catalog_name.]db_name.]table_name {
    SUSPEND
  | RESUME [ WITH ( 'key' = 'value' [, ...] ) ]
  | REFRESH [ PARTITION ( key1 = val1 [, ...] ) ]
  | SET FRESHNESS = INTERVAL '<num>' { SECOND | MINUTE | HOUR | DAY }
  | SET REFRESH_MODE = { CONTINUOUS | FULL }
  | SET ( 'key' = 'value' [, ...] )
  | RESET ( 'key' [, ...] )
  | AS <query>
}
```

The distribution can be changed as for tables, `{ ADD | MODIFY } <distribution>` and `DROP DISTRIBUTION`. Columns, constraints
and the watermark can't. Flink 2.2 parses some of the variants but doesn't execute them, e.g. `SET ('key' = 'value')`.

## INSERT, UPDATE, DELETE

```sql
[EXECUTE] INSERT { INTO | OVERWRITE } [[catalog_name.]db_name.]table_name
  [ PARTITION ( key1 = val1 [, ...] ) ] [ ( column_name [, ...] ) ] { <query> | ( <query> ) }

[EXECUTE] INSERT { INTO | OVERWRITE } [[catalog_name.]db_name.]table_name
  [ PARTITION ( key1 = val1 [, ...] ) ] [ ( column_name [, ...] ) ] VALUES ( <expression> [, ...] ) [, ...]

UPDATE [[catalog_name.]db_name.]table_name SET column_name = <expression> [, ...] [ WHERE <condition> ]

DELETE FROM [[catalog_name.]db_name.]table_name [ WHERE <condition> ]

TRUNCATE TABLE [[catalog_name.]db_name.]table_name

EXECUTE STATEMENT SET
BEGIN
  <insert_statement>;
  [ <insert_statement>; ... ]
END
```

## CREATE

```sql
CREATE [TEMPORARY] TABLE [IF NOT EXISTS] [[catalog_name.]db_name.]table_name (
    <column_definition> [, ...]
    [, WATERMARK FOR column_name AS <expression> ]
    [, [CONSTRAINT constraint_name] PRIMARY KEY ( column_name [, ...] ) NOT ENFORCED ]
  )
  [ COMMENT '<comment>' ]
  [ <distribution> ]
  [ PARTITIONED BY ( column_name [, ...] ) ]
  [ WITH ( 'key' = 'value' [, ...] ) ]
  [ LIKE [[catalog_name.]db_name.]source_table [ ( <like_option> [ <like_option> ... ] ) ] | AS <query> ]

<column_definition>:
    column_name <data_type> [ [CONSTRAINT constraint_name] PRIMARY KEY NOT ENFORCED ] [ COMMENT '<comment>' ]
  | column_name <data_type> METADATA [ FROM '<metadata_key>' ] [ VIRTUAL ] [ COMMENT '<comment>' ]
  | column_name AS <expression> [ COMMENT '<comment>' ]

<distribution>:
    DISTRIBUTED BY [ HASH | RANGE ] ( column_name [, ...] ) [ INTO n BUCKETS ]
  | DISTRIBUTED INTO n BUCKETS

<like_option>:
    { INCLUDING | EXCLUDING } { ALL | CONSTRAINTS | DISTRIBUTION | PARTITIONS }
  | { INCLUDING | EXCLUDING | OVERWRITING } { GENERATED | METADATA | OPTIONS | WATERMARKS }
```

`USING JAR` is only valid for `JAVA` and `SCALA` functions. The options of `LIKE` are separated by spaces, not by commas. `CREATE TABLE t (b, a) ... AS <query>` with only the names of
the columns is supported too. The column of `WATERMARK FOR` can be a nested field, `WATERMARK FOR r.ts AS ...`.

```sql
[CREATE OR] REPLACE TABLE [[catalog_name.]db_name.]table_name [ ( <column_definition> [, ...] ... ) ]
  [ COMMENT '<comment>' ] [ <distribution> ] [ WITH ( 'key' = 'value' [, ...] ) ]
  AS <query>

CREATE CATALOG [IF NOT EXISTS] catalog_name [ COMMENT '<comment>' ] [ WITH ( 'key' = 'value' [, ...] ) ]

CREATE DATABASE [IF NOT EXISTS] [catalog_name.]db_name [ COMMENT '<comment>' ] [ WITH ( 'key' = 'value' [, ...] ) ]

CREATE [TEMPORARY] VIEW [IF NOT EXISTS] [[catalog_name.]db_name.]view_name [ ( column_name [, ...] ) ]
  [ COMMENT '<comment>' ] AS <query>

CREATE [TEMPORARY | TEMPORARY SYSTEM] FUNCTION [IF NOT EXISTS] [[catalog_name.]db_name.]function_name
  AS '<identifier>' [ LANGUAGE { JAVA | SCALA | PYTHON | SQL } ]
  [ USING JAR '<path>.jar' [, JAR '<path>.jar' ...] ]
  [ WITH ( 'key' = 'value' [, ...] ) ]

CREATE [TEMPORARY] MODEL [IF NOT EXISTS] [[catalog_name.]db_name.]model_name
  [ INPUT ( column_name <data_type> [COMMENT '<comment>'] [, ...] )
    OUTPUT ( column_name <data_type> [COMMENT '<comment>'] [, ...] ) ]
  [ COMMENT '<comment>' ]
  WITH ( 'key' = 'value' [, ...] )
  [ AS <query> ]

CREATE MATERIALIZED TABLE [[catalog_name.]db_name.]table_name
  [ ( [CONSTRAINT constraint_name] PRIMARY KEY ( column_name [, ...] ) NOT ENFORCED ) ]
  [ COMMENT '<comment>' ]
  [ <distribution> ]
  [ PARTITIONED BY ( column_name [, ...] ) ]
  [ WITH ( 'key' = 'value' [, ...] ) ]
  [ FRESHNESS = INTERVAL '<num>' { SECOND | MINUTE | HOUR | DAY } ]
  [ REFRESH_MODE = { CONTINUOUS | FULL } ]
  AS <query>
```

## Data types

```sql
<data_type>:
    BIGINT | BOOLEAN | { CHAR | CHARACTER }[(n)] | { DECIMAL | DEC | NUMERIC }[(p[, s])] | DOUBLE [PRECISION] | FLOAT
  | REAL | INT | INTEGER | SMALLINT | STRING | TINYINT | { VARCHAR | CHAR VARYING }[(n)]
  | BINARY[(n)] | VARBINARY[(n)] | BYTES
  | DATE | TIME[(p)] [WITHOUT TIME ZONE] | TIMESTAMP[(p)] [WITHOUT TIME ZONE] | TIMESTAMP[(p)] WITH LOCAL TIME ZONE
  | TIMESTAMP_LTZ[(p)]
  | INTERVAL { YEAR | MONTH | DAY | HOUR | MINUTE | SECOND }[(p)] [ TO { MONTH | HOUR | MINUTE | SECOND }[(p)] ]
  | ARRAY<<data_type> [NOT NULL]>
  | MAP<<data_type> [NOT NULL], <data_type> [NOT NULL]>
  | MULTISET<<data_type> [NOT NULL]>
  | ROW<field_name <data_type> [NOT NULL] ['<description>'] [, ...]>
  | ROW(field_name <data_type> [NOT NULL] ['<description>'] [, ...])
  | <data_type> { ARRAY | MULTISET }
  | VARIANT
  | RAW('<class>', '<snapshot>')
  | STRUCTURED<'<class>', field_name <data_type> [NOT NULL] ['<description>'] [, ...]>
```

## Queries

```sql
<query>:
  [ WITH cte_name [ ( column_name [, ...] ) ] AS ( <query> ) [, ...] ]
  <query_term> [ { UNION | INTERSECT | EXCEPT } [ ALL | DISTINCT ] <query_term> ] ...
  [ ORDER BY <expression> [ ASC | DESC ] [ NULLS { FIRST | LAST } ] [, ...] ]
  [ LIMIT { n | ALL } ] [ OFFSET n [ ROW | ROWS ] ] | [ OFFSET n { ROW | ROWS } ] [ FETCH { FIRST | NEXT } n { ROW | ROWS } ONLY ]

<query_term>: <select> | VALUES ( <expression> [, ...] ) [, ...] | TABLE table_name | ( <query> )

<select>:
  SELECT [ ALL | DISTINCT ] { * | <expression> [ [AS] alias ] } [, ...]
  [ FROM <table_reference> [, ...] ]
  [ WHERE <condition> ]
  [ GROUP BY { <expression> | () | GROUPING SETS ( ... ) | ROLLUP ( ... ) | CUBE ( ... ) } [, ...] ]
  [ HAVING <condition> ]
  [ WINDOW window_name AS ( <window_specification> ) [, ...] ]
  [ QUALIFY <condition> ]

<table_reference>:
    [[catalog_name.]db_name.]table_name [ [AS] alias [ ( column_name [, ...] ) ] ]
  | ( <query> ) [ [AS] alias [ ( column_name [, ...] ) ] ]
  | LATERAL ( <query> ) | [ LATERAL ] TABLE ( function_name(...) ) | function_name(...)
  | UNNEST ( <expression> ) [ WITH ORDINALITY ]
  | <table_reference> [ INNER | { LEFT | RIGHT | FULL } [OUTER] ] JOIN <table_reference> [ ON <condition> | USING ( ... ) ]
  | <table_reference> { CROSS JOIN | NATURAL [ LEFT | RIGHT | FULL ] JOIN } <table_reference>
```

Sub-queries are also supported as a value, `(SELECT MAX(a) FROM t)`, and in `EXISTS`, `IN` and comparisons with `ALL`,
`ANY` and `SOME`. The column names given after an alias replace those of the table, sub-query or common table expression in
the suggestions.

`LEFT SEMI JOIN`, `LEFT ANTI JOIN`, `LIMIT 1, 2` and `MINUS` don't exist in Flink and are reported.

### Operators

| Group         | Supported                                                                                                  |
| ------------- | ---------------------------------------------------------------------------------------------------------- |
| comparison    | `=`, `<>`, `<`, `<=`, `>`, `>=`, `IS [NOT] DISTINCT FROM`, `IS [NOT] { NULL \| TRUE \| FALSE \| UNKNOWN }` |
| patterns      | `[NOT] LIKE '...' [ ESCAPE '.' ]`, `[NOT] SIMILAR TO '...' [ ESCAPE '.' ]`                                 |
| ranges, lists | `[NOT] BETWEEN [ SYMMETRIC \| ASYMMETRIC ] ... AND ...`, `[NOT] IN (...)`, `(a, b) IN (...)`, `OVERLAPS`   |
| JSON          | `IS [NOT] JSON [ VALUE \| SCALAR \| ARRAY \| OBJECT ]`                                                     |
| strings       | `\|\|` concatenates strings                                                                                |
| arithmetic    | `+`, `-`, `*`, `/`, `%`                                                                                    |

`!=`, `==`, `&&`, `!`, `<=>`, `ILIKE`, `DIV`, `REGEXP`, `RLIKE` and the bitwise operators aren't available in Flink SQL and are reported.
Use `<>`, `AND`, `NOT`, `IS NOT DISTINCT FROM` and the `REGEXP(a, b)` function instead.

### Functions with a special syntax

```sql
EXTRACT(<unit> FROM x)
TRIM([ BOTH | LEADING | TRAILING ] [ 'chars' ] FROM x)
SUBSTRING(x FROM start [ FOR length ])
POSITION(x IN y [ FROM start ])
OVERLAY(x PLACING y FROM start [ FOR length ])
{ CEIL | FLOOR }(x [ TO <unit> ])
TIMESTAMPADD(<unit>, n, x), TIMESTAMPDIFF(<unit>, x, y)
TRY_CAST(x AS <data_type>)
JSON_EXISTS(x, '<path>' [ { TRUE | FALSE | UNKNOWN | ERROR } ON ERROR ])
JSON_VALUE(x, '<path>' [ RETURNING <data_type> ] [ { NULL | ERROR | DEFAULT y } ON EMPTY ] [ { NULL | ERROR | DEFAULT y } ON ERROR ])
JSON_QUERY(x, '<path>' [ RETURNING <data_type> ] [ { WITHOUT | WITH [ CONDITIONAL | UNCONDITIONAL ] } [ARRAY] WRAPPER ]
           [ { NULL | EMPTY ARRAY | EMPTY OBJECT | ERROR } ON { EMPTY | ERROR } ])
JSON_OBJECT([ [KEY] 'k' VALUE v [, ...] ] [ { NULL | ABSENT } ON NULL ]), JSON_ARRAY([ v [, ...] ] [ { NULL | ABSENT } ON NULL ])
JSON_OBJECTAGG(...), JSON_ARRAYAGG(...)
f(argument_name => value [, ...])
```

The usual form with commas, e.g. `TRIM(x)` or `SUBSTRING(x, 1, 2)`, is supported too.

### Aggregates and windows

```sql
<aggregate>:
  f([ DISTINCT ] x [, ...] [ ORDER BY ... ]) [ { IGNORE | RESPECT } NULLS ] [ WITHIN GROUP ( ORDER BY ... ) ]
    [ FILTER ( WHERE <condition> ) ] [ OVER { window_name | ( <window_specification> ) } ]

<window_specification>:
  [ window_name ] [ PARTITION BY <expression> [, ...] ] [ ORDER BY ... ]
  [ { ROWS | RANGE } { <bound> | BETWEEN <bound> AND <bound> } ]

<bound>: UNBOUNDED { PRECEDING | FOLLOWING } | CURRENT ROW | { n | INTERVAL '<value>' <unit> } { PRECEDING | FOLLOWING }
```

`OVER` is accepted after any function, also after user-defined ones. `ORDER BY` in the arguments is accepted for
`ARRAY_AGG` and `JSON_ARRAYAGG`.

### Pattern matching

```sql
SELECT ... FROM table_name MATCH_RECOGNIZE (
  [ PARTITION BY column_name [, ...] ]
  [ ORDER BY ... ]
  [ MEASURES <expression> AS alias [, ...] ]
  [ ONE ROW PER MATCH | ALL ROWS PER MATCH ]
  [ AFTER MATCH SKIP { PAST LAST ROW | TO NEXT ROW | TO [ FIRST | LAST ] variable } ]
  PATTERN ( ... ) [ WITHIN INTERVAL '<value>' <unit> ]
  [ SUBSET variable = ( variable [, ...] ) [, ...] ]
  DEFINE variable AS <condition> [, ...]
) [ [AS] alias ]
```

The columns of the table are suggested after a pattern variable (`A.|`). Outside of the clause the partition columns and
the aliases of the measures are suggested.

## Nested types in queries

```sql
SELECT t.row_col.field.sub_field          -- ROW field access, a ROW can contain a ROW
SELECT arr[1], arr[1].field               -- ARRAY element access (1-based)
SELECT map_col['key'], map_col['key'].field
SELECT `column.with.dots`                 -- a column name with dots is backticked as a whole
SELECT ROW(1, 'a'), ARRAY[1, 2], MAP['k', 1]
SELECT CAST(x AS ROW<a INT>), CAST(y AS ARRAY<STRING>)
SELECT ... FROM tbl CROSS JOIN UNNEST(tbl.arr) AS u (item)
```

The fields of an array item or a map value are suggested after the element access only (`arr[1].|`,
`map_col['key'].|`), `arr.field` is invalid in Flink. An asterisk after an element access (`arr[1].*`,
`arr[1].field.*`) is reported as a syntax error as Flink rejects it too, `row_col.*` is fine. The elements of a `MULTISET` can't be accessed. In the assist
panel a map key is inserted as `MAP_KEYS(map_col)` and an element of a multiset as the multiset column itself.

The columns of a CTE or sub-query are resolved to the columns they are selected from, so nested fields are suggested for
these as well, e.g. `item.|` below suggests the fields of the elements of `arr`:

```sql
WITH src AS (SELECT t.arr[1] AS item, t.row_col.* FROM tbl t) SELECT s.item.field FROM src s
```

The fields of calculated columns, e.g. `upper(x) AS y`, are not suggested as the type isn't known.

## Interval literals

```sql
INTERVAL '<value>' <unit> [ TO <unit> ]

<unit>: YEAR[S] | QUARTER[S] | MONTH[S] | WEEK[S] | DAY[S] | HOUR[S] | MINUTE[S] | SECOND[S], with an optional precision, e.g. DAY(3)
```

## Window table-valued functions

```sql
SELECT ... FROM { TABLE(<window_function>) | <window_function> } [ [AS] alias ]

<window_function>:
    TUMBLE(<data>, <timecol>, size [, offset])
  | HOP(<data>, <timecol>, slide, size [, offset])
  | CUMULATE(<data>, <timecol>, step, size [, offset])
  | SESSION(<data> [ PARTITION BY { column_name | ( column_name [, ...] ) } ], <timecol>, gap)

<data>:    [DATA =>] TABLE [[catalog_name.]db_name.]table_name
<timecol>: [TIMECOL =>] DESCRIPTOR(column_name)
```

The short form without `TABLE(...)` is supported as well, `SELECT ... FROM TUMBLE(TABLE t, ...)`, and so is a sub-query as
the data, `TUMBLE((SELECT ...), ...)`. Every argument can be named, e.g. `SIZE => INTERVAL '10' MINUTES`. Multiple `PARTITION BY` columns of `SESSION`
need parentheses (`PARTITION BY a, b, DESCRIPTOR(ts)` is ambiguous for the parser).

Autocomplete suggests the function names in `FROM` and after `TABLE(`, tables after `TABLE`, `DESCRIPTOR`, the columns of the table
in `DESCRIPTOR(...)` and `PARTITION BY`, and `INTERVAL` for the sizes. Outside of the function the columns of the table
are suggested together with the window columns `window_start`, `window_end` and `window_time`.

## Table functions, process table functions and models

```sql
SELECT ... FROM t, LATERAL TABLE(split(a)) AS s (word)
SELECT ... FROM t LEFT JOIN LATERAL TABLE(split(a)) AS s (word) ON TRUE
SELECT ... FROM f(input => TABLE t PARTITION BY a ORDER BY ts, uid => 'my-uid')
SELECT ... FROM ML_PREDICT(TABLE t, MODEL m, DESCRIPTOR(a, b) [, MAP['key', 'value'] ])
SELECT ... FROM t, LATERAL TABLE(VECTOR_SEARCH(TABLE v, DESCRIPTOR(embedding), t.embedding, 10)) AS s
```

The columns that a function returns aren't known, only those listed after the alias are suggested.

## Lookup joins and temporal joins

```sql
SELECT ... FROM left_table [ [AS] alias ]
  [ LEFT ] JOIN [[catalog_name.]db_name.]table_name FOR SYSTEM_TIME AS OF <time> [ [AS] alias ] ON <join_condition>

-- time travel, for catalogs that support it
SELECT ... FROM [[catalog_name.]db_name.]table_name FOR SYSTEM_TIME AS OF TIMESTAMP '2024-01-01 00:00:00' [ [AS] alias ]
```

The alias has to come after the clause, `table_name AS alias FOR SYSTEM_TIME ...` is reported as a syntax error as Flink
rejects it too. `SYSTEM_TIME` and `OF` are reserved keywords.

Autocomplete suggests `FOR SYSTEM_TIME AS OF` after a joined table without an alias. After `AS OF` the columns of the
tables before the join are suggested, as `<time>` has to be a time attribute of the left side. The joined table and its
alias are available everywhere else in the query. The parser doesn't check whether the column is a time attribute or
whether the connector of the table supports lookups.
