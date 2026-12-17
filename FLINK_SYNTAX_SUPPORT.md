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

- Object names are `[db_name.]object_name`. Catalog-qualified names (`catalog.db.object`) are in general reported as
  syntax errors, the catalog is selected in the left assist panel or with `USE CATALOG` instead. They are only accepted,
  without any suggestions for the catalog or what follows it, in:
  - `DESCRIBE catalog.db.table`, which gets no table metadata,
  - `SHOW ... { FROM | IN } catalog.db` for tables, views, materialized tables, functions, procedures and models,
  - function calls, e.g. ``SELECT `catalog`.`db`.`my_function`(a)``. User functions from outside the current database
    are inserted this way by autocomplete.
- `USE CATALOG catalog_name` and `USE catalog_name.db_name` are not in the grammar, so the editor reports them as syntax
  errors. They can still be executed and Hue then follows the change of the catalog, see
  `desktop/core/src/desktop/js/sql/flinkCatalogStatement.ts`. `USE db_name` is supported.
- Catalog, model, job and jar names are accepted as identifiers or strings but are not suggested. Functions are suggested
  in expressions, but not in statements like `DROP FUNCTION` or `DESCRIBE FUNCTION`.
- `CREATE`/`ALTER`/`DROP MATERIALIZED TABLE`, `DESCRIBE DATABASE`, `DESCRIBE ... EXTENDED` for tables and
  `LATERAL TABLE(...)` are not supported.
- Keywords that Flink reserves (e.g. `ARRAY`, `MAP`, `MULTISET`, `ROW`, `UNNEST`, `INTERVAL`, `PRIMARY`,
  `CONSTRAINT`, `FUNCTION`, `EXECUTE`, `FOR`, `OF`, `SYSTEM_TIME`, `USING`) are reserved here too and need backticks as names. The other
  DDL keywords (e.g. `MODEL`, `JOB`, `CATALOG`, `EXTENDED`, `WATERMARK`, `TEMPORARY`, `ADD`, `RENAME`, `REPLACE`,
  `DISTRIBUTION`, `KEY`, `USER`, `FIRST`, `METADATA`, `LANGUAGE`, `DAY`, `SECOND`) remain usable as identifiers, see
  `NonReservedKeyword` in the grammar files.
- As `WATERMARK` and `DISTRIBUTION` are non-reserved, `ALTER TABLE t DROP WATERMARK` is the same statement as dropping
  a column named `watermark`, as in Flink.
- The editor splits statements at `;` before parsing, so the statements of a statement set are parsed one by one:
  `EXECUTE STATEMENT SET BEGIN` with the first `INSERT`, then the following `INSERT`s, then `END` on its own.
- Column suggestions inside `CREATE TABLE` (e.g. in `PRIMARY KEY (...)` or `WATERMARK FOR ...`) are not available, as
  the columns are defined by the same statement.

## Grammar files

| File                                       | Content                                                                                                                                 |
| ------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------- |
| `jison/sql_ddl_common.jison`               | shared parts: `WITH (...)`, `COMMENT`, column definitions, watermark, primary key, distribution, keywords after `CREATE`/`DROP`/`ALTER` |
| `jison/create/sql_data_types.jison`        | data types                                                                                                                              |
| `jison/create/sql_create.jison`            | `CREATE` and `REPLACE`                                                                                                                  |
| `jison/alter/sql_alter.jison`              | `ALTER`                                                                                                                                 |
| `jison/drop/sql_drop.jison`                | `DROP`                                                                                                                                  |
| `jison/describe/sql_describe.jison`        | `DESCRIBE` / `DESC`                                                                                                                     |
| `jison/insert/sql_insert.jison`            | `INSERT` and `EXECUTE STATEMENT SET`                                                                                                    |
| `jison/insert/sql_statement_set_end.jison` | `END` of a statement set (syntax parser only)                                                                                           |
| `jison/show/sql_show.jison`                | `SHOW`                                                                                                                                  |
| `jison/sql_nested_types.jison`             | nested types in queries (element access, constructors, `UNNEST`, `CAST`)                                                                |
| `jison/sql_interval.jison`                 | interval literals                                                                                                                       |
| `jison/sql_window_tvf.jison`               | window table-valued functions                                                                                                           |
| `jison/sql_system_time.jison`              | lookup and temporal joins (`FOR SYSTEM_TIME AS OF`), timestamp literals                                                                 |

Regenerate the parsers with `node generateParsers.js flinkAutocompleteParser flinkSyntaxParser` in `tools/jison`.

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

SHOW CREATE TABLE [db_name.]table_name
SHOW CREATE VIEW [db_name.]view_name
SHOW CREATE MATERIALIZED TABLE [db_name.]table_name
SHOW CREATE MODEL [db_name.]model_name

SHOW COLUMNS { FROM | IN } [db_name.]table_name [ [NOT] LIKE '<pattern>' ]
SHOW PARTITIONS [db_name.]table_name [ PARTITION (key1 = val1, ...) ]

SHOW [FULL] MODULES
SHOW JARS
SHOW JOBS
```

## DESCRIBE

```sql
{ DESCRIBE | DESC } [[catalog_name.]db_name.]table_name
{ DESCRIBE | DESC } CATALOG [EXTENDED] catalog_name
{ DESCRIBE | DESC } FUNCTION [EXTENDED] [db_name.]function_name
{ DESCRIBE | DESC } MODEL [EXTENDED] [db_name.]model_name
{ DESCRIBE | DESC } JOB '<job_id>'
```

## DROP

```sql
DROP [TEMPORARY] TABLE [IF EXISTS] [db_name.]table_name
DROP [TEMPORARY] VIEW [IF EXISTS] [db_name.]view_name
DROP [TEMPORARY] MODEL [IF EXISTS] [db_name.]model_name
DROP [TEMPORARY | TEMPORARY SYSTEM] FUNCTION [IF EXISTS] [db_name.]function_name
DROP DATABASE [IF EXISTS] db_name [ RESTRICT | CASCADE ]
DROP CATALOG [IF EXISTS] catalog_name
```

## ALTER

```sql
ALTER TABLE [IF EXISTS] [db_name.]table_name {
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

ALTER VIEW [db_name.]view_name RENAME TO new_view_name
ALTER VIEW [db_name.]view_name AS <select_statement>

ALTER DATABASE db_name SET ( 'key' = 'value' [, ...] )

ALTER CATALOG catalog_name { SET ( 'key' = 'value' [, ...] ) | RESET ( 'key' [, ...] ) | COMMENT '<comment>' }

ALTER [TEMPORARY | TEMPORARY SYSTEM] FUNCTION [IF EXISTS] [db_name.]function_name
  AS '<identifier>' [ LANGUAGE { JAVA | SCALA | PYTHON } ]

ALTER MODEL [IF EXISTS] [db_name.]model_name
  { SET ( 'key' = 'value' [, ...] ) | RESET ( 'key' [, ...] ) | RENAME TO new_model_name }
```

## INSERT

```sql
[EXECUTE] INSERT { INTO | OVERWRITE } [db_name.]table_name
  [ PARTITION ( key1 = val1 [, ...] ) ] [ ( column_name [, ...] ) ] <select_statement>

[EXECUTE] INSERT { INTO | OVERWRITE } [db_name.]table_name
  [ PARTITION ( key1 = val1 [, ...] ) ] [ ( column_name [, ...] ) ] VALUES ( val1 [, ...] ) [, ...]

EXECUTE STATEMENT SET
BEGIN
  <insert_statement>;
  [ <insert_statement>; ... ]
END
```

## CREATE

```sql
CREATE [TEMPORARY] TABLE [IF NOT EXISTS] [db_name.]table_name (
    <column_definition> [, ...]
    [, WATERMARK FOR column_name AS <expression> ]
    [, [CONSTRAINT constraint_name] PRIMARY KEY ( column_name [, ...] ) NOT ENFORCED ]
  )
  [ COMMENT '<comment>' ]
  [ <distribution> ]
  [ PARTITIONED BY ( column_name [, ...] ) ]
  [ WITH ( 'key' = 'value' [, ...] ) ]
  [ LIKE [db_name.]source_table [ ( <like_option> [, ...] ) ] | AS <select_statement> ]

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

[CREATE OR] REPLACE TABLE [db_name.]table_name [ ( <column_definition> [, ...] ... ) ]
  [ COMMENT '<comment>' ] [ <distribution> ] [ WITH ( 'key' = 'value' [, ...] ) ]
  AS <select_statement>

CREATE CATALOG [IF NOT EXISTS] catalog_name [ COMMENT '<comment>' ] WITH ( 'key' = 'value' [, ...] )

CREATE DATABASE [IF NOT EXISTS] db_name [ COMMENT '<comment>' ] [ WITH ( 'key' = 'value' [, ...] ) ]

CREATE [TEMPORARY] VIEW [IF NOT EXISTS] [db_name.]view_name [ ( column_name [, ...] ) ]
  [ COMMENT '<comment>' ] AS <select_statement>

CREATE [TEMPORARY | TEMPORARY SYSTEM] FUNCTION [IF NOT EXISTS] [db_name.]function_name
  AS '<identifier>' [ LANGUAGE { JAVA | SCALA | PYTHON } ]
  [ USING JAR '<path>.jar' [, JAR '<path>.jar' ...] ]
  [ WITH ( 'key' = 'value' [, ...] ) ]

CREATE [TEMPORARY] MODEL [IF NOT EXISTS] [db_name.]model_name
  [ INPUT ( column_name <data_type> [COMMENT '<comment>'] [, ...] )
    OUTPUT ( column_name <data_type> [COMMENT '<comment>'] [, ...] ) ]
  [ COMMENT '<comment>' ]
  WITH ( 'key' = 'value' [, ...] )
```

## Data types

```sql
<data_type>:
    BIGINT | BOOLEAN | CHAR[(n)] | DECIMAL[(p[, s])] | DOUBLE | FLOAT | INT | SMALLINT | STRING
  | TINYINT | VARCHAR[(n)] | BINARY[(n)] | VARBINARY[(n)] | BYTES
  | DATE | TIME[(p)] [WITHOUT TIME ZONE] | TIMESTAMP[(p)] [WITHOUT TIME ZONE] | TIMESTAMP[(p)] WITH LOCAL TIME ZONE
  | TIMESTAMP_LTZ[(p)]
  | INTERVAL { YEAR | MONTH | DAY | HOUR | MINUTE | SECOND }[(p)] [ TO { MONTH | HOUR | MINUTE | SECOND }[(p)] ]
  | ARRAY<<data_type> [NOT NULL]>
  | MAP<<data_type> [NOT NULL], <data_type> [NOT NULL]>
  | MULTISET<<data_type> [NOT NULL]>
  | ROW<field_name <data_type> [NOT NULL] ['<description>'] [, ...]>
  | ROW(field_name <data_type> [NOT NULL] ['<description>'] [, ...])
```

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

<unit>: YEAR[S] | MONTH[S] | DAY[S] | HOUR[S] | MINUTE[S] | SECOND[S]
```

## Window table-valued functions

```sql
SELECT ... FROM TABLE(<window_function>) [ [AS] alias ]

<window_function>:
    TUMBLE(<data>, <timecol>, size [, offset])
  | HOP(<data>, <timecol>, slide, size [, offset])
  | CUMULATE(<data>, <timecol>, step, size [, offset])
  | SESSION(<data> [ PARTITION BY { column_name | ( column_name [, ...] ) } ], <timecol>, gap)

<data>:    [DATA =>] TABLE [db_name.]table_name
<timecol>: [TIMECOL =>] DESCRIPTOR(column_name)
```

Every argument can be named, e.g. `SIZE => INTERVAL '10' MINUTES`. Multiple `PARTITION BY` columns of `SESSION`
need parentheses (`PARTITION BY a, b, DESCRIPTOR(ts)` is ambiguous for the parser).

Autocomplete suggests the function names after `TABLE(`, tables after `TABLE`, `DESCRIPTOR`, the columns of the table
in `DESCRIPTOR(...)` and `PARTITION BY`, and `INTERVAL` for the sizes. Outside of the function the columns of the table
are suggested together with the window columns `window_start`, `window_end` and `window_time`.

## Lookup joins and temporal joins

```sql
SELECT ... FROM left_table [ [AS] alias ]
  [ LEFT ] JOIN [db_name.]table_name FOR SYSTEM_TIME AS OF <time> [ [AS] alias ] ON <join_condition>

-- time travel, for catalogs that support it
SELECT ... FROM [db_name.]table_name FOR SYSTEM_TIME AS OF TIMESTAMP '2024-01-01 00:00:00' [ [AS] alias ]
```

The alias has to come after the clause, `table_name AS alias FOR SYSTEM_TIME ...` is reported as a syntax error as Flink
rejects it too. `SYSTEM_TIME` and `OF` are reserved keywords.

Autocomplete suggests `FOR SYSTEM_TIME AS OF` after a joined table without an alias. After `AS OF` the columns of the
tables before the join are suggested, as `<time>` has to be a time attribute of the left side. The joined table and its
alias are available everywhere else in the query. The parser doesn't check whether the column is a time attribute or
whether the connector of the table supports lookups.
