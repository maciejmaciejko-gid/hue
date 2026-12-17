// Licensed to Cloudera, Inc. under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  Cloudera, Inc. licenses this file
// to you under the Apache License, Version 2.0 (the
// 'License'); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an 'AS IS' BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
import flinkSyntaxParser from '../flinkSyntaxParser';
import { RESERVED_WORDS } from 'sql/reference/flink/reservedKeywords';

// Statements of Flink SQL 2.2, one per line
const lines = text =>
  text
    .split('\n')
    .map(line => line.trim())
    .filter(line => line.length);

const itShouldAccept = text =>
  lines(text).forEach(statement => {
    it(`should accept "${statement}"`, () => {
      expect(flinkSyntaxParser.parseSyntax(statement, '')).toBeFalsy();
    });
  });

const itShouldReject = text =>
  lines(text).forEach(statement => {
    it(`should reject "${statement}"`, () => {
      expect(flinkSyntaxParser.parseSyntax(statement + ' ', '')).toBeTruthy();
    });
  });

describe('flinkSyntaxParser.js Flink 2.2 syntax', () => {
  beforeAll(() => {
    flinkSyntaxParser.yy.parseError = function (str, hash) {
      flinkSyntaxParser.yy.error = hash;
    };
  });

  describe('Session statements', () => {
    itShouldAccept(`
      SET
      SET 'execution.runtime-mode' = 'batch'
      SET execution.runtime-mode = batch
      SET table.exec.source.idle-timeout = 5 min
      RESET
      RESET 'execution.runtime-mode'
      RESET table.exec.source.idle-timeout
      USE db
      USE \`my.db\`
      USE cat.db
      USE CATALOG cat
    `);
    itShouldReject(`
      SET 'a'
      SET 'a' =
      SET 'a' 'b'
      RESET 'a' 'b'
      USE a.b.c
      USE CATALOG a.b
    `);
  });

  describe('EXPLAIN and compiled plans', () => {
    itShouldAccept(`
      EXPLAIN SELECT * FROM t
      EXPLAIN PLAN FOR SELECT * FROM t
      EXPLAIN ESTIMATED_COST, CHANGELOG_MODE, JSON_EXECUTION_PLAN, PLAN_ADVICE SELECT * FROM t
      EXPLAIN INSERT INTO t SELECT * FROM u
      EXPLAIN CREATE TABLE t AS SELECT * FROM u
      EXPLAIN REPLACE TABLE t AS SELECT * FROM u
      EXPLAIN WITH a AS (SELECT 1) SELECT * FROM a
      COMPILE PLAN 'file:///tmp/plan.json' FOR INSERT INTO t SELECT * FROM u
      COMPILE PLAN 'file:///tmp/plan.json' IF NOT EXISTS FOR INSERT INTO t SELECT * FROM u
      COMPILE AND EXECUTE PLAN 'file:///tmp/plan.json' FOR INSERT INTO t SELECT * FROM u
      EXECUTE PLAN 'file:///tmp/plan.json'
      EXECUTE SELECT * FROM t
      SELECT plan, compile FROM t
    `);
    itShouldReject(`
      EXPLAIN
      EXPLAIN PLAN SELECT 1
      EXPLAIN FOO SELECT 1
      COMPILE PLAN FOR INSERT INTO t SELECT 1
      COMPILE PLAN 'a' FOR SELECT 1
      EXECUTE PLAN
    `);
  });

  describe('DELETE, CALL, ANALYZE, DESCRIBE and STOP JOB', () => {
    itShouldAccept(`
      DELETE FROM t
      DELETE FROM db.t WHERE a = 1 AND b IS NULL
      DELETE FROM t AS x WHERE x.a = 1
      CALL proc()
      CALL db.proc('a', 1)
      CALL cat.sys.proc('a', 1)
      ANALYZE TABLE t COMPUTE STATISTICS
      ANALYZE TABLE t PARTITION (a = 1, b) COMPUTE STATISTICS FOR COLUMNS c, d
      ANALYZE TABLE t COMPUTE STATISTICS FOR ALL COLUMNS
      DESCRIBE EXTENDED t
      DESC EXTENDED db.t
      DESCRIBE DATABASE db
      DESCRIBE DATABASE EXTENDED db
      STOP JOB '228d70913eab60dda85c5e7f78b5782c'
      STOP JOB '228d70913eab60dda85c5e7f78b5782c' WITH SAVEPOINT
      STOP JOB '228d70913eab60dda85c5e7f78b5782c' WITH SAVEPOINT WITH DRAIN
    `);
    itShouldReject(`
      DELETE t
      DELETE FROM t WHERE
      CALL proc
      ANALYZE TABLE t
      ANALYZE TABLE t COMPUTE STATISTICS FOR
      STOP JOB abc
      STOP JOB 'a' WITH DRAIN
    `);
  });

  describe('Expressions', () => {
    itShouldAccept(`
      SELECT a || b || 'c' FROM t
      SELECT 1.5E-3, 1e5, -a FROM t
      SELECT 'it''s' FROM t
      SELECT * FROM t WHERE d = DATE '2024-01-01' AND tm > TIME '10:00:00' AND ts < TIMESTAMP '2024-01-01 00:00:00'
      SELECT TIMESTAMP WITH LOCAL TIME ZONE '2024-01-01 00:00:00'
      SELECT INTERVAL '10' DAY(3), INTERVAL 1 DAY, INTERVAL -'1' HOUR, INTERVAL '2' WEEK
      SELECT a FROM t WHERE a LIKE 'x!%' ESCAPE '!' OR a NOT LIKE 'x' || 'y' ESCAPE '!'
      SELECT a FROM t WHERE a SIMILAR TO 'x+' OR a NOT SIMILAR TO 'y' ESCAPE '!'
      SELECT a FROM t WHERE a BETWEEN SYMMETRIC 2 AND 1 AND b NOT BETWEEN ASYMMETRIC 1 AND 2
      SELECT a FROM t WHERE (a, b) OVERLAPS (c, d)
      SELECT a FROM t WHERE (a > 1) IS UNKNOWN OR (a > 1) IS NOT UNKNOWN
      SELECT a IS JSON, a IS NOT JSON OBJECT FROM t
      SELECT a IS NOT DISTINCT FROM b FROM t
      SELECT CASE a WHEN 1, 2 THEN 'x' ELSE 'y' END FROM t
      SELECT f(x).y, f(x)[1], ROW(1, 2).f0, ARRAY[1, 2][1], (a).b, CAST(a AS ROW<b INT>).b FROM t
      SELECT ARRAY[], MAP[], MULTISET[1, 2], ARRAY(SELECT a FROM t)
      SELECT TRY_CAST(a AS INT), CAST(a AS DOUBLE PRECISION), CAST(a AS INT ARRAY) FROM t
      INSERT INTO t VALUES (-1, 1 + 1, upper('a'), CAST(NULL AS INT))
    `);
    itShouldReject(`
      SELECT a FROM t WHERE a != 1
      SELECT a && b FROM t
      SELECT a <=> b FROM t
      SELECT a FROM t WHERE !a
      SELECT a ^ b FROM t
      SELECT a DIV b FROM t
      SELECT a FROM t WHERE a RLIKE 'x'
      SELECT a FROM t WHERE a REGEXP 'x'
      SELECT a FROM t WHERE a LIKE ANY ('x', 'y')
      SELECT INTERVAL '1' foo
      SELECT f(x).* FROM t
      SELECT CAST(a AS STRING NOT NULL) FROM t
    `);
  });

  describe('Functions with keywords in the arguments', () => {
    itShouldAccept(`
      SELECT EXTRACT(YEAR FROM ts), EXTRACT(EPOCH FROM ts), EXTRACT(DOW FROM ts) FROM t
      SELECT TRIM(a), TRIM(BOTH 'x' FROM a), TRIM(LEADING FROM a), TRIM('x' FROM a) FROM t
      SELECT SUBSTRING(a, 1, 2), SUBSTRING(a FROM 1), SUBSTRING(a FROM 1 FOR 2) FROM t
      SELECT POSITION('x' IN a || 'b'), POSITION('x' IN a FROM 2) FROM t
      SELECT OVERLAY(a PLACING 'x' FROM 1), OVERLAY(a PLACING 'x' FROM 1 FOR 2) FROM t
      SELECT CEIL(a), FLOOR(ts TO DAY), CEILING(ts TO HOUR) FROM t
      SELECT LEFT(a, 1), RIGHT(a, 1), YEAR(ts), HOUR(ts), DATE('2024-01-01') FROM t
      SELECT TIMESTAMPADD(DAY, 1, ts), TIMESTAMPDIFF(HOUR, a, b) FROM t
      SELECT f(a => 1, b => DEFAULT), f(DISTINCT a), f(DEFAULT) FROM t
      SELECT JSON_EXISTS(a, '$.x'), JSON_EXISTS(a, '$.x' TRUE ON ERROR) FROM t
      SELECT JSON_VALUE(a, '$.x' RETURNING INT DEFAULT 1 ON EMPTY NULL ON ERROR) FROM t
      SELECT JSON_QUERY(a, '$.x' RETURNING ARRAY<STRING> WITH CONDITIONAL ARRAY WRAPPER NULL ON EMPTY EMPTY OBJECT ON ERROR) FROM t
      SELECT JSON_QUERY(a, '$.x' WITHOUT ARRAY WRAPPER), JSON_QUERY(a, '$.x' WITH WRAPPER) FROM t
      SELECT JSON_OBJECT(), JSON_OBJECT('a' VALUE 1, KEY 'b' VALUE c ABSENT ON NULL), JSON_OBJECT('a': 1) FROM t
      SELECT JSON_ARRAY(), JSON_ARRAY(1, a NULL ON NULL) FROM t
      SELECT JSON_OBJECTAGG(a VALUE b), JSON_ARRAYAGG(a ORDER BY b NULL ON NULL) FROM t
    `);
    itShouldReject(`
      SELECT EXTRACT(ts) FROM t
      SELECT SUBSTR(a FROM 2) FROM t
      SELECT JSON_OBJECT('a', 1) FROM t
      SELECT TRIM(BOTH a) FROM t
    `);
  });

  describe('Queries', () => {
    itShouldAccept(`
      SELECT a FROM t ORDER BY a ASC NULLS FIRST, b DESC NULLS LAST
      SELECT a FROM t LIMIT ALL
      SELECT a FROM t LIMIT 10 OFFSET 5
      SELECT a FROM t OFFSET 3 ROWS
      SELECT a FROM t ORDER BY a OFFSET 3 ROWS FETCH NEXT 5 ROWS ONLY
      SELECT a FROM t FETCH FIRST 1 ROW ONLY
      SELECT * FROM t JOIN u USING (a, b)
      SELECT * FROM t NATURAL JOIN u
      SELECT * FROM t NATURAL LEFT JOIN u
      SELECT * FROM t LEFT JOIN (u JOIN v ON u.a = v.a) ON t.a = u.a
      SELECT * FROM t AS x (a, b)
      SELECT x.a FROM (VALUES (1, 'a'), (2, 'b')) AS x (a, b)
      WITH x (a, b) AS (SELECT 1, 2) SELECT a FROM x
      WITH x AS (VALUES (1)), y AS (TABLE t) SELECT * FROM x, y
      VALUES (1, 'a'), (2, 'b')
      TABLE t
      SELECT a FROM t INTERSECT SELECT a FROM u
      SELECT a FROM t EXCEPT ALL SELECT a FROM u UNION DISTINCT SELECT a FROM v
      (SELECT a FROM t) UNION ALL (SELECT a FROM u) ORDER BY a LIMIT 3
      SELECT * FROM ((SELECT a FROM t) UNION (SELECT a FROM u) ORDER BY a) AS x
      SELECT (SELECT MAX(a) FROM u), a FROM t
      SELECT a FROM t WHERE a = (SELECT MAX(a) FROM u)
      SELECT a FROM t WHERE a > ALL (SELECT a FROM u) OR a = ANY (1, 2) OR a <> SOME (SELECT a FROM u)
      SELECT a FROM t WHERE (a, b) IN (SELECT a, b FROM u) AND (a, b) NOT IN ((1, 2), (3, 4))
      INSERT INTO t (SELECT a FROM u)
      INSERT INTO t TABLE u
      INSERT INTO t (a, r.b) SELECT a, b FROM u
    `);
    itShouldReject(`
      SELECT a FROM t LIMIT 1, 2
      SELECT a FROM t LIMIT 10 FETCH FIRST 3 ROWS ONLY
      SELECT a FROM t FETCH NEXT ROW ONLY
      SELECT a FROM t OFFSET 3 ROWS LIMIT 10
      SELECT * FROM t LEFT SEMI JOIN u ON t.a = u.a
      SELECT * FROM t OUTER JOIN u
      SELECT * FROM t LEFT INNER JOIN u
      SELECT * FROM (t)
      SELECT * FROM VALUES (1, 2)
      SELECT a FROM t MINUS SELECT a FROM u
    `);
  });

  describe('Table functions', () => {
    itShouldAccept(`
      SELECT * FROM TUMBLE(TABLE t, DESCRIPTOR(ts), INTERVAL '10' MINUTES)
      SELECT * FROM HOP(DATA => TABLE c.d.t, TIMECOL => DESCRIPTOR(ts), SLIDE => INTERVAL '5' MINUTES, SIZE => INTERVAL '10' MINUTES) AS w
      SELECT * FROM TUMBLE((SELECT * FROM t), DESCRIPTOR(ts), INTERVAL '10' MINUTES)
      SELECT * FROM SESSION(TABLE t PARTITION BY (a, b), DESCRIPTOR(ts), INTERVAL '10' MINUTES)
      SELECT * FROM t, LATERAL TABLE(split(a)) AS s (word)
      SELECT * FROM t LEFT JOIN LATERAL TABLE(split(a)) AS s (word) ON TRUE
      SELECT * FROM t, LATERAL (SELECT * FROM u WHERE u.a = t.a)
      SELECT * FROM TABLE(f(1))
      SELECT * FROM db.f(1) AS x (a)
      SELECT * FROM f(input => TABLE t PARTITION BY a ORDER BY ts DESC, uid => 'my-uid')
      SELECT * FROM f((SELECT * FROM t) PARTITION BY a)
      SELECT * FROM ML_PREDICT(TABLE t, MODEL db.m, DESCRIPTOR(a, b))
      SELECT * FROM ML_PREDICT(input => TABLE t, model => MODEL m, args => DESCRIPTOR(a), config => MAP['async', 'true'])
      SELECT * FROM t, LATERAL TABLE(VECTOR_SEARCH(TABLE v, DESCRIPTOR(emb), t.emb, 10)) AS s
      SELECT * FROM t CROSS JOIN UNNEST(arr) WITH ORDINALITY AS u (x, i)
    `);
    itShouldReject(`
      SELECT * FROM TUMBLE(TABLE t)
      SELECT * FROM f(TABLE (t))
      SELECT * FROM t, LATERAL t
    `);
  });

  describe('Windows and aggregates', () => {
    itShouldAccept(`
      SELECT SUM(a) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW) FROM t
      SELECT SUM(a) OVER (PARTITION BY b ORDER BY ts ROWS UNBOUNDED PRECEDING) FROM t
      SELECT SUM(a) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) FROM t
      SELECT SUM(a) OVER w, NTILE(4) OVER (w ORDER BY b) FROM t WINDOW w AS (PARTITION BY a), v AS (ORDER BY b)
      SELECT a, ROW_NUMBER() OVER (ORDER BY b) AS rn FROM t QUALIFY rn = 1
      SELECT a, COUNT(*) FROM t WHERE b > 1 GROUP BY a HAVING COUNT(*) > 1 WINDOW w AS (ORDER BY a) QUALIFY ROW_NUMBER() OVER w = 1
      SELECT my_function(a) OVER (ORDER BY b), LISTAGG(a) OVER (ORDER BY b), PERCENT_RANK() OVER (ORDER BY b) FROM t
      SELECT FIRST_VALUE(a), LAST_VALUE(a), LAG(a) IGNORE NULLS OVER (ORDER BY b) FROM t
      SELECT COUNT(*) FILTER (WHERE a > 1), my_agg(a) FILTER (WHERE b) OVER (ORDER BY c) FROM t
      SELECT LISTAGG(a) WITHIN GROUP (ORDER BY b) FROM t
      SELECT ARRAY_AGG(DISTINCT a ORDER BY b), ARRAY_AGG(a) FROM t
      SELECT a, b FROM t GROUP BY GROUPING SETS ((a, b), (a), ())
      SELECT a, b, GROUPING(a) FROM t GROUP BY ROLLUP (a, b)
      SELECT a, b FROM t GROUP BY CUBE (a, b), GROUPING SETS (ROLLUP (a), b)
      SELECT COUNT(*) FROM t GROUP BY ()
    `);
    itShouldReject(`
      SELECT my_function(a ORDER BY b) FROM t
      SELECT LISTAGG(a) FILTER (WHERE b) WITHIN GROUP (ORDER BY c) FROM t
      SELECT SUM(a) OVER FROM t
      SELECT COUNT(*) FILTER (a > 1) FROM t
    `);
  });

  describe('MATCH_RECOGNIZE', () => {
    itShouldAccept(`
      SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY a ORDER BY ts MEASURES A.x AS ax, LAST(B.x) AS bx ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW PATTERN (A B+? C{2,}) WITHIN INTERVAL '1' HOUR DEFINE B AS B.x > A.x) AS m
      SELECT m.y FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES FINAL LAST(A.x) AS y AFTER MATCH SKIP TO FIRST A PATTERN ((A | B)+ C) SUBSET S = (A, B) DEFINE A AS A.x > 1, B AS TRUE) m JOIN u ON m.y = u.y
      SELECT * FROM c.d.t AS x MATCH_RECOGNIZE (PATTERN (A) DEFINE A AS A.x > 1) AS m (a, b)
    `);
    itShouldReject(`
      SELECT * FROM t MATCH_RECOGNIZE (PATTERN (A))
      SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES A.x PATTERN (A) DEFINE A AS A.x > 1)
      SELECT * FROM t MATCH_RECOGNIZE (PATTERN (A) DEFINE A AS A.x > 1 ORDER BY ts)
    `);
  });

  describe('Names with a catalog', () => {
    itShouldAccept(`
      SELECT * FROM c.d.t JOIN \`c\`.\`d\`.\`u\` AS x ON x.a = 1
      INSERT INTO c.d.t SELECT * FROM c.d.u
      UPDATE c.d.t SET a = 1 WHERE b = 2
      DELETE FROM c.d.t WHERE a = 1
      TRUNCATE TABLE c.d.t
      CREATE TABLE c.d.t (a INT) WITH ('k' = 'v')
      CREATE VIEW c.d.v AS SELECT * FROM c.d.t
      CREATE DATABASE c.d
      ALTER TABLE c.d.t RENAME TO u
      ALTER DATABASE c.d SET ('k' = 'v')
      DROP TABLE IF EXISTS c.d.t
      DROP DATABASE c.d CASCADE
      DROP FUNCTION c.d.f
      SHOW CREATE TABLE c.d.t
      SHOW COLUMNS FROM c.d.t
      DESCRIBE DATABASE c.d
    `);
    itShouldReject(`
      SELECT * FROM a.b.c.d
      DROP TABLE a.b.c.d
      DROP DATABASE a.b.c
    `);
  });

  describe('DDL', () => {
    itShouldAccept(`
      CREATE TABLE t (a INTEGER, b NUMERIC(10, 2), c DEC, d REAL, e DOUBLE PRECISION, f CHARACTER(3), g CHAR VARYING(5))
      CREATE TABLE t (a VARIANT, b RAW('java.lang.String', 'abc'), c STRUCTURED<'com.x.User', name STRING, age INT NOT NULL>)
      CREATE TABLE t (a INT ARRAY, b INT MULTISET, c ROW<>, d ROW<x INT ARRAY>)
      CREATE TABLE t (r ROW<ts TIMESTAMP(3)>, WATERMARK FOR r.ts AS r.ts - INTERVAL '5' SECOND) WITH ('it''s' = 'a''b')
      CREATE TABLE t (b, a) WITH ('k' = 'v') AS SELECT a, b FROM u
      CREATE TABLE t AS VALUES (1, 2)
      REPLACE TABLE IF NOT EXISTS t AS SELECT 1
      CREATE CATALOG c
      CREATE MODEL m WITH ('k' = 'v') AS SELECT * FROM t
      CREATE FUNCTION f AS 'c.C' LANGUAGE SQL
      ALTER TABLE t ADD r.x INT AFTER r.y
      ALTER TABLE t ADD (r.x INT, b STRING FIRST)
      ALTER TABLE t DROP r.x
      ALTER TABLE t DROP (a, r.x)
      ALTER TABLE t RENAME r.x TO r.y
    `);
    itShouldReject(`
      CREATE TABLE t (a FOO)
      CREATE TABLE t (a RAW)
      CREATE TABLE t (a STRUCTURED<x INT>)
      ALTER TABLE t DROP r.
    `);
  });

  describe('Materialized tables', () => {
    itShouldAccept(`
      CREATE MATERIALIZED TABLE mt AS SELECT * FROM t
      CREATE MATERIALIZED TABLE c.d.mt (CONSTRAINT pk PRIMARY KEY (a) NOT ENFORCED) COMMENT 'x' DISTRIBUTED BY HASH (a) INTO 4 BUCKETS PARTITIONED BY (b) WITH ('k' = 'v') FRESHNESS = INTERVAL '1' HOUR REFRESH_MODE = FULL AS SELECT * FROM t
      CREATE MATERIALIZED TABLE mt REFRESH_MODE = CONTINUOUS AS SELECT * FROM t
      ALTER MATERIALIZED TABLE mt SUSPEND
      ALTER MATERIALIZED TABLE mt RESUME WITH ('k' = 'v')
      ALTER MATERIALIZED TABLE mt REFRESH PARTITION (ds = 'x')
      ALTER MATERIALIZED TABLE mt SET FRESHNESS = INTERVAL '1' HOUR
      ALTER MATERIALIZED TABLE mt SET REFRESH_MODE = FULL
      ALTER MATERIALIZED TABLE mt SET ('k' = 'v')
      ALTER MATERIALIZED TABLE mt RESET ('k')
      ALTER MATERIALIZED TABLE mt DROP DISTRIBUTION
      ALTER MATERIALIZED TABLE mt AS SELECT 1
      DROP MATERIALIZED TABLE IF EXISTS mt
    `);
    itShouldReject(`
      CREATE MATERIALIZED TABLE mt
      CREATE MATERIALIZED TABLE IF NOT EXISTS mt AS SELECT 1
      CREATE MATERIALIZED TABLE mt (a INT) AS SELECT 1
      CREATE MATERIALIZED TABLE mt REFRESH_MODE = FULL FRESHNESS = INTERVAL '1' HOUR AS SELECT 1
      CREATE MATERIALIZED TABLE mt FRESHNESS = '1' AS SELECT 1
      CREATE TEMPORARY MATERIALIZED TABLE mt AS SELECT 1
      ALTER MATERIALIZED TABLE mt RENAME TO b
      DROP TEMPORARY MATERIALIZED TABLE mt
    `);
  });

  describe('Reserved keywords', () => {
    itShouldAccept(`
      SELECT key, name, type, status, schema, view, database, model, job, catalog, asc, desc, cascade, preceding FROM t
      SELECT error, object, week, quarter, wrapper, purge FROM t
      SELECT \`user\`, \`value\`, \`count\`, \`date\`, t.\`year\` FROM t
      CREATE TABLE t (name STRING, \`timestamp\` TIMESTAMP(3), \`position\` INT)
    `);
    [
      'user',
      'value',
      'date',
      'time',
      'year',
      'month',
      'day',
      'hour',
      'start',
      'method',
      'position',
      'result',
      'count',
      'offset',
      'language',
      'hash',
      'raw',
      'upper',
      'measures',
      'watermark'
    ].forEach(word => {
      it(`should report the reserved keyword "${word}"`, () => {
        expect(flinkSyntaxParser.parseSyntax(`CREATE TABLE t (${word} INT)`, '')).toBeTruthy();
        expect(flinkSyntaxParser.parseSyntax(`SELECT a AS ${word} FROM t`, '')).toBeTruthy();
      });
    });

    it('should report all the keywords that autocomplete quotes with backticks', () => {
      const accepted = [...RESERVED_WORDS].filter(
        word => !flinkSyntaxParser.parseSyntax(`SELECT a AS ${word} FROM t`, '')
      );
      expect(accepted).toEqual([]);
    });

    it('should suggest backticks for common column names', () => {
      ['value', 'date', 'time', 'year', 'month', 'hour', 'language', 'offset', 'count'].forEach(
        word => {
          [
            `SELECT a, ${word} FROM t `,
            `SELECT a\n, ${word}\nFROM t `,
            `SELECT t.${word} FROM t `
          ].forEach(statement => {
            const { text, expected, loc } = flinkSyntaxParser.parseSyntax(statement, '');
            expect(text).toEqual(word);
            expect(expected[0].text).toEqual('`' + word + '`');
            const line = statement.split('\n')[loc.first_line - 1];
            expect(line.substring(loc.first_column, loc.last_column)).toEqual(word);
          });
        }
      );
    });

    it('should not suggest backticks for misplaced keywords', () => {
      const { text, expected } = flinkSyntaxParser.parseSyntax('SELECT a, FROM t ', '');
      expect(text).toEqual('FROM');
      expect(expected.map(suggestion => suggestion.text)).not.toContain('`FROM`');
    });

    it('should suggest backticks for reserved keywords', () => {
      ['SELECT a, count FROM t', 'SELECT a, result FROM t'].forEach(statement => {
        const error = flinkSyntaxParser.parseSyntax(statement, '');
        expect(error.possibleReserved).toBeTruthy();
        expect(error.expected.map(({ text }) => text)).toContain('`' + error.text + '`');
      });
    });
  });
});
