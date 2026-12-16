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

import flinkAutocompleteParser from '../flinkAutocompleteParser';
import flinkSyntaxParser from '../flinkSyntaxParser';

// Flink 2.2 SHOW, DESCRIBE, DROP, ALTER, CREATE and INSERT statements, see flink_syntax.md
describe('flinkAutocompleteParser.js Flink 2.2 DDL and DML statements', () => {
  beforeAll(() => {
    flinkAutocompleteParser.yy.parseError = function (msg) {
      throw Error(msg);
    };
  });

  const assertAutoComplete = testDefinition => {
    expect(
      flinkAutocompleteParser.parseSql(testDefinition.beforeCursor, testDefinition.afterCursor)
    ).toEqualDefinition(testDefinition);
  };

  const TABLES_AND_DATABASES = { suggestTables: {}, suggestDatabases: { appendDot: true } };
  const COLUMNS_OF_T = { suggestColumns: { tables: [{ identifierChain: [{ name: 't' }] }] } };
  const TYPES = ['ARRAY<>', 'BIGINT', 'DATE', 'MAP<>', 'ROW<>', 'STRING', 'TIMESTAMP_LTZ'];

  // Complete statements that must be parsed without any errors, by both parsers
  const VALID_STATEMENTS = [
    "SHOW CATALOGS LIKE 'c%'",
    "SHOW CATALOGS NOT ILIKE 'c%'",
    'SHOW CURRENT CATALOG',
    'SHOW CURRENT DATABASE',
    "SHOW DATABASES FROM cat1 NOT LIKE 'd%'",
    "SHOW DATABASES IN cat1 ILIKE 'd%'",
    'SHOW CREATE CATALOG cat1',
    'SHOW CREATE TABLE db.tbl',
    'SHOW CREATE VIEW v1',
    'SHOW CREATE MATERIALIZED TABLE mt',
    'SHOW CREATE MODEL db.m1',
    "SHOW TABLES FROM db1 LIKE '%a'",
    'SHOW TABLES IN cat.db1',
    "SHOW VIEWS FROM `cat`.`my.db` LIKE '%a'",
    'SHOW USER FUNCTIONS IN cat.db1',
    "SHOW TABLES IN db1 NOT LIKE '%a'",
    'SHOW VIEWS IN db1',
    "SHOW MATERIALIZED TABLES FROM db1 LIKE 'x'",
    'SHOW FUNCTIONS',
    "SHOW USER FUNCTIONS IN db1 ILIKE 'f%'",
    "SHOW PROCEDURES FROM db1 NOT ILIKE 'p%'",
    "SHOW MODELS IN db1 LIKE 'm%'",
    'SHOW COLUMNS FROM tbl',
    "SHOW COLUMNS IN db.tbl NOT LIKE '%id'",
    "SHOW PARTITIONS db.tbl PARTITION (dt = '2024-01-01')",
    'SHOW MODULES',
    'SHOW FULL MODULES',
    'SHOW JARS',
    'SHOW JOBS',
    'DESC db.tbl',
    'DESC CATALOG EXTENDED cat1',
    'DESCRIBE FUNCTION EXTENDED db.f1',
    'DESC MODEL m1',
    "DESCRIBE JOB 'a1b2'",
    'DROP TEMPORARY TABLE IF EXISTS db.tbl',
    'DROP TEMPORARY VIEW v',
    'DROP MODEL IF EXISTS db.m',
    'DROP TEMPORARY FUNCTION IF EXISTS db.f',
    'DROP TEMPORARY SYSTEM FUNCTION f',
    'DROP DATABASE IF EXISTS db CASCADE',
    'DROP DATABASE db RESTRICT',
    'DROP CATALOG IF EXISTS c',
    "ALTER TABLE IF EXISTS db.t ADD c INT NOT NULL COMMENT 'x' FIRST",
    'ALTER TABLE t ADD c STRING AFTER b',
    "ALTER TABLE t ADD (c INT, d AS c + 1 AFTER c, e TIMESTAMP(3) METADATA FROM 'timestamp' VIRTUAL, " +
      "WATERMARK FOR e AS e - INTERVAL '5' SECOND, PRIMARY KEY (c) NOT ENFORCED)",
    'ALTER TABLE t ADD CONSTRAINT pk PRIMARY KEY (c, d) NOT ENFORCED',
    'ALTER TABLE t ADD DISTRIBUTION BY HASH (a) INTO 4 BUCKETS',
    'ALTER TABLE t ADD DISTRIBUTION INTO 3 BUCKETS',
    "ALTER TABLE t ADD IF NOT EXISTS PARTITION (dt = '2024') WITH ('k' = 'v') PARTITION (dt = '2025')",
    "ALTER TABLE t MODIFY (c BIGINT COMMENT 'x', d ROW<a INT, b ARRAY<STRING>> FIRST)",
    "ALTER TABLE t MODIFY WATERMARK FOR ts AS ts - INTERVAL '1' SECOND",
    'ALTER TABLE t MODIFY DISTRIBUTION BY RANGE (a) INTO 2 BUCKETS',
    'ALTER TABLE t DROP c',
    'ALTER TABLE t DROP (c, d)',
    'ALTER TABLE t DROP PRIMARY KEY',
    'ALTER TABLE t DROP CONSTRAINT pk',
    'ALTER TABLE t DROP WATERMARK',
    "ALTER TABLE t DROP IF EXISTS PARTITION (dt = '2024'), PARTITION (dt = '2025')",
    'ALTER TABLE t DROP DISTRIBUTION',
    'ALTER TABLE t RENAME c TO d',
    'ALTER TABLE t RENAME TO t2',
    "ALTER TABLE t SET ('connector' = 'kafka', 'x' = '1')",
    "ALTER TABLE t RESET ('connector', 'x')",
    'ALTER VIEW v RENAME TO v2',
    'ALTER VIEW db.v AS SELECT a FROM t',
    "ALTER DATABASE db SET ('k' = 'v')",
    "ALTER CATALOG c RESET ('k')",
    "ALTER CATALOG c COMMENT 'hello'",
    "ALTER TEMPORARY FUNCTION IF EXISTS db.f AS 'com.x.F' LANGUAGE JAVA",
    "ALTER TEMPORARY SYSTEM FUNCTION f AS 'x.f' LANGUAGE PYTHON",
    "ALTER MODEL IF EXISTS db.m RESET ('k')",
    'ALTER MODEL m RENAME TO m2',
    "INSERT INTO db.t VALUES (1, 'a'), (2, 'b')",
    "INSERT OVERWRITE t PARTITION (dt = '2024') SELECT a FROM s",
    "INSERT INTO t PARTITION (dt = '1') (a, b) VALUES (1, 2)",
    'EXECUTE INSERT INTO t SELECT * FROM s',
    'INSERT INTO t WITH x AS (SELECT 1 AS a) SELECT a FROM x',
    'EXECUTE STATEMENT SET BEGIN INSERT INTO t SELECT * FROM s',
    'CREATE TABLE IF NOT EXISTS db.t (a INT NOT NULL, b STRING COMMENT \'b\', c AS a * 2, ' +
      "d TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL, e ROW<x INT, y MAP<STRING, ARRAY<INT>>>, " +
      "ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '5' SECOND, CONSTRAINT pk PRIMARY KEY (a) NOT ENFORCED) " +
      "COMMENT 'tbl' DISTRIBUTED BY HASH (a) INTO 4 BUCKETS PARTITIONED BY (b) WITH ('connector' = 'kafka', 'n' = 1)",
    'CREATE TABLE t (id BIGINT PRIMARY KEY NOT ENFORCED, d DATE, tm TIME, bb BYTES, bi BINARY(3), ' +
      "vb VARBINARY(10), dec DECIMAL(10, 2)) WITH ('connector' = 'x')",
    "CREATE TABLE t (a INT) DISTRIBUTED INTO 4 BUCKETS WITH ('connector' = 'x')",
    "CREATE TABLE t (a INT) WITH ('connector' = 'x') LIKE db.src (INCLUDING ALL OVERWRITING OPTIONS EXCLUDING PARTITIONS)",
    "CREATE TABLE t WITH ('connector' = 'x') AS SELECT * FROM s",
    "CREATE OR REPLACE TABLE t WITH ('connector' = 'x') AS SELECT * FROM s",
    "REPLACE TABLE t (a INT) WITH ('connector' = 'x') AS SELECT a FROM s",
    "CREATE CATALOG IF NOT EXISTS c COMMENT 'x' WITH ('type' = 'hive')",
    "CREATE DATABASE IF NOT EXISTS db COMMENT 'x' WITH ('k' = 'v')",
    "CREATE TEMPORARY VIEW IF NOT EXISTS db.v (a COMMENT 'x', b) COMMENT 'v' AS SELECT a, b FROM t",
    "CREATE TEMPORARY SYSTEM FUNCTION IF NOT EXISTS f AS 'com.x.F' LANGUAGE SCALA USING JAR '/a.jar', JAR '/b.jar'",
    "CREATE TEMPORARY FUNCTION db.f AS 'x' LANGUAGE PYTHON WITH ('k' = 'v')",
    "CREATE TEMPORARY MODEL IF NOT EXISTS db.m INPUT (text STRING) OUTPUT (label STRING NOT NULL COMMENT 'x') " +
      "COMMENT 'm' WITH ('provider' = 'openai')",
    'SELECT `user`, key, `first`, hash, language, input, output, metadata, system, day, second FROM t',
    "SELECT * FROM t WHERE ts > ts2 - INTERVAL '1 10' DAY TO HOUR",
    // Keywords that Flink doesn't reserve are valid names
    'SELECT model, job, catalog, extended, watermark, temporary, add, begin, replace, rename, distributed, ' +
      'distribution, materialized, partitioned, overwrite, ilike, local, zone, without FROM t',
    'CREATE TABLE model (catalog INT, job STRING, watermark TIMESTAMP(3))',
    'ALTER TABLE t DROP WATERMARK',
    'ALTER TABLE t DROP DISTRIBUTION',
    'DESCRIBE CATALOG extended',
    // Catalog qualified table
    'DESCRIBE cat.db.tbl',
    'DESC `cat`.db.`tbl`',
    "CREATE TEMPORARY TABLE t (a INT) WITH ('connector' = 'datagen')",
    "CREATE TEMPORARY TABLE IF NOT EXISTS db.t (a INT) WITH ('connector' = 'datagen')",
    'CREATE TABLE t (a TIMESTAMP(3) WITH LOCAL TIME ZONE, b TIMESTAMP WITH LOCAL TIME ZONE, ' +
      'c TIMESTAMP(3) WITHOUT TIME ZONE, d TIME(3) WITHOUT TIME ZONE, e TIMESTAMP)',
    'CREATE TABLE t (a INTERVAL DAY, b INTERVAL DAY(2) TO SECOND(3), c INTERVAL YEAR TO MONTH, d INTERVAL MINUTE)',
    'SELECT CAST(a AS TIMESTAMP(3) WITH LOCAL TIME ZONE) FROM t'
  ];

  VALID_STATEMENTS.forEach(statement => {
    it(`should parse "${statement}" without errors`, () => {
      assertAutoComplete({
        beforeCursor: statement + '; ',
        afterCursor: '',
        noErrors: true,
        containsKeywords: ['SELECT'],
        expectedResult: { lowerCase: false }
      });
      expect(flinkSyntaxParser.parseSyntax(statement, '')).toBeFalsy();
    });
  });

  it('should parse the END of a statement set without syntax errors', () => {
    expect(flinkSyntaxParser.parseSyntax('END', '')).toBeFalsy();
  });

  it('should find errors for catalog qualified names outside of DESCRIBE, i.e. "DROP TABLE ctlg.db.tbl"', () => {
    expect(flinkSyntaxParser.parseSyntax('DROP TABLE ctlg.db.tbl', '')).toBeTruthy();
    expect(flinkSyntaxParser.parseSyntax('DESCRIBE x.ctlg.db.tbl', '')).toBeTruthy();
  });

  // [beforeCursor, afterCursor, expected result (without lowerCase) or { containsKeywords }]
  const SUGGESTIONS = [
    ['', '', { containsKeywords: ['DESC', 'EXECUTE'], doesNotContainKeywords: ['GRANT'] }],
    ['SHOW TABLES ', '', { suggestKeywords: ['FROM', 'IN', 'LIKE', 'NOT LIKE'] }],
    [
      'SHOW FUNCTIONS ',
      '',
      { suggestKeywords: ['FROM', 'ILIKE', 'IN', 'LIKE', 'NOT ILIKE', 'NOT LIKE'] }
    ],
    ['SHOW DATABASES FROM c1 ', '', { suggestKeywords: ['ILIKE', 'LIKE', 'NOT ILIKE', 'NOT LIKE'] }],
    ['SHOW TABLES NOT ', '', { suggestKeywords: ['ILIKE', 'LIKE'] }],
    ['SHOW TABLES IN ', '', { suggestDatabases: {} }],
    ['SHOW CURRENT ', '', { suggestKeywords: ['CATALOG', 'DATABASE'] }],
    ['SHOW CREATE ', '', { suggestKeywords: ['CATALOG', 'MATERIALIZED TABLE', 'MODEL', 'TABLE', 'VIEW'] }],
    [
      'SHOW CREATE VIEW ',
      '',
      { suggestTables: { onlyViews: true }, suggestDatabases: { appendDot: true } }
    ],
    ['SHOW USER ', '', { suggestKeywords: ['FUNCTIONS'] }],
    ['SHOW COLUMNS ', '', { suggestKeywords: ['FROM', 'IN'] }],
    ['SHOW COLUMNS FROM ', '', TABLES_AND_DATABASES],
    ['SHOW COLUMNS FROM db.tbl ', '', { suggestKeywords: ['LIKE', 'NOT LIKE'] }],
    [
      'SHOW PARTITIONS ',
      '',
      { suggestTables: { onlyTables: true }, suggestDatabases: { appendDot: true } }
    ],
    ['SHOW PARTITIONS t ', '', { suggestKeywords: ['PARTITION'] }],
    ['SHOW PARTITIONS t PARTITION (', ')', COLUMNS_OF_T],
    [
      'DESC ',
      '',
      { ...TABLES_AND_DATABASES, suggestKeywords: ['CATALOG', 'FUNCTION', 'JOB', 'MODEL'] }
    ],
    ['DESCRIBE db.', '', { suggestTables: { identifierChain: [{ name: 'db' }] } }],
    ['DESCRIBE CATALOG ', '', { suggestKeywords: ['EXTENDED'] }],
    ['DESCRIBE MODEL ', '', { suggestKeywords: ['EXTENDED'] }],
    ['DROP TEMPORARY ', '', { suggestKeywords: ['FUNCTION', 'MODEL', 'SYSTEM FUNCTION', 'TABLE', 'VIEW'] }],
    ['DROP TEMPORARY SYSTEM ', '', { suggestKeywords: ['FUNCTION'] }],
    [
      'DROP VIEW IF EXISTS ',
      '',
      { suggestTables: { onlyViews: true }, suggestDatabases: { appendDot: true } }
    ],
    ['DROP MODEL ', '', { suggestKeywords: ['IF EXISTS'] }],
    ['DROP DATABASE db ', '', { suggestKeywords: ['CASCADE', 'RESTRICT'] }],
    [
      'ALTER ',
      '',
      {
        suggestKeywords: [
          'CATALOG',
          'DATABASE',
          'FUNCTION',
          'MODEL',
          'TABLE',
          'TEMPORARY FUNCTION',
          'TEMPORARY SYSTEM FUNCTION',
          'VIEW'
        ]
      }
    ],
    [
      'ALTER TABLE t ',
      '',
      { suggestKeywords: ['ADD', 'DROP', 'MODIFY', 'RENAME', 'RENAME TO', 'RESET', 'SET'] }
    ],
    [
      'ALTER TABLE t ADD ',
      '',
      {
        suggestKeywords: [
          'CONSTRAINT',
          'DISTRIBUTION',
          'IF NOT EXISTS PARTITION',
          'PARTITION',
          'PRIMARY KEY',
          'WATERMARK FOR'
        ]
      }
    ],
    ['ALTER TABLE t ADD c ', '', { containsKeywords: TYPES.concat(['AS']) }],
    [
      'ALTER TABLE t ADD c INT ',
      '',
      {
        suggestKeywords: [
          'AFTER',
          'COMMENT',
          'CONSTRAINT',
          'FIRST',
          'METADATA',
          'NOT NULL',
          'PRIMARY KEY NOT ENFORCED'
        ]
      }
    ],
    ['ALTER TABLE t ADD c INT AFTER ', '', COLUMNS_OF_T],
    ['ALTER TABLE t ADD WATERMARK FOR ', '', COLUMNS_OF_T],
    ['ALTER TABLE t ADD WATERMARK FOR ts ', '', { suggestKeywords: ['AS'] }],
    ['ALTER TABLE t ADD DISTRIBUTION BY ', '', { suggestKeywords: ['HASH', 'RANGE'] }],
    ['ALTER TABLE t ADD (', ')', { suggestKeywords: ['CONSTRAINT', 'PRIMARY KEY', 'WATERMARK FOR'] }],
    [
      'ALTER TABLE t DROP ',
      '',
      {
        ...COLUMNS_OF_T,
        suggestKeywords: [
          'CONSTRAINT',
          'DISTRIBUTION',
          'IF EXISTS PARTITION',
          'PARTITION',
          'PRIMARY KEY',
          'WATERMARK'
        ]
      }
    ],
    ['ALTER TABLE t DROP (a, ', ')', COLUMNS_OF_T],
    [
      'ALTER TABLE t MODIFY ',
      '',
      {
        ...COLUMNS_OF_T,
        suggestKeywords: ['CONSTRAINT', 'DISTRIBUTION', 'PRIMARY KEY', 'WATERMARK FOR']
      }
    ],
    ['ALTER TABLE t RENAME ', '', { ...COLUMNS_OF_T, suggestKeywords: ['TO'] }],
    ['ALTER VIEW v ', '', { suggestKeywords: ['AS', 'RENAME TO'] }],
    ['ALTER DATABASE db ', '', { suggestKeywords: ['SET'] }],
    ['ALTER CATALOG c ', '', { suggestKeywords: ['COMMENT', 'RESET', 'SET'] }],
    ['ALTER FUNCTION f ', '', { suggestKeywords: ['AS'] }],
    ["ALTER FUNCTION f AS 'x' LANGUAGE ", '', { suggestKeywords: ['JAVA', 'PYTHON', 'SCALA'] }],
    ['ALTER MODEL m ', '', { suggestKeywords: ['RENAME TO', 'RESET', 'SET'] }],
    [
      'CREATE TEMPORARY ',
      '',
      { suggestKeywords: ['FUNCTION', 'MODEL', 'SYSTEM FUNCTION', 'TABLE', 'VIEW'] }
    ],
    ['CREATE OR ', '', { suggestKeywords: ['REPLACE TABLE'] }],
    ['CREATE TABLE t (', ')', { suggestKeywords: ['CONSTRAINT', 'PRIMARY KEY', 'WATERMARK FOR'] }],
    ['CREATE TABLE t (a ', ')', { containsKeywords: TYPES.concat(['AS']) }],
    [
      'CREATE TABLE t (a INT ',
      ')',
      {
        suggestKeywords: ['COMMENT', 'CONSTRAINT', 'METADATA', 'NOT NULL', 'PRIMARY KEY NOT ENFORCED']
      }
    ],
    ['CREATE TABLE t (a INT METADATA ', ')', { suggestKeywords: ['COMMENT', 'FROM', 'VIRTUAL'] }],
    ['CREATE TABLE t (a ROW<x ', ')', { containsKeywords: TYPES }],
    ['CREATE TABLE t (a INT, PRIMARY KEY (a) ', ')', { suggestKeywords: ['NOT ENFORCED'] }],
    [
      'CREATE TABLE t (a INT) ',
      '',
      {
        suggestKeywords: [
          'AS',
          'COMMENT',
          'DISTRIBUTED BY',
          'DISTRIBUTED INTO',
          'LIKE',
          'PARTITIONED BY',
          'WITH'
        ]
      }
    ],
    [
      'CREATE TABLE t (a INT) DISTRIBUTED BY HASH(a) ',
      '',
      { suggestKeywords: ['AS', 'INTO', 'LIKE', 'PARTITIONED BY', 'WITH'] }
    ],
    ["CREATE TABLE t (a INT) WITH ('a' = 'b') ", '', { suggestKeywords: ['AS', 'LIKE'] }],
    ["CREATE TABLE t WITH ('a' = 'b') ", '', { suggestKeywords: ['AS'] }],
    ["CREATE TABLE t (a INT) WITH ('a' = 'b') LIKE ", '', TABLES_AND_DATABASES],
    [
      "CREATE TABLE t (a INT) WITH ('a' = 'b') LIKE src (",
      ')',
      { suggestKeywords: ['EXCLUDING', 'INCLUDING', 'OVERWRITING'] }
    ],
    [
      "CREATE TABLE t (a INT) WITH ('a' = 'b') LIKE src (OVERWRITING ",
      ')',
      { suggestKeywords: ['GENERATED', 'METADATA', 'OPTIONS', 'WATERMARKS'] }
    ],
    ["CREATE TABLE t WITH ('a' = 'b') AS ", '', { suggestKeywords: ['SELECT', 'WITH'] }],
    ["CREATE TABLE t WITH ('a' = 'b') AS SELECT * FROM ", '', TABLES_AND_DATABASES],
    ['CREATE VIEW v ', '', { suggestKeywords: ['(', 'AS', 'COMMENT'] }],
    ['CREATE DATABASE db ', '', { suggestKeywords: ['COMMENT', 'WITH'] }],
    ['CREATE CATALOG c ', '', { suggestKeywords: ['COMMENT', 'WITH'] }],
    ["CREATE FUNCTION f AS 'x' ", '', { suggestKeywords: ['LANGUAGE', 'USING JAR', 'WITH'] }],
    ["CREATE FUNCTION f AS 'x' USING ", '', { suggestKeywords: ['JAR'] }],
    ['CREATE MODEL m ', '', { suggestKeywords: ['COMMENT', 'INPUT', 'WITH'] }],
    ['CREATE MODEL m INPUT (a STRING) ', '', { suggestKeywords: ['OUTPUT'] }],
    ['INSERT ', '', { suggestKeywords: ['INTO', 'OVERWRITE'] }],
    ['INSERT OVERWRITE ', '', TABLES_AND_DATABASES],
    ['INSERT INTO t ', '', { suggestKeywords: ['PARTITION', 'SELECT', 'VALUES', 'WITH'] }],
    ['INSERT INTO t (a) ', '', { suggestKeywords: ['SELECT', 'VALUES', 'WITH'] }],
    ['INSERT INTO t (', ')', COLUMNS_OF_T],
    ['INSERT INTO t PARTITION (', ')', COLUMNS_OF_T],
    [
      'EXECUTE ',
      '',
      { suggestKeywords: ['INSERT INTO', 'INSERT OVERWRITE', 'STATEMENT SET BEGIN'] }
    ],
    ['EXECUTE STATEMENT SET BEGIN ', '', { suggestKeywords: ['INSERT INTO', 'INSERT OVERWRITE'] }],
    ['EXECUTE STATEMENT SET BEGIN INSERT INTO ', '', TABLES_AND_DATABASES],
    [
      "SELECT * FROM t WHERE ts > INTERVAL '1' ",
      '',
      { suggestKeywords: ['DAY', 'HOUR', 'MINUTE', 'MONTH', 'SECOND', 'YEAR'] }
    ],
    // Non-reserved keywords as names
    [
      'SELECT model, ',
      ' FROM t',
      {
        suggestKeywords: ['*', 'CASE', 'FALSE', 'NULL', 'TRUE'],
        suggestFunctions: {},
        suggestColumns: { source: 'select', tables: [{ identifierChain: [{ name: 't' }] }] },
        suggestAggregateFunctions: { tables: [{ identifierChain: [{ name: 't' }] }] },
        suggestAnalyticFunctions: true
      }
    ],
    // A backtick in a string literal doesn't start an identifier
    [
      "SELECT '`', a",
      ' FROM t',
      {
        suggestKeywords: ['*', 'CASE', 'FALSE', 'NULL', 'TRUE'],
        suggestFunctions: {},
        suggestColumns: { source: 'select', tables: [{ identifierChain: [{ name: 't' }] }] },
        suggestAggregateFunctions: { tables: [{ identifierChain: [{ name: 't' }] }] },
        suggestAnalyticFunctions: true
      }
    ],
    ['ALTER TABLE t ADD WATERMARK ', '', { containsKeywords: ['FOR', 'AS', 'BIGINT'] }],
    [
      'ALTER TABLE t ADD DISTRIBUTION ',
      '',
      { containsKeywords: ['BY', 'BY HASH', 'BY RANGE', 'INTO', 'AS', 'BIGINT'] }
    ],
    ['ALTER TABLE t ADD c ', '', { doesNotContainKeywords: ['FOR', 'BY HASH'] }],
    ['CREATE TABLE t (watermark ', ')', { containsKeywords: ['FOR', 'BIGINT'] }],
    ['CREATE TEMPORARY TABLE ', '', { suggestKeywords: ['IF NOT EXISTS'], suggestDatabases: { appendDot: true } }],
    ['CREATE ', '', { containsKeywords: ['TEMPORARY TABLE'] }],
    [
      'CREATE TABLE t (a INTERVAL ',
      ')',
      { suggestKeywords: ['DAY', 'HOUR', 'MINUTE', 'MONTH', 'SECOND', 'YEAR'] }
    ],
    [
      'CREATE TABLE t (a INTERVAL DAY(2) TO ',
      ')',
      { suggestKeywords: ['HOUR', 'MINUTE', 'MONTH', 'SECOND'] }
    ]
  ];

  SUGGESTIONS.forEach(([beforeCursor, afterCursor, expected]) => {
    it(`should suggest for "${beforeCursor}|${afterCursor}"`, () => {
      const { containsKeywords, doesNotContainKeywords, ...expectedResult } = expected;
      assertAutoComplete({
        beforeCursor,
        afterCursor,
        containsKeywords,
        doesNotContainKeywords,
        expectedResult: containsKeywords
          ? { lowerCase: false }
          : { lowerCase: false, ...expectedResult }
      });
    });
  });
});
