// Licensed to Cloudera, Inc. under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  Cloudera, Inc. licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import flinkAutocompleteParser from '../flinkAutocompleteParser';
import flinkSyntaxParser from '../flinkSyntaxParser';

describe('flinkAutocompleteParser.js nested types (ROW, ARRAY, MAP, MULTISET)', () => {
  beforeAll(() => {
    flinkAutocompleteParser.yy.parseError = function (msg) {
      throw Error(msg);
    };
  });

  const assertAutoComplete = testDefinition => {
    const debug = false;

    expect(
      flinkAutocompleteParser.parseSql(
        testDefinition.beforeCursor,
        testDefinition.afterCursor,
        debug
      )
    ).toEqualDefinition(testDefinition);
  };

  const TYPE_KEYWORDS = ['ARRAY<>', 'BIGINT', 'INT', 'MAP<>', 'MULTISET<>', 'ROW<>', 'STRING'];

  describe('syntax', () => {
    [
      'SELECT `col.a.b`, `col.a`.x, t.`col.a`.`x` FROM tbl t',
      'SELECT col.a.b, arr[1], t.arr[1].x, m[\'k\'].y.z, arr[1][2] FROM tbl t WHERE arr[2] > 1',
      "SELECT ROW(1, 'a'), ARRAY[1, 2], MAP['a', 1] FROM tbl",
      'SELECT CAST(x AS ROW<a INT, b STRING>), CAST(y AS ROW(a INT)) FROM tbl',
      'SELECT CAST(x AS ARRAY<INT>), CAST(y AS MAP<STRING, INT>), CAST(z AS MULTISET<INT>) FROM tbl',
      'SELECT CARDINALITY(arr), ELEMENT(arr) FROM tbl',
      'SELECT * FROM tbl CROSS JOIN UNNEST(arr) AS u (x)',
      'SELECT u.x FROM tbl t, UNNEST(t.arr) u (x) WHERE u.x > 1',
      'SELECT * FROM tbl CROSS JOIN UNNEST(m) AS u (k, v)',
      'CREATE TABLE t (a ROW<b INT, c ARRAY<STRING>>, m MAP<STRING, INT>, arr ARRAY<ROW<x INT>>)',
      "CREATE TABLE t (a ROW(b INT NOT NULL, c STRING 'desc'), s MULTISET<INT>, `x.y` INT)",
      'CREATE TABLE t (a ROW<`b.c` INT, d ROW<e STRING, f ROW<g INT>>>)'
    ].forEach(statement => {
      it(`should not find errors for "${statement}"`, () => {
        expect(flinkSyntaxParser.parseSyntax(statement, '')).toBeFalsy();
      });
    });
  });

  describe('backticked identifiers with dots', () => {
    it('should suggest columns for "SELECT `col.a| FROM db.tbl"', () => {
      assertAutoComplete({
        beforeCursor: 'SELECT `col.a',
        afterCursor: ' FROM db.tbl',
        containsKeywords: ['*'],
        expectedResult: {
          lowerCase: false,
          suggestAggregateFunctions: {
            tables: [{ identifierChain: [{ name: 'db' }, { name: 'tbl' }] }]
          },
          suggestAnalyticFunctions: true,
          suggestFunctions: {},
          suggestColumns: {
            source: 'select',
            tables: [{ identifierChain: [{ name: 'db' }, { name: 'tbl' }] }],
            appendBacktick: true
          }
        }
      });
    });

    it('should suggest fields for "SELECT `col.a`.| FROM db.tbl"', () => {
      assertAutoComplete({
        beforeCursor: 'SELECT `col.a`.',
        afterCursor: ' FROM db.tbl',
        expectedResult: {
          lowerCase: false,
          suggestKeywords: ['*'],
          suggestColumns: {
            source: 'select',
            identifierChain: [{ name: 'col.a' }],
            tables: [{ identifierChain: [{ name: 'db' }, { name: 'tbl' }] }]
          }
        }
      });
    });
  });

  describe('element access', () => {
    it.each([
      ['SELECT udf.', [{ name: 'udf' }]],
      ['SELECT cat.udf.', [{ name: 'cat' }, { name: 'udf' }]]
    ])('should suggest the functions of a database for "%s|"', (beforeCursor, identifierChain) => {
      assertAutoComplete({
        beforeCursor,
        afterCursor: '',
        expectedResult: {
          lowerCase: false,
          suggestDatabaseFunctions: { identifierChain }
        }
      });
    });

    it('should suggest columns for "SELECT arr[|] FROM db.tbl"', () => {
      assertAutoComplete({
        beforeCursor: 'SELECT arr[',
        afterCursor: '] FROM db.tbl',
        containsKeywords: ['CASE'],
        expectedResult: {
          lowerCase: false,
          suggestFunctions: {},
          suggestColumns: {
            source: 'select',
            tables: [{ identifierChain: [{ name: 'db' }, { name: 'tbl' }] }]
          }
        }
      });
    });

    it('should suggest columns for "SELECT * FROM db.tbl CROSS JOIN UNNEST(|"', () => {
      assertAutoComplete({
        beforeCursor: 'SELECT * FROM db.tbl CROSS JOIN UNNEST(',
        afterCursor: '',
        containsKeywords: ['CASE'],
        expectedResult: {
          lowerCase: false,
          suggestFunctions: {},
          suggestColumns: {
            tables: [{ identifierChain: [{ name: 'db' }, { name: 'tbl' }] }]
          }
        }
      });
    });
  });

  describe('data types', () => {
    it('should suggest nested types for "SELECT CAST(x AS |"', () => {
      assertAutoComplete({
        beforeCursor: 'SELECT CAST(x AS ',
        afterCursor: ' FROM db.tbl',
        containsKeywords: TYPE_KEYWORDS,
        expectedResult: { lowerCase: false }
      });
    });

    it('should suggest types for "SELECT CAST(x AS ROW<a |"', () => {
      assertAutoComplete({
        beforeCursor: 'SELECT CAST(x AS ROW<a ',
        afterCursor: ' FROM db.tbl',
        containsKeywords: TYPE_KEYWORDS,
        expectedResult: { lowerCase: false }
      });
    });

    it('should suggest nested types for "CREATE TABLE t (a |"', () => {
      assertAutoComplete({
        beforeCursor: 'CREATE TABLE t (a ',
        afterCursor: '',
        containsKeywords: TYPE_KEYWORDS,
        expectedResult: { lowerCase: false }
      });
    });

    it('should suggest types for "CREATE TABLE t (a ROW<b INT, c |>)"', () => {
      assertAutoComplete({
        beforeCursor: 'CREATE TABLE t (a ROW<b INT, c ',
        afterCursor: '>)',
        containsKeywords: TYPE_KEYWORDS,
        expectedResult: { lowerCase: false }
      });
    });

    it('should suggest types for "CREATE TABLE t (a ARRAY<ROW<x |"', () => {
      assertAutoComplete({
        beforeCursor: 'CREATE TABLE t (a ARRAY<ROW<x ',
        afterCursor: '',
        containsKeywords: TYPE_KEYWORDS,
        expectedResult: { lowerCase: false }
      });
    });

    it('should suggest types for "CREATE TABLE t (a MULTISET<|"', () => {
      assertAutoComplete({
        beforeCursor: 'CREATE TABLE t (a MULTISET<',
        afterCursor: '',
        containsKeywords: TYPE_KEYWORDS,
        expectedResult: { lowerCase: false }
      });
    });

    it('should suggest NOT NULL for "CREATE TABLE t (a ROW<b INT |"', () => {
      assertAutoComplete({
        beforeCursor: 'CREATE TABLE t (a ROW<b INT ',
        afterCursor: '',
        expectedResult: { lowerCase: false, suggestKeywords: ['NOT NULL'] }
      });
    });

    it('should suggest NULL for "CREATE TABLE t (a ROW<b INT NOT |"', () => {
      assertAutoComplete({
        beforeCursor: 'CREATE TABLE t (a ROW<b INT NOT ',
        afterCursor: '',
        expectedResult: { lowerCase: false, suggestKeywords: ['NULL'] }
      });
    });
  });
});
