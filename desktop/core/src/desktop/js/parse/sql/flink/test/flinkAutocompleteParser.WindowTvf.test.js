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

// Windowing table-valued functions (TUMBLE, HOP, CUMULATE, SESSION), see flink_syntax.md
describe('flinkAutocompleteParser.js window table-valued functions', () => {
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

  const TUMBLE = "TABLE(TUMBLE(TABLE bid, DESCRIPTOR(bidtime), INTERVAL '10' MINUTES))";
  const BID = { identifierChain: [{ name: 'bid' }] };
  const WINDOW_BID = { identifierChain: [{ name: 'bid' }], windowTvf: true };

  const VALID_STATEMENTS = [
    `SELECT window_start, window_end, SUM(price) FROM ${TUMBLE} GROUP BY window_start, window_end`,
    "SELECT * FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(bidtime), INTERVAL '10' MINUTES, INTERVAL '1' MINUTE))",
    "SELECT * FROM TABLE(HOP(TABLE db.bid, DESCRIPTOR(bidtime), INTERVAL '5' MINUTES, INTERVAL '10' MINUTES)) AS w",
    "SELECT * FROM TABLE(CUMULATE(TABLE bid, DESCRIPTOR(bidtime), INTERVAL '2' MINUTES, INTERVAL '10' MINUTES))",
    "SELECT * FROM TABLE(SESSION(TABLE bid PARTITION BY item, DESCRIPTOR(bidtime), INTERVAL '5' MINUTES))",
    'SELECT * FROM TABLE(SESSION(TABLE bid PARTITION BY (item, supplier), DESCRIPTOR(bidtime), ' +
      "INTERVAL '5' MINUTES))",
    'SELECT * FROM TABLE(TUMBLE(DATA => TABLE bid, TIMECOL => DESCRIPTOR(bidtime), ' +
      "SIZE => INTERVAL '10' MINUTES))",
    `SELECT * FROM ${TUMBLE} w JOIN other o ON w.window_start = o.ws`,
    `INSERT INTO sink SELECT window_start, COUNT(*) FROM ${TUMBLE} GROUP BY window_start, window_end`,
    "SELECT * FROM t WHERE ts > ts2 - INTERVAL '2' HOURS",
    'SELECT tumble, hop, session, cumulate, descriptor, minutes FROM t'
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

  it('should find errors for unparenthesized PARTITION BY with multiple columns', () => {
    expect(
      flinkSyntaxParser.parseSyntax(
        "SELECT * FROM TABLE(SESSION(TABLE bid PARTITION BY a, b, DESCRIPTOR(ts), INTERVAL '5' MINUTES))",
        ''
      )
    ).toBeTruthy();
  });

  // [beforeCursor, afterCursor, expected result (without lowerCase)]
  const SUGGESTIONS = [
    ['SELECT * FROM TABLE(', ')', { suggestFunctions: {}, suggestKeywords: ['CUMULATE', 'HOP', 'ML_PREDICT', 'SESSION', 'TUMBLE', 'VECTOR_SEARCH'] }],
    ['SELECT * FROM TABLE(TUMBLE(', '))', { suggestKeywords: ['TABLE'] }],
    [
      'SELECT * FROM TABLE(TUMBLE(TABLE ',
      '))',
      { suggestTables: {}, suggestDatabases: { appendDot: true } }
    ],
    ['SELECT * FROM TABLE(TUMBLE(TABLE bid, ', '))', { suggestKeywords: ['DESCRIPTOR'] }],
    ['SELECT * FROM TABLE(TUMBLE(DATA => ', '))', { suggestKeywords: ['TABLE'] }],
    ['SELECT * FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(', ')))', { suggestColumns: { tables: [BID] } }],
    ['SELECT * FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(bidtime), ', '))', { suggestKeywords: ['INTERVAL'] }],
    [
      "SELECT * FROM TABLE(TUMBLE(TABLE bid, DESCRIPTOR(bidtime), INTERVAL '10' ",
      '))',
      { suggestKeywords: ['DAY', 'HOUR', 'MINUTE', 'MONTH', 'SECOND', 'YEAR'] }
    ],
    ['SELECT * FROM TABLE(SESSION(TABLE bid ', '))', { suggestKeywords: ['PARTITION BY'] }],
    ['SELECT * FROM TABLE(SESSION(TABLE bid PARTITION BY ', '))', { suggestColumns: { tables: [BID] } }],
    [
      'SELECT w.',
      ` FROM ${TUMBLE} w`,
      { suggestColumns: { source: 'select', tables: [WINDOW_BID] }, suggestKeywords: ['*'] }
    ],
    [
      'SELECT a FROM bid b JOIN ' + TUMBLE + ' w ON b.',
      '',
      { suggestColumns: { tables: [BID] } }
    ]
  ];

  SUGGESTIONS.forEach(([beforeCursor, afterCursor, expectedResult]) => {
    it(`should suggest for "${beforeCursor}|${afterCursor}"`, () => {
      assertAutoComplete({
        beforeCursor,
        afterCursor,
        expectedResult: { lowerCase: false, ...expectedResult }
      });
    });
  });

  it('should mark the table of the window TVF for column suggestions in the select list', () => {
    const result = flinkAutocompleteParser.parseSql('SELECT ', ` FROM ${TUMBLE}`);
    expect(result.suggestColumns.tables).toEqual([WINDOW_BID]);
  });

  it('should mark the table of the window TVF for column suggestions in GROUP BY', () => {
    const result = flinkAutocompleteParser.parseSql(`SELECT * FROM ${TUMBLE} GROUP BY `, '');
    expect(result.suggestColumns.tables).toEqual([WINDOW_BID]);
  });
});
