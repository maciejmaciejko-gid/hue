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

// Lookup and temporal joins (FOR SYSTEM_TIME AS OF), see FLINK_SYNTAX_SUPPORT.md
describe('flinkAutocompleteParser.js FOR SYSTEM_TIME AS OF', () => {
  const JOIN = 'SELECT * FROM orders AS o JOIN customers ';
  const ORDERS = { identifierChain: [{ name: 'orders' }], alias: 'o' };
  const CUSTOMERS = { identifierChain: [{ name: 'customers' }], alias: 'c' };

  const parse = (beforeCursor, afterCursor = '') =>
    flinkAutocompleteParser.parseSql(beforeCursor, afterCursor);

  const keywords = result => (result.suggestKeywords || []).map(keyword => keyword.value);

  [
    `${JOIN}FOR SYSTEM_TIME AS OF o.proc_time AS c ON o.customer_id = c.id`,
    `${JOIN}for system_time as of o.proc_time c ON o.customer_id = c.id WHERE c.id > 1`,
    `${JOIN}FOR SYSTEM_TIME AS OF o.proc_time ON o.customer_id = customers.id`,
    'SELECT * FROM orders o LEFT JOIN db.`customers` FOR SYSTEM_TIME AS OF o.proc_time AS c ON o.id = c.id ' +
      'LEFT JOIN items FOR SYSTEM_TIME AS OF o.proc_time AS i ON o.item = i.id',
    'SELECT * FROM orders o, customers FOR SYSTEM_TIME AS OF o.proc_time AS c WHERE o.id = c.id',
    "SELECT * FROM customers FOR SYSTEM_TIME AS OF TIMESTAMP '2024-01-01 00:00:00' AS c",
    "SELECT * FROM customers FOR SYSTEM_TIME AS OF TIMESTAMP '2024-01-01 00:00:00' - INTERVAL '1' DAY",
    `INSERT INTO sink ${JOIN}FOR SYSTEM_TIME AS OF o.proc_time AS c ON o.id = c.id`,
    'SELECT CAST(a AS TIMESTAMP), CAST(b AS TIMESTAMP(3)) FROM t'
  ].forEach(statement => {
    it(`should parse "${statement}" without errors`, () => {
      expect(flinkSyntaxParser.parseSyntax(statement, '')).toBeFalsy();
      expect(parse(`${statement}; `).errors).toBeUndefined();
    });
  });

  [
    `${JOIN}AS c FOR SYSTEM_TIME AS OF o.proc_time ON o.id = c.id`,
    `${JOIN}FOR SYSTEM_TIME o.proc_time AS c ON o.id = c.id`
  ].forEach(statement => {
    it(`should find errors in "${statement}"`, () => {
      expect(flinkSyntaxParser.parseSyntax(statement, '')).toBeTruthy();
    });
  });

  it('should suggest the clause after a joined table without an alias', () => {
    expect(keywords(parse(JOIN))).toEqual(expect.arrayContaining(['ON', 'FOR SYSTEM_TIME AS OF']));
    [
      `${JOIN}c `,
      'SELECT * FROM orders ',
      `${JOIN}FOR SYSTEM_TIME AS OF o.proc_time `,
      'SELECT * FROM orders o JOIN (SELECT * FROM customers) c '
    ].forEach(statement => {
      expect(keywords(parse(statement))).not.toContain('FOR SYSTEM_TIME AS OF');
    });
  });

  it('should suggest the rest of the clause', () => {
    expect(keywords(parse(`${JOIN}FOR `))).toEqual(['SYSTEM_TIME AS OF']);
    expect(keywords(parse(`${JOIN}FOR SYSTEM_TIME `))).toEqual(['AS OF']);
    expect(keywords(parse(`${JOIN}FOR SYSTEM_TIME AS `))).toEqual(['OF']);
  });

  it('should only suggest columns of the left side for the time', () => {
    ['', ' AS c ON o.customer_id = c.id'].forEach(after => {
      expect(parse(`${JOIN}FOR SYSTEM_TIME AS OF `, after).suggestColumns.tables).toEqual([ORDERS]);
      expect(parse(`${JOIN}FOR SYSTEM_TIME AS OF o.`, after).suggestColumns.tables).toEqual([
        { identifierChain: ORDERS.identifierChain }
      ]);
    });
  });

  it('should suggest columns of the joined table by its alias', () => {
    const clause = 'customers FOR SYSTEM_TIME AS OF o.proc_time AS c ON ';
    const tables = [{ identifierChain: CUSTOMERS.identifierChain }];
    expect(parse('SELECT c.', ` FROM orders o JOIN ${clause}o.id = c.id`).suggestColumns).toEqual({
      source: 'select',
      tables
    });
    expect(parse(`SELECT * FROM orders o JOIN ${clause}c.`).suggestColumns.tables).toEqual(tables);

    const condition = parse(`SELECT * FROM orders o JOIN ${clause}`);
    expect(condition.suggestJoinConditions.tables).toEqual([ORDERS, CUSTOMERS]);
    expect(condition.suggestColumns.tables).toEqual([ORDERS, CUSTOMERS]);
  });

  it('should suggest columns of the joined table when the left side is a CTE', () => {
    const result = parse(
      "with source as (select '10.0.0.1' as ip, proctime() as proctime)\nselect\n  ti.",
      '\nfrom source s\njoin db.indicators\nfor system_time as of s.proctime as ti\non s.ip = ti.ip'
    );
    expect(result.errors).toBeUndefined();
    expect(result.suggestColumns.tables).toEqual([
      { identifierChain: [{ name: 'db' }, { name: 'indicators' }] }
    ]);
  });
});
