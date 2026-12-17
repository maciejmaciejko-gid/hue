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


// Cursor positions of Flink SQL 2.2 statements, "|" is the cursor. The keywords have to be among the suggested ones and
// the other suggestions ("columns: tbl", "tables", "databases" and "functions") have to match.
const complete = statement => {
  const [beforeCursor, afterCursor] = statement.split('|');
  const result = flinkAutocompleteParser.parseSql(beforeCursor, afterCursor);
  return {
    keywords: (result.suggestKeywords || []).map(({ value }) => value),
    tables: !!result.suggestTables,
    databases: !!result.suggestDatabases,
    functions: !!result.suggestFunctions,
    columns: ((result.suggestColumns && result.suggestColumns.tables) || []).map(table =>
      table.identifierChain.map(({ name, subQuery, cte }) => name || subQuery || cte).join('.')
    ),
    subQueries: result.subQueries
  };
};

const itShouldSuggest = (statement, { keywords, not = [], columns = [], ...others }) => {
  it(`should suggest for "${statement}"`, () => {
    const result = complete(statement);
    if (keywords) {
      expect(result.keywords).toEqual(expect.arrayContaining(keywords));
    }
    not.forEach(keyword => expect(result.keywords).not.toContain(keyword));
    expect(result.columns).toEqual(columns);
    Object.keys(others).forEach(key => expect(result[key]).toEqual(others[key]));
  });
};

describe('flinkAutocompleteParser.js Flink 2.2 syntax', () => {
  describe('Statements', () => {
    itShouldSuggest('|', {
      keywords: ['ANALYZE TABLE', 'CALL', 'COMPILE PLAN', 'DELETE FROM', 'EXPLAIN', 'RESET', 'STOP JOB']
    });
    itShouldSuggest('USE |', { keywords: ['CATALOG'], databases: true });
    itShouldSuggest('EXPLAIN |', {
      keywords: ['PLAN FOR', 'ESTIMATED_COST', 'SELECT', 'INSERT INTO', 'CREATE TABLE']
    });
    itShouldSuggest('EXPLAIN ESTIMATED_COST, |', {
      keywords: ['CHANGELOG_MODE', 'JSON_EXECUTION_PLAN', 'PLAN_ADVICE'],
      not: ['ESTIMATED_COST', 'SELECT']
    });
    itShouldSuggest('EXPLAIN SELECT | FROM db.tbl', { columns: ['db.tbl'], functions: true });
    itShouldSuggest('EXPLAIN INSERT INTO |', { tables: true, databases: true });
    itShouldSuggest('COMPILE |', { keywords: ['PLAN', 'AND EXECUTE PLAN'] });
    itShouldSuggest("COMPILE PLAN 'a' |", { keywords: ['FOR', 'IF NOT EXISTS'] });
    itShouldSuggest("COMPILE PLAN 'a' FOR INSERT INTO t SELECT | FROM u", { columns: ['u'] });
    itShouldSuggest('DELETE |', { keywords: ['FROM'] });
    itShouldSuggest('DELETE FROM |', { tables: true, databases: true });
    itShouldSuggest('DELETE FROM tbl |', { keywords: ['WHERE'] });
    itShouldSuggest('DELETE FROM tbl WHERE |', { columns: ['tbl'], functions: true });
    itShouldSuggest('CALL proc(|)', { functions: true });
    itShouldSuggest('ANALYZE TABLE |', { tables: true, databases: true });
    itShouldSuggest('ANALYZE TABLE tbl |', { keywords: ['COMPUTE STATISTICS', 'PARTITION'] });
    itShouldSuggest('ANALYZE TABLE tbl PARTITION (|', { columns: ['tbl'] });
    itShouldSuggest('ANALYZE TABLE tbl COMPUTE STATISTICS |', {
      keywords: ['FOR ALL COLUMNS', 'FOR COLUMNS']
    });
    itShouldSuggest('ANALYZE TABLE tbl COMPUTE STATISTICS FOR COLUMNS a, |', { columns: ['tbl'] });
    itShouldSuggest('DESCRIBE |', { keywords: ['DATABASE', 'EXTENDED'], tables: true });
    itShouldSuggest('DESCRIBE EXTENDED |', { tables: true, databases: true });
    itShouldSuggest('DESCRIBE DATABASE |', { keywords: ['EXTENDED'], databases: true });
    itShouldSuggest("STOP JOB 'a' |", { keywords: ['WITH SAVEPOINT'] });
    itShouldSuggest("STOP JOB 'a' WITH SAVEPOINT |", { keywords: ['WITH DRAIN'] });
  });

  const SELECT_LIST = { keywords: ['CASE', 'DISTINCT'], functions: true };

  describe('Expressions and functions', () => {
    itShouldSuggest('SELECT a FROM t WHERE a |', {
      keywords: ['IS UNKNOWN', 'IN', 'BETWEEN'],
      not: ['<=>', 'REGEXP', 'RLIKE', 'DIV']
    });
    itShouldSuggest('SELECT a FROM t WHERE a IS |', { keywords: ['JSON', 'UNKNOWN', 'NOT NULL'] });
    itShouldSuggest('SELECT a FROM t WHERE a SIMILAR TO |', { columns: ['t'], functions: true });
    itShouldSuggest('SELECT EXTRACT(|) FROM t', { keywords: ['DAY', 'EPOCH', 'WEEK'] });
    itShouldSuggest('SELECT EXTRACT(DAY |) FROM t', { keywords: ['FROM'] });
    itShouldSuggest('SELECT EXTRACT(DAY FROM |) FROM t', { columns: ['t'], functions: true });
    itShouldSuggest('SELECT TRIM(|) FROM t', { keywords: ['BOTH', 'LEADING'], columns: ['t'] });
    itShouldSuggest("SELECT TRIM(BOTH 'x' |) FROM t", { keywords: ['FROM'] });
    itShouldSuggest('SELECT SUBSTRING(a |) FROM t', { keywords: ['FROM'] });
    itShouldSuggest("SELECT POSITION('x' |) FROM t", { keywords: ['IN'] });
    itShouldSuggest('SELECT OVERLAY(a |) FROM t', { keywords: ['PLACING'] });
    itShouldSuggest('SELECT FLOOR(ts |) FROM t', { keywords: ['TO'] });
    itShouldSuggest('SELECT FLOOR(ts TO |) FROM t', { keywords: ['DAY', 'HOUR'] });
    itShouldSuggest("SELECT JSON_VALUE(a, '$.x' |) FROM t", { keywords: ['RETURNING', 'NULL ON EMPTY'] });
    itShouldSuggest("SELECT JSON_QUERY(a, '$.x' |) FROM t", { keywords: ['WITHOUT ARRAY WRAPPER'] });
    itShouldSuggest('SELECT JSON_OBJECT(|) FROM t', { keywords: ['KEY'], columns: ['t'] });
    itShouldSuggest("SELECT JSON_OBJECT('a' |) FROM t", { keywords: ['VALUE'] });
    itShouldSuggest('SELECT f(a => |) FROM t', { columns: ['t'], functions: true });
  });

  describe('Queries', () => {
    itShouldSuggest('SELECT a FROM t |', { keywords: ['EXCEPT', 'INTERSECT', 'UNION', 'OFFSET', 'QUALIFY', 'WINDOW'] });
    itShouldSuggest('SELECT a FROM t ORDER BY a |', { keywords: ['NULLS FIRST', 'NULLS LAST', 'OFFSET'] });
    itShouldSuggest('SELECT a FROM t LIMIT 3 |', { keywords: ['OFFSET'] });
    itShouldSuggest('SELECT a FROM t OFFSET 3 ROWS |', { keywords: ['FETCH FIRST'] });
    itShouldSuggest('SELECT a FROM t EXCEPT |', { keywords: ['ALL', 'SELECT'] });
    itShouldSuggest('SELECT a FROM t INTERSECT SELECT | FROM u', { ...SELECT_LIST, columns: ['u'] });
    itShouldSuggest('(SELECT a FROM t) UNION (SELECT | FROM u)', { ...SELECT_LIST, columns: ['u'] });
    itShouldSuggest('(SELECT a FROM t) |', { keywords: ['UNION', 'ORDER BY'] });
    itShouldSuggest('SELECT (SELECT | FROM u) FROM t', { ...SELECT_LIST, columns: ['u'] });
    itShouldSuggest('SELECT a FROM t WHERE a > ALL (SELECT | FROM u)', { ...SELECT_LIST, columns: ['u'] });
    itShouldSuggest('SELECT a FROM t WHERE (a, |) IN (SELECT a, b FROM u)', { columns: ['t'] });
    itShouldSuggest('SELECT * FROM t JOIN u |', { keywords: ['ON', 'USING'] });
    itShouldSuggest('SELECT * FROM t NATURAL |', { keywords: ['JOIN', 'LEFT JOIN'] });
    itShouldSuggest('SELECT * FROM t, LATERAL |', { keywords: ['TABLE'] });
    itShouldSuggest('TABLE |', { tables: true, databases: true });
    itShouldSuggest('INSERT INTO t TABLE |', { tables: true, databases: true });
    itShouldSuggest('INSERT INTO t (SELECT | FROM u)', { ...SELECT_LIST, columns: ['u'] });
    itShouldSuggest('INSERT INTO t (a, r.|)', { columns: ['t'] });

    it('should only know the column aliases of a table', () => {
      const { columns, subQueries } = complete('SELECT x.| FROM t AS x (a, b)');
      expect(columns).toEqual(['x']);
      expect(subQueries[0].alias).toEqual('x');
      expect(subQueries[0].columns.map(({ alias }) => alias)).toEqual(['a', 'b']);
    });

    it('should apply column aliases to a sub-query', () => {
      const { subQueries } = complete('SELECT x.| FROM (SELECT c, d FROM t) AS x (a, b)');
      expect(subQueries[0].columns.map(({ alias }) => alias)).toEqual(['a', 'b']);
      expect(subQueries[0].columns[0].identifierChain.map(({ name }) => name)).toEqual(['t', 'c']);
    });

    it('should apply column aliases to a common table expression', () => {
      const { commonTableExpressions } = flinkAutocompleteParser.parseSql(
        'WITH x (a, b) AS (SELECT c, d FROM t) SELECT ',
        ' FROM x'
      );
      expect(commonTableExpressions[0].columns.map(({ alias }) => alias)).toEqual(['a', 'b']);
    });
  });

  describe('Table functions', () => {
    itShouldSuggest('SELECT * FROM TUMBLE(|)', { keywords: ['TABLE'] });
    itShouldSuggest('SELECT * FROM TUMBLE(TABLE |)', { tables: true, databases: true });
    itShouldSuggest("SELECT | FROM TUMBLE(TABLE t, DESCRIPTOR(ts), INTERVAL '1' HOUR)", {
      ...SELECT_LIST,
      columns: ['t']
    });
    itShouldSuggest('SELECT * FROM f(|)', { keywords: ['TABLE', 'MODEL'], functions: true });
    itShouldSuggest('SELECT * FROM f(TABLE t |)', { keywords: ['PARTITION BY', 'ORDER BY'] });
    itShouldSuggest('SELECT * FROM f(TABLE t PARTITION BY |)', { columns: ['t'] });
    itShouldSuggest('SELECT * FROM f(input => |)', { keywords: ['TABLE', 'DESCRIPTOR'] });
    itShouldSuggest('SELECT * FROM t, LATERAL TABLE(|)', { keywords: ['VECTOR_SEARCH'], functions: true });
    itShouldSuggest('SELECT * FROM t, LATERAL TABLE(split(|))', { columns: ['t'], functions: true });
    itShouldSuggest('SELECT s.| FROM t, LATERAL TABLE(split(t.a)) AS s (word)', { columns: ['s'] });
    itShouldSuggest('SELECT u.| FROM t CROSS JOIN UNNEST(t.arr) WITH ORDINALITY AS u (x, i)', { columns: ['u'] });
  });

  describe('Windows and aggregates', () => {
    itShouldSuggest('SELECT SUM(a) OVER (ORDER BY ts RANGE BETWEEN |) FROM t', { keywords: ['INTERVAL'] });
    itShouldSuggest("SELECT SUM(a) OVER (ORDER BY ts RANGE BETWEEN INTERVAL '1' |) FROM t", { keywords: ['HOUR'] });
    itShouldSuggest('SELECT COUNT(*) | FROM t', { keywords: ['OVER', 'FILTER (WHERE'] });
    itShouldSuggest('SELECT COUNT(*) FILTER (|) FROM t', { keywords: ['WHERE'] });
    itShouldSuggest('SELECT COUNT(*) FILTER (WHERE |) FROM t', { columns: ['t'], functions: true });
    itShouldSuggest('SELECT f(a) | FROM t', { keywords: ['OVER'] });
    itShouldSuggest('SELECT LISTAGG(a) WITHIN GROUP (ORDER BY |) FROM t', { columns: ['t'] });
    itShouldSuggest('SELECT ARRAY_AGG(a |) FROM t', { keywords: ['ORDER BY'] });
    itShouldSuggest('SELECT a FROM t GROUP BY |', { keywords: ['GROUPING SETS', 'ROLLUP'], columns: ['t'] });
    itShouldSuggest('SELECT a FROM t GROUP BY GROUPING SETS ((a), |)', { columns: ['t'] });
    itShouldSuggest('SELECT SUM(a) OVER w FROM t WINDOW w AS (PARTITION BY |)', { columns: ['t'] });
    itShouldSuggest('SELECT a FROM t QUALIFY |', { columns: ['t'], functions: true });
  });

  describe('MATCH_RECOGNIZE', () => {
    itShouldSuggest('SELECT * FROM t MATCH_RECOGNIZE (|)', {
      keywords: ['PARTITION BY', 'ORDER BY', 'MEASURES', 'PATTERN ('],
      not: ['DEFINE']
    });
    itShouldSuggest('SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY |)', { columns: ['t'] });
    itShouldSuggest('SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts |)', { keywords: ['ASC', 'MEASURES'] });
    itShouldSuggest('SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts MEASURES A.|)', { columns: ['t'] });
    itShouldSuggest('SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (A B+) |)', {
      keywords: ['DEFINE', 'WITHIN INTERVAL'],
      not: ['MEASURES']
    });
    itShouldSuggest('SELECT * FROM t MATCH_RECOGNIZE (ORDER BY ts PATTERN (A B+) DEFINE B AS B.|)', { columns: ['t'] });

    it('should know the partition columns and the measures of the result', () => {
      const { columns, subQueries } = complete(
        'SELECT m.| FROM t MATCH_RECOGNIZE (PARTITION BY a MEASURES B.x AS y PATTERN (B) DEFINE B AS B.x > 1) AS m'
      );
      expect(columns).toEqual(['m']);
      expect(subQueries[0].alias).toEqual('m');
      expect(subQueries[0].columns).toEqual([
        { identifierChain: [{ name: 't' }, { name: 'a' }] },
        { alias: 'y', type: 'T' }
      ]);
    });
  });

  describe('Names with a catalog', () => {
    // There's no metadata for other catalogs
    itShouldSuggest('SELECT | FROM c.d.t', { ...SELECT_LIST, columns: ['t'], tables: false });
    itShouldSuggest('SELECT * FROM c.d.|', { tables: false, databases: false });
    itShouldSuggest('SELECT u.| FROM c.d.t x JOIN u ON x.a = u.a', { columns: ['u'] });
    itShouldSuggest('INSERT INTO c.d.t SELECT | FROM u', { ...SELECT_LIST, columns: ['u'] });

    it('should add a sub-query without columns', () => {
      expect(complete('SELECT x.| FROM c.d.t x').subQueries).toEqual([{ alias: 'x', columns: [] }]);
    });
  });

  describe('Materialized tables and DDL', () => {
    itShouldSuggest('CREATE |', { keywords: ['MATERIALIZED TABLE'] });
    itShouldSuggest('CREATE MATERIALIZED TABLE mt |', { keywords: ['AS', 'FRESHNESS', 'REFRESH_MODE', 'WITH'] });
    itShouldSuggest("CREATE MATERIALIZED TABLE mt FRESHNESS = INTERVAL '1' HOUR |", {
      keywords: ['AS', 'REFRESH_MODE'],
      not: ['FRESHNESS', 'WITH']
    });
    itShouldSuggest('CREATE MATERIALIZED TABLE mt REFRESH_MODE = |', { keywords: ['CONTINUOUS', 'FULL'] });
    itShouldSuggest('CREATE MATERIALIZED TABLE mt AS SELECT | FROM t', { ...SELECT_LIST, columns: ['t'] });
    itShouldSuggest('ALTER MATERIALIZED TABLE |', { tables: true, databases: true });
    itShouldSuggest('ALTER MATERIALIZED TABLE mt |', { keywords: ['REFRESH', 'RESUME', 'SUSPEND', 'SET'] });
    itShouldSuggest('DROP MATERIALIZED TABLE |', { keywords: ['IF EXISTS'], tables: true, databases: true });
    itShouldSuggest('ALTER TABLE t DROP r.|', { columns: ['t'] });
  });
});
