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

import { matchesType } from 'sql/reference/typeUtils';
import {
  initSharedAutocomplete,
  initSyntaxParser as initSharedSyntaxParser,
  identifierEquals,
  equalIgnoreCase,
  SIMPLE_TABLE_REF_SUGGESTIONS,
  adjustForPartialBackticks
} from 'parse/sql/sqlParseUtils';
import { isReservedKeyword } from 'parse/sql/flink/reservedKeywords';
import { RESERVED_WORDS } from 'sql/reference/flink/reservedKeywords';

// The columns that window functions add, see sql_window_tvf.jison
const WINDOW_COLUMNS = ['window_start', 'window_end', 'window_time'];

// In the order they have in the statement, see sql_match_recognize.jison
const MATCH_RECOGNIZE_CLAUSES = [
  'PARTITION BY',
  'ORDER BY',
  'MEASURES',
  'ONE ROW PER MATCH',
  'AFTER MATCH SKIP',
  'PATTERN (',
  'WITHIN INTERVAL',
  'SUBSET',
  'DEFINE'
];

// The functions of the autocomplete parser in this file that the Flink grammar uses also outside of the _EDIT rules
const SYNTAX_PARSER_NOOP_FUNCTIONS = [
  'addFunctionSuffixKeywords',
  'addFunctionTablePrimary',
  'addTableFunctionLocation',
  'addTablePrimaryWithAlias',
  'createTableSubQuery',
  'removeFunctionTablePrimaries',
  'renameSubQueryColumns'
];

// Reserved words that are likely out of place where an identifier is expected, rather than names without backticks
const CLAUSE_KEYWORDS = new Set(
  (
    'ALL AND ANY AS BETWEEN BY CASE CREATE CROSS DELETE DISTINCT DROP ELSE END EXCEPT EXISTS FETCH FOR FROM FULL GROUP ' +
    'HAVING IN INNER INSERT INTERSECT INTO IS JOIN LATERAL LEFT LIKE LIMIT NATURAL NOT ON OR ORDER OUTER OVER PARTITION ' +
    'QUALIFY RIGHT SELECT SET SOME TABLE THEN UNION UPDATE USING VALUES WHEN WHERE WINDOW WITH'
  ).split(' ')
);

// Reserved words that start a function or a literal and are common as column names
const FUNCTION_LIKE_NAMES = new Set(['DATE', 'HOUR', 'MINUTE', 'MONTH', 'SECOND', 'TIME', 'YEAR']);

const toReservedWordError = (error, text = error.text, loc = error.loc) =>
  Object.assign({}, error, {
    text,
    loc,
    expected: [{ text: '`' + text + '`', distance: 0 }],
    expectedIdentifier: true,
    incompleteStatement: true,
    possibleReserved: true
  });

const initSyntaxParser = function (parser) {
  initSharedSyntaxParser(parser);

  SYNTAX_PARSER_NOOP_FUNCTIONS.forEach(noopFn => {
    parser[noopFn] = () => {};
  });
  parser.createFunctionTablePrimary = () => ({});
  parser.createMatchRecognizePrimary = () => ({});
  parser.createWindowTablePrimary = () => ({});

  // Used by the lexer, reserved keywords and operators that Flink doesn't support are reported as errors
  parser.isStrict = true;
  parser.isReservedKeyword = isReservedKeyword;

  // The shared function ignores errors where the text is also one of the expected keywords, that would accept names like
  // "count" without backticks as COUNT is also the token of the function.
  const parseSyntax = parser.parseSyntax;
  parser.parseSyntax = (beforeCursor, afterCursor, debug) => {
    const result = parseSyntax(beforeCursor, afterCursor, debug);
    const error = parser.yy.error;
    if (!error) {
      return result;
    }
    if (!result && error.token === '<flink>RESERVED') {
      return toReservedWordError(error);
    }
    if (result && result.expected.length) {
      const word = result.text.toUpperCase();
      if (
        result.expectedIdentifier &&
        !result.possibleReserved &&
        RESERVED_WORDS.has(word) &&
        !CLAUSE_KEYWORDS.has(word)
      ) {
        return toReservedWordError(result);
      }
    } else if (result && result.token !== 'EOF' && result.text !== '(') {
      // For e.g. "SELECT year FROM tbl" the error is at FROM, as a parenthesis is expected after the function
      const linesBefore = (beforeCursor + afterCursor).split('\n').slice(0, result.loc.first_line);
      linesBefore.push(linesBefore.pop().substring(0, result.loc.first_column));
      const match = linesBefore.join('\n').match(/(?:^|[^\w`.])([a-z]+)\s*$/i);
      if (match && FUNCTION_LIKE_NAMES.has(match[1].toUpperCase())) {
        const word = match[1];
        while (!linesBefore[linesBefore.length - 1].trim()) {
          linesBefore.pop();
        }
        const end = linesBefore[linesBefore.length - 1].trimEnd().length;
        return toReservedWordError(result, word, {
          first_line: linesBefore.length,
          last_line: linesBefore.length,
          first_column: end - word.length,
          last_column: end
        });
      }
    }
    return result;
  };
};

const initSqlParser = function (parser) {
  initSharedAutocomplete(parser);

  // Statements with mistakes can still be completed
  parser.isStrict = false;
  parser.isReservedKeyword = () => false;

  parser.prepareNewStatement = function () {
    linkTablePrimaries();
    parser.commitLocations();

    delete parser.yy.latestCommonTableExpressions;
    delete parser.yy.correlatedSubQuery;
    parser.yy.subQueries = [];
    parser.yy.selectListAliases = [];
    parser.yy.latestTablePrimaries = [];

    prioritizeSuggestions();
  };

  parser.yy.parseError = function (message, error) {
    parser.yy.errors.push(error);
    return message;
  };

  parser.addCommonTableExpressions = function (identifiers) {
    parser.yy.result.commonTableExpressions = identifiers;
    parser.yy.latestCommonTableExpressions = identifiers;
  };

  parser.isInSubquery = function () {
    return !!parser.yy.primariesStack.length;
  };

  parser.pushQueryState = function () {
    parser.yy.resultStack.push(parser.yy.result);
    parser.yy.locationsStack.push(parser.yy.locations);
    parser.yy.selectListAliasesStack.push(parser.yy.selectListAliases);
    parser.yy.primariesStack.push(parser.yy.latestTablePrimaries);
    parser.yy.subQueriesStack.push(parser.yy.subQueries);

    parser.yy.result = {};
    parser.yy.locations = [];
    parser.yy.selectListAliases = []; // Not allowed in correlated sub-queries

    if (parser.yy.correlatedSubQuery) {
      parser.yy.latestTablePrimaries = parser.yy.latestTablePrimaries.concat();
      parser.yy.subQueries = parser.yy.subQueries.concat();
    } else {
      parser.yy.latestTablePrimaries = [];
      parser.yy.subQueries = [];
    }
  };

  parser.popQueryState = function (subQuery) {
    linkTablePrimaries();
    parser.commitLocations();

    if (Object.keys(parser.yy.result).length === 0) {
      parser.yy.result = parser.yy.resultStack.pop();
    } else {
      parser.yy.resultStack.pop();
    }
    const oldSubQueries = parser.yy.subQueries;
    parser.yy.subQueries = parser.yy.subQueriesStack.pop();
    if (subQuery) {
      if (oldSubQueries.length > 0) {
        subQuery.subQueries = oldSubQueries;
      }
      parser.yy.subQueries.push(subQuery);
    }

    parser.yy.latestTablePrimaries = parser.yy.primariesStack.pop();
    parser.yy.locations = parser.yy.locationsStack.pop();
    parser.yy.selectListAliases = parser.yy.selectListAliasesStack.pop();
  };

  parser.suggestSelectListAliases = function () {
    if (
      parser.yy.selectListAliases &&
      parser.yy.selectListAliases.length > 0 &&
      parser.yy.result.suggestColumns &&
      (typeof parser.yy.result.suggestColumns.identifierChain === 'undefined' ||
        parser.yy.result.suggestColumns.identifierChain.length === 0)
    ) {
      parser.yy.result.suggestColumnAliases = parser.yy.selectListAliases;
    }
  };

  parser.mergeSuggestKeywords = function () {
    let result = [];
    Array.prototype.slice.call(arguments).forEach(suggestion => {
      if (typeof suggestion !== 'undefined' && typeof suggestion.suggestKeywords !== 'undefined') {
        result = result.concat(suggestion.suggestKeywords);
      }
    });
    if (result.length > 0) {
      return { suggestKeywords: result };
    }
    return {};
  };

  parser.suggestValueExpressionKeywords = function (valueExpression, extras) {
    const expressionKeywords = parser.getValueExpressionKeywords(valueExpression, extras);
    parser.suggestKeywords(expressionKeywords.suggestKeywords);
    if (expressionKeywords.suggestColRefKeywords) {
      parser.suggestColRefKeywords(expressionKeywords.suggestColRefKeywords);
    }
    if (valueExpression.lastType) {
      parser.addColRefIfExists(valueExpression.lastType);
    } else {
      parser.addColRefIfExists(valueExpression);
    }
  };

  parser.getSelectListKeywords = function (excludeAsterisk) {
    const keywords = [{ value: 'CASE', weight: 450 }, 'FALSE', 'TRUE', 'NULL'];
    if (!excludeAsterisk) {
      keywords.push({ value: '*', weight: 10000 });
    }
    return keywords;
  };

  parser.getValueExpressionKeywords = function (valueExpression, extras) {
    const types = valueExpression.lastType ? valueExpression.lastType.types : valueExpression.types;
    // We could have valueExpression.columnReference to suggest based on column type
    let keywords = [
      '<',
      '<=',
      '<>',
      '=',
      '>',
      '>=',
      'BETWEEN',
      'IN',
      'IS NOT NULL',
      'IS NULL',
      'IS NOT TRUE',
      'IS TRUE',
      'IS NOT FALSE',
      'IS FALSE',
      'IS NOT UNKNOWN',
      'IS UNKNOWN',
      'NOT BETWEEN',
      'NOT IN'
    ];
    if (extras) {
      keywords = keywords.concat(extras);
    }
    if (valueExpression.suggestKeywords) {
      keywords = keywords.concat(valueExpression.suggestKeywords);
    }
    if (types.length === 1 && types[0] === 'COLREF') {
      return {
        suggestKeywords: keywords,
        suggestColRefKeywords: {
          BOOLEAN: ['AND', 'OR'],
          NUMBER: ['+', '-', '*', '/', '%'],
          STRING: ['||', 'LIKE', 'NOT LIKE', 'NOT SIMILAR TO', 'SIMILAR TO']
        }
      };
    }
    if (matchesType(parser.yy.activeDialect, ['BOOLEAN'], types)) {
      keywords = keywords.concat(['AND', 'OR']);
    }
    if (matchesType(parser.yy.activeDialect, ['NUMBER'], types)) {
      keywords = keywords.concat(['+', '-', '*', '/', '%']);
    }
    if (matchesType(parser.yy.activeDialect, ['STRING'], types)) {
      keywords = keywords.concat(['||', 'LIKE', 'NOT LIKE', 'NOT SIMILAR TO', 'SIMILAR TO']);
    }
    return { suggestKeywords: keywords };
  };

  parser.getTypeKeywords = function () {
    return [
      'ARRAY<>',
      'BIGINT',
      'BINARY',
      'BOOLEAN',
      'BYTES',
      'CHAR',
      'DATE',
      'DECIMAL',
      'DOUBLE',
      'FLOAT',
      'INT',
      'MAP<>',
      'MULTISET<>',
      'ROW<>',
      'SMALLINT',
      'STRING',
      'TIME',
      'TIMESTAMP',
      'TIMESTAMP_LTZ',
      'TINYINT',
      'VARBINARY',
      'VARCHAR'
    ];
  };

  parser.getShowLikeKeywords = function (ilikeSupported) {
    return ilikeSupported ? ['ILIKE', 'LIKE', 'NOT ILIKE', 'NOT LIKE'] : ['LIKE', 'NOT LIKE'];
  };

  /**
   * Returns the keywords that can follow a complete column definition of CREATE TABLE or ALTER TABLE ADD/MODIFY.
   *
   * @param {Object} column - the column definition body, i.e. { type, nullability, primaryKey, comment, metadata, ... }
   * @param {boolean} [positionAllowed] - true if FIRST and AFTER can follow (ALTER TABLE)
   */
  parser.getDistributionKeywords = function () {
    return ['BY', 'BY HASH', 'BY RANGE', 'INTO'];
  };

  parser.getColumnDefinitionKeywords = function (column, positionAllowed) {
    const keywords = [];
    if (column.metadata) {
      if (!column.metadataFrom && !column.virtual && !column.comment) {
        keywords.push('FROM');
      }
      if (!column.virtual && !column.comment) {
        keywords.push('VIRTUAL');
      }
    } else if (!column.computed) {
      if (!column.nullability && !column.primaryKey && !column.comment) {
        keywords.push('NOT NULL');
      }
      if (!column.primaryKey && !column.comment) {
        keywords.push('CONSTRAINT', 'METADATA', 'PRIMARY KEY NOT ENFORCED');
      }
    }
    if (!column.comment) {
      keywords.push('COMMENT');
    }
    if (positionAllowed) {
      keywords.push('AFTER', 'FIRST');
    }
    return keywords;
  };

  parser.getColumnDataTypeKeywords = function () {
    return parser.getTypeKeywords();
  };

  parser.addColRefIfExists = function (valueExpression) {
    const columnReference = valueExpression.columnReference;
    if (columnReference && !columnReference[columnReference.length - 1]?.asterisk) {
      parser.yy.result.colRef = { identifierChain: columnReference };
    }
  };

  parser.selectListNoTableSuggest = function (selectListEdit, hasDistinctOrAll) {
    if (selectListEdit.cursorAtStart) {
      let keywords = parser.getSelectListKeywords();
      if (!hasDistinctOrAll) {
        keywords = keywords.concat([
          { value: 'ALL', weight: 2 },
          { value: 'DISTINCT', weight: 2 }
        ]);
      }
      parser.suggestKeywords(keywords);
    } else {
      parser.checkForKeywords(selectListEdit);
    }
    if (selectListEdit.suggestFunctions) {
      parser.suggestFunctions();
    }
    if (selectListEdit.suggestColumns) {
      parser.suggestColumns();
    }
    if (
      selectListEdit.suggestAggregateFunctions &&
      (!hasDistinctOrAll || hasDistinctOrAll === 'ALL')
    ) {
      parser.suggestAggregateFunctions();
      parser.suggestAnalyticFunctions();
    }
  };

  parser.suggestJoinConditions = function (details) {
    parser.yy.result.suggestJoinConditions = details || {};
    if (parser.yy.latestTablePrimaries && !parser.yy.result.suggestJoinConditions.tablePrimaries) {
      parser.yy.result.suggestJoinConditions.tablePrimaries =
        parser.yy.latestTablePrimaries.concat();
    }
  };

  // Lookup joins, "JOIN tbl FOR SYSTEM_TIME AS OF ...", the clause has to be before the alias
  const suggestSystemTimeForJoin = function () {
    const { suggestJoinConditions, suggestKeywords } = parser.yy.result;
    const tablePrimaries = suggestJoinConditions?.prependOn && suggestJoinConditions.tablePrimaries;
    const joined = tablePrimaries?.[tablePrimaries.length - 1];
    if (
      suggestKeywords &&
      joined?.identifierChain &&
      !joined.alias &&
      !joined.systemTime &&
      !joined.windowTvf
    ) {
      parser.suggestKeywords(
        suggestKeywords.concat({ value: 'FOR SYSTEM_TIME AS OF', weight: 2.9 })
      );
    }
  };

  parser.suggestJoins = function (details) {
    parser.yy.result.suggestJoins = details || {};
  };

  parser.findCaseType = function (whenThenList) {
    const types = {};
    whenThenList.caseTypes.forEach(valueExpression => {
      valueExpression.types.forEach(type => {
        types[type] = true;
      });
    });
    if (Object.keys(types).length === 1) {
      return { types: [Object.keys(types)[0]] };
    }
    return { types: ['T'] };
  };

  parser.applyArgumentTypesToSuggestions = function (functionName, position) {
    if (parser.yy.result.suggestFunctions || parser.yy.result.suggestColumns) {
      parser.yy.result.udfArgument = {
        name: functionName.toLowerCase(),
        position: position
      };
    }
  };

  parser.commitLocations = function () {
    if (parser.yy.locations.length === 0) {
      return;
    }

    const tablePrimaries = parser.yy.latestTablePrimaries;

    let i = parser.yy.locations.length;

    while (i--) {
      const location = parser.yy.locations[i];
      if (location.type === 'variable' && location.colRef) {
        parser.expandIdentifierChain({
          wrapper: location.colRef,
          tablePrimaries: tablePrimaries,
          isColumnWrapper: true
        });
        delete location.colRef.linked;
      }

      if (location.type === 'unknown') {
        if (
          typeof location.identifierChain !== 'undefined' &&
          location.identifierChain.length > 0 &&
          location.identifierChain.length <= 2 &&
          tablePrimaries
        ) {
          let found = tablePrimaries.filter(primary => {
            return (
              equalIgnoreCase(primary.alias, location.identifierChain[0].name) ||
              (primary.identifierChain &&
                equalIgnoreCase(primary.identifierChain[0].name, location.identifierChain[0].name))
            );
          });
          if (!found.length && location.firstInChain) {
            found = tablePrimaries.filter(primary => {
              return (
                !primary.alias &&
                primary.identifierChain &&
                equalIgnoreCase(
                  primary.identifierChain[primary.identifierChain.length - 1].name,
                  location.identifierChain[0].name
                )
              );
            });
          }

          if (found.length) {
            if (
              found[0].identifierChain.length > 1 &&
              location.identifierChain.length === 1 &&
              equalIgnoreCase(found[0].identifierChain[0].name, location.identifierChain[0].name)
            ) {
              location.type = 'database';
            } else if (
              found[0].alias &&
              equalIgnoreCase(location.identifierChain[0].name, found[0].alias) &&
              location.identifierChain.length > 1
            ) {
              location.type = 'column';
              parser.expandIdentifierChain({
                tablePrimaries: tablePrimaries,
                wrapper: location,
                anyOwner: true
              });
            } else if (
              !found[0].alias &&
              found[0].identifierChain &&
              equalIgnoreCase(
                location.identifierChain[0].name,
                found[0].identifierChain[found[0].identifierChain.length - 1].name
              ) &&
              location.identifierChain.length > 1
            ) {
              location.type = 'column';
              parser.expandIdentifierChain({
                tablePrimaries: tablePrimaries,
                wrapper: location,
                anyOwner: true
              });
            } else {
              location.type = 'table';
              parser.expandIdentifierChain({
                tablePrimaries: tablePrimaries,
                wrapper: location,
                anyOwner: true
              });
            }
          } else if (parser.yy.subQueries) {
            found = parser.yy.subQueries.filter(subQuery => {
              return equalIgnoreCase(subQuery.alias, location.identifierChain[0].name);
            });
            if (found.length > 0) {
              location.type = 'subQuery';
              location.identifierChain = [{ subQuery: found[0].alias }];
            }
          }
        }
      }

      if (location.type === 'asterisk' && !location.linked) {
        if (tablePrimaries && tablePrimaries.length > 0) {
          location.tables = [];
          location.linked = false;
          if (!location.identifierChain) {
            location.identifierChain = [{ asterisk: true }];
          }
          parser.expandIdentifierChain({
            tablePrimaries: tablePrimaries,
            wrapper: location,
            anyOwner: false
          });
          if (location.tables.length === 0) {
            parser.yy.locations.splice(i, 1);
          }
        } else {
          parser.yy.locations.splice(i, 1);
        }
      }

      if (
        location.type === 'table' &&
        typeof location.identifierChain !== 'undefined' &&
        location.identifierChain.length === 1 &&
        location.identifierChain[0].name
      ) {
        // Could be a cte reference
        parser.yy.locations.some(otherLocation => {
          if (
            otherLocation.type === 'alias' &&
            otherLocation.source === 'cte' &&
            identifierEquals(otherLocation.alias, location.identifierChain[0].name)
          ) {
            // TODO: Possibly add the other location if we want to show the link in the future.
            //       i.e. highlight select definition on hover over alias, also for subquery references.
            location.type = 'alias';
            location.target = 'cte';
            location.alias = location.identifierChain[0].name;
            delete location.identifierChain;
            return true;
          }
        });
      }

      if (
        location.type === 'table' &&
        (typeof location.identifierChain === 'undefined' || location.identifierChain.length === 0)
      ) {
        parser.yy.locations.splice(i, 1);
      }

      if (location.type === 'unknown') {
        location.type = 'column';
      }

      // A column location might refer to a previously defined alias, i.e. last 'foo' in "SELECT cast(id AS int) foo FROM tbl ORDER BY foo;"
      if (location.type === 'column') {
        for (let j = i - 1; j >= 0; j--) {
          const otherLocation = parser.yy.locations[j];
          if (
            otherLocation.type === 'alias' &&
            otherLocation.source === 'column' &&
            location.identifierChain &&
            location.identifierChain.length === 1 &&
            location.identifierChain[0].name &&
            otherLocation.alias &&
            location.identifierChain[0].name.toLowerCase() === otherLocation.alias.toLowerCase()
          ) {
            location.type = 'alias';
            location.source = 'column';
            location.alias = location.identifierChain[0].name;
            delete location.identifierChain;
            location.parentLocation = otherLocation.parentLocation;
            break;
          }
        }
      }

      if (location.type === 'column') {
        const initialIdentifierChain = location.identifierChain
          ? location.identifierChain.concat()
          : undefined;

        parser.expandIdentifierChain({
          tablePrimaries: tablePrimaries,
          wrapper: location,
          anyOwner: true,
          isColumnWrapper: true,
          isColumnLocation: true
        });

        if (typeof location.identifierChain === 'undefined') {
          parser.yy.locations.splice(i, 1);
        } else if (
          location.identifierChain.length === 0 &&
          initialIdentifierChain &&
          initialIdentifierChain.length === 1
        ) {
          // This is for the case "SELECT tblOrColName FROM db.tblOrColName";
          location.identifierChain = initialIdentifierChain;
        }
      }
      if (location.type === 'column' && location.identifierChain) {
        if (location.identifierChain.length > 1 && location.tables && location.tables.length > 0) {
          location.type = 'complex';
        }
      }
      delete location.firstInChain;
      if (location.type !== 'column' && location.type !== 'complex') {
        delete location.qualified;
      } else if (typeof location.qualified === 'undefined') {
        location.qualified = false;
      }
    }

    if (parser.yy.locations.length > 0) {
      parser.yy.allLocations = parser.yy.allLocations.concat(parser.yy.locations);
      parser.yy.locations = [];
    }
  };

  const prioritizeSuggestions = function () {
    parser.yy.result.lowerCase = parser.yy.lowerCase || false;

    const cteIndex = {};

    if (typeof parser.yy.latestCommonTableExpressions !== 'undefined') {
      parser.yy.latestCommonTableExpressions.forEach(cte => {
        cteIndex[cte.alias.toLowerCase()] = cte;
      });
    }

    SIMPLE_TABLE_REF_SUGGESTIONS.forEach(suggestionType => {
      if (
        suggestionType !== 'suggestAggregateFunctions' &&
        typeof parser.yy.result[suggestionType] !== 'undefined' &&
        parser.yy.result[suggestionType].tables.length === 0
      ) {
        delete parser.yy.result[suggestionType];
      } else if (
        typeof parser.yy.result[suggestionType] !== 'undefined' &&
        typeof parser.yy.result[suggestionType].tables !== 'undefined'
      ) {
        for (let i = parser.yy.result[suggestionType].tables.length - 1; i >= 0; i--) {
          const table = parser.yy.result[suggestionType].tables[i];
          if (
            table.identifierChain.length === 1 &&
            typeof table.identifierChain[0].name !== 'undefined' &&
            typeof cteIndex[table.identifierChain[0].name.toLowerCase()] !== 'undefined'
          ) {
            parser.yy.result[suggestionType].tables.splice(i, 1);
          }
        }
      }
    });

    if (typeof parser.yy.result.colRef !== 'undefined') {
      if (
        !parser.yy.result.colRef.linked ||
        typeof parser.yy.result.colRef.identifierChain === 'undefined' ||
        parser.yy.result.colRef.identifierChain.length === 0
      ) {
        delete parser.yy.result.colRef;
        if (typeof parser.yy.result.suggestColRefKeywords !== 'undefined') {
          Object.keys(parser.yy.result.suggestColRefKeywords).forEach(type => {
            parser.yy.result.suggestKeywords = parser.yy.result.suggestKeywords.concat(
              parser.createWeightedKeywords(parser.yy.result.suggestColRefKeywords[type], -1)
            );
          });
          delete parser.yy.result.suggestColRefKeywords;
        }
        if (
          parser.yy.result.suggestColumns &&
          parser.yy.result.suggestColumns.types.length === 1 &&
          parser.yy.result.suggestColumns.types[0] === 'COLREF'
        ) {
          parser.yy.result.suggestColumns.types = ['T'];
        }
        delete parser.yy.result.suggestValues;
      }
    }

    if (typeof parser.yy.result.colRef !== 'undefined') {
      if (
        !parser.yy.result.suggestValues &&
        !parser.yy.result.suggestColRefKeywords &&
        (!parser.yy.result.suggestColumns || parser.yy.result.suggestColumns.types[0] !== 'COLREF')
      ) {
        delete parser.yy.result.colRef;
      }
    }
    if (
      typeof parser.yy.result.suggestIdentifiers !== 'undefined' &&
      parser.yy.result.suggestIdentifiers.length > 0
    ) {
      delete parser.yy.result.suggestTables;
      delete parser.yy.result.suggestDatabases;
    }
    if (typeof parser.yy.result.suggestColumns !== 'undefined') {
      const suggestColumns = parser.yy.result.suggestColumns;
      if (typeof suggestColumns.tables === 'undefined' || suggestColumns.tables.length === 0) {
        delete parser.yy.result.suggestColumns;
        delete parser.yy.result.subQueries;
      } else {
        delete parser.yy.result.suggestTables;
        delete parser.yy.result.suggestDatabases;

        suggestColumns.tables.forEach(table => {
          if (
            typeof table.identifierChain !== 'undefined' &&
            table.identifierChain.length === 1 &&
            typeof table.identifierChain[0].name !== 'undefined'
          ) {
            const cte = cteIndex[table.identifierChain[0].name.toLowerCase()];
            if (typeof cte !== 'undefined') {
              delete table.identifierChain[0].name;
              table.identifierChain[0].cte = cte.alias;
            }
          } else if (typeof table.identifierChain === 'undefined' && table.subQuery) {
            table.identifierChain = [{ subQuery: table.subQuery }];
            delete table.subQuery;
          }
        });

        if (
          typeof suggestColumns.identifierChain !== 'undefined' &&
          suggestColumns.identifierChain.length === 0
        ) {
          delete suggestColumns.identifierChain;
        }
      }
    } else {
      delete parser.yy.result.subQueries;
    }

    if (typeof parser.yy.result.suggestJoinConditions !== 'undefined') {
      if (
        typeof parser.yy.result.suggestJoinConditions.tables === 'undefined' ||
        parser.yy.result.suggestJoinConditions.tables.length === 0
      ) {
        delete parser.yy.result.suggestJoinConditions;
      }
    }

    if (
      typeof parser.yy.result.suggestTables !== 'undefined' &&
      typeof parser.yy.result.commonTableExpressions !== 'undefined'
    ) {
      const ctes = [];
      parser.yy.result.commonTableExpressions.forEach(cte => {
        const suggestion = { name: cte.alias };
        if (parser.yy.result.suggestTables.prependFrom) {
          suggestion.prependFrom = true;
        }
        if (parser.yy.result.suggestTables.prependQuestionMark) {
          suggestion.prependQuestionMark = true;
        }
        ctes.push(suggestion);
      });
      if (ctes.length > 0) {
        parser.yy.result.suggestCommonTableExpressions = ctes;
      }
    }
  };

  const addCleanTablePrimary = function (tables, tablePrimary) {
    if (tablePrimary.alias) {
      tables.push({ alias: tablePrimary.alias, identifierChain: tablePrimary.identifierChain });
    } else {
      tables.push({ identifierChain: tablePrimary.identifierChain });
    }
  };

  parser.expandIdentifierChain = function (options) {
    const wrapper = options.wrapper;
    const anyOwner = options.anyOwner;
    const isColumnWrapper = options.isColumnWrapper;
    const isColumnLocation = options.isColumnLocation;
    let tablePrimaries = options.tablePrimaries || parser.yy.latestTablePrimaries;

    if (typeof wrapper.identifierChain === 'undefined' || typeof tablePrimaries === 'undefined') {
      return;
    }
    let identifierChain = wrapper.identifierChain.concat();

    if (tablePrimaries.length === 0) {
      delete wrapper.identifierChain;
      return;
    }

    if (!anyOwner) {
      tablePrimaries = filterTablePrimariesForOwner(tablePrimaries, wrapper.owner);
    }

    if (identifierChain.length > 0 && identifierChain[identifierChain.length - 1].asterisk) {
      const tables = [];
      tablePrimaries.forEach(tablePrimary => {
        if (identifierChain.length > 1 && !tablePrimary.subQueryAlias) {
          if (
            identifierChain.length === 2 &&
            equalIgnoreCase(tablePrimary.alias, identifierChain[0].name)
          ) {
            addCleanTablePrimary(tables, tablePrimary);
          } else if (
            identifierChain.length === 2 &&
            equalIgnoreCase(tablePrimary.identifierChain[0].name, identifierChain[0].name)
          ) {
            addCleanTablePrimary(tables, tablePrimary);
          } else if (
            identifierChain.length === 3 &&
            tablePrimary.identifierChain.length > 1 &&
            equalIgnoreCase(tablePrimary.identifierChain[0].name, identifierChain[0].name) &&
            equalIgnoreCase(tablePrimary.identifierChain[1].name, identifierChain[1].name)
          ) {
            addCleanTablePrimary(tables, tablePrimary);
          }
        } else if (tablePrimary.subQueryAlias) {
          tables.push({ identifierChain: [{ subQuery: tablePrimary.subQueryAlias }] });
        } else {
          addCleanTablePrimary(tables, tablePrimary);
        }
      });
      // Possible Joins
      if (tables.length > 0) {
        wrapper.tables = tables;
        delete wrapper.identifierChain;
        return;
      }
    }

    // IdentifierChain contains a possibly started identifier or empty, example: a.b.c = ['a', 'b', 'c']
    // Reduce the tablePrimaries to the one that matches the first identifier if found
    let foundPrimary;
    let doubleMatch = false;
    let aliasMatch = false;
    if (identifierChain.length > 0) {
      for (let i = 0; i < tablePrimaries.length; i++) {
        if (tablePrimaries[i].subQueryAlias) {
          if (equalIgnoreCase(tablePrimaries[i].subQueryAlias, identifierChain[0].name)) {
            foundPrimary = tablePrimaries[i];
          }
        } else if (equalIgnoreCase(tablePrimaries[i].alias, identifierChain[0].name)) {
          foundPrimary = tablePrimaries[i];
          aliasMatch = true;
          break;
        } else if (
          tablePrimaries[i].identifierChain.length > 1 &&
          identifierChain.length > 1 &&
          equalIgnoreCase(tablePrimaries[i].identifierChain[0].name, identifierChain[0].name) &&
          equalIgnoreCase(tablePrimaries[i].identifierChain[1].name, identifierChain[1].name)
        ) {
          foundPrimary = tablePrimaries[i];
          doubleMatch = true;
          break;
        } else if (
          !foundPrimary &&
          equalIgnoreCase(tablePrimaries[i].identifierChain[0].name, identifierChain[0].name) &&
          identifierChain.length > (isColumnLocation ? 1 : 0)
        ) {
          foundPrimary = tablePrimaries[i];
          // No break as first two can still match.
        } else if (
          !foundPrimary &&
          tablePrimaries[i].identifierChain.length > 1 &&
          !tablePrimaries[i].alias &&
          equalIgnoreCase(
            tablePrimaries[i].identifierChain[tablePrimaries[i].identifierChain.length - 1].name,
            identifierChain[0].name
          )
        ) {
          // This is for the case SELECT baa. FROM bla.baa, blo.boo;
          foundPrimary = tablePrimaries[i];
          break;
        }
      }
    }

    if (foundPrimary) {
      identifierChain.shift();
      if (doubleMatch) {
        identifierChain.shift();
      }
    } else if (tablePrimaries.length === 1 && !isColumnWrapper) {
      foundPrimary = tablePrimaries[0];
    }

    if (foundPrimary) {
      if (isColumnWrapper) {
        wrapper.identifierChain = identifierChain;
        if (foundPrimary.subQueryAlias) {
          wrapper.tables = [{ subQuery: foundPrimary.subQueryAlias }];
        } else if (foundPrimary.alias) {
          if (!isColumnLocation && isColumnWrapper && aliasMatch) {
            // TODO: add alias on table in suggestColumns (needs support in sqlAutocomplete3.js)
            // the case is: SELECT cu.| FROM customers cu;
            // This prevents alias from being added automatically in sqlAutocompleter.js
            wrapper.tables = [{ identifierChain: foundPrimary.identifierChain }];
          } else {
            wrapper.tables = [
              { identifierChain: foundPrimary.identifierChain, alias: foundPrimary.alias }
            ];
          }
        } else {
          wrapper.tables = [{ identifierChain: foundPrimary.identifierChain }];
        }
      } else {
        if (foundPrimary.subQueryAlias) {
          identifierChain.unshift({ subQuery: foundPrimary.subQueryAlias });
        } else {
          identifierChain = foundPrimary.identifierChain.concat(identifierChain);
        }
        if (wrapper.tables) {
          wrapper.tables.push({ identifierChain: identifierChain });
          delete wrapper.identifierChain;
        } else {
          wrapper.identifierChain = identifierChain;
        }
      }
    } else {
      if (isColumnWrapper) {
        wrapper.tables = [];
      }
      tablePrimaries.forEach(tablePrimary => {
        const targetTable = tablePrimary.subQueryAlias
          ? { subQuery: tablePrimary.subQueryAlias }
          : { identifierChain: tablePrimary.identifierChain };
        if (tablePrimary.alias) {
          targetTable.alias = tablePrimary.alias;
        }
        if (wrapper.tables) {
          wrapper.tables.push(targetTable);
        }
      });
    }
    delete wrapper.owner;
    wrapper.linked = true;
  };

  const filterTablePrimariesForOwner = function (tablePrimaries, owner) {
    const result = [];
    tablePrimaries.forEach(primary => {
      if (typeof owner === 'undefined' && typeof primary.owner === 'undefined') {
        result.push(primary);
      } else if (owner === primary.owner) {
        result.push(primary);
      }
    });
    return result;
  };

  const convertTablePrimariesToSuggestions = function (tablePrimaries) {
    const tables = [];
    const identifiers = [];
    tablePrimaries.forEach(tablePrimary => {
      if (tablePrimary.identifierChain && tablePrimary.identifierChain.length > 0) {
        const table = { identifierChain: tablePrimary.identifierChain };
        if (tablePrimary.alias) {
          table.alias = tablePrimary.alias;
          identifiers.push({ name: table.alias + '.', type: 'alias' });
        } else {
          const lastIdentifier =
            tablePrimary.identifierChain[tablePrimary.identifierChain.length - 1];
          if (typeof lastIdentifier.name !== 'undefined') {
            identifiers.push({ name: lastIdentifier.name + '.', type: 'table' });
          } else if (typeof lastIdentifier.subQuery !== 'undefined') {
            identifiers.push({ name: lastIdentifier.subQuery + '.', type: 'sub-query' });
          }
        }
        tables.push(table);
      } else if (tablePrimary.subQueryAlias) {
        identifiers.push({ name: tablePrimary.subQueryAlias + '.', type: 'sub-query' });
        tables.push({ identifierChain: [{ subQuery: tablePrimary.subQueryAlias }] });
      }
    });
    if (identifiers.length > 0) {
      if (typeof parser.yy.result.suggestIdentifiers === 'undefined') {
        parser.yy.result.suggestIdentifiers = identifiers;
      } else {
        parser.yy.result.suggestIdentifiers = identifiers.concat(
          parser.yy.result.suggestIdentifiers
        );
      }
    }
    parser.yy.result.suggestColumns.tables = tables;
    if (
      parser.yy.result.suggestColumns.identifierChain &&
      parser.yy.result.suggestColumns.identifierChain.length === 0
    ) {
      delete parser.yy.result.suggestColumns.identifierChain;
    }
    parser.yy.result.suggestColumns.linked = true;
  };

  /**
   * Marks the tables of the column suggestions that are the input of a window table-valued function, e.g.
   * "FROM TABLE(TUMBLE(TABLE tbl, ...))", the window columns window_start, window_end and window_time are suggested
   * for those tables in addition to the columns of the table.
   *
   * @param {Object} suggestColumns - the column suggestions linked to the latest table primaries
   * @param {string} [reference] - the first identifier the columns were referenced with before linking, e.g. 'w' for
   *                               "w.|", which can be the alias of a table primary
   */
  const markWindowTvfTables = function (suggestColumns, reference) {
    const primaries = parser.yy.latestTablePrimaries;
    if (!suggestColumns.tables || !primaries.some(primary => primary.windowTvf)) {
      return;
    }
    const aliasedPrimary =
      reference && primaries.find(primary => equalIgnoreCase(primary.alias, reference));
    const chainEquals = (chainA, chainB) =>
      !!chainA &&
      !!chainB &&
      chainA.length === chainB.length &&
      chainA.every((entry, index) => identifierEquals(entry.name, chainB[index].name));

    suggestColumns.tables.forEach(table => {
      if (aliasedPrimary) {
        table.windowTvf = !!aliasedPrimary.windowTvf || undefined;
      } else {
        const matching = primaries.filter(
          primary =>
            chainEquals(primary.identifierChain, table.identifierChain) &&
            (!table.alias || equalIgnoreCase(table.alias, primary.alias))
        );
        // A table that is both the input of a window TVF and a regular table primary is ambiguous without alias
        table.windowTvf =
          (matching.length && matching.every(primary => primary.windowTvf)) || undefined;
      }
      if (!table.windowTvf) {
        delete table.windowTvf;
      }
    });
  };

  const linkTablePrimaries = function () {
    if (!parser.yy.cursorFound || typeof parser.yy.latestTablePrimaries === 'undefined') {
      return;
    }

    const suggestColumnsToLink =
      parser.yy.result.suggestColumns && !parser.yy.result.suggestColumns.linked
        ? parser.yy.result.suggestColumns
        : undefined;
    const columnsReference =
      suggestColumnsToLink &&
      suggestColumnsToLink.identifierChain &&
      suggestColumnsToLink.identifierChain.length &&
      suggestColumnsToLink.identifierChain[0].name;

    SIMPLE_TABLE_REF_SUGGESTIONS.forEach(suggestionType => {
      if (
        typeof parser.yy.result[suggestionType] !== 'undefined' &&
        parser.yy.result[suggestionType].tablePrimaries &&
        !parser.yy.result[suggestionType].linked
      ) {
        parser.yy.result[suggestionType].tables = [];
        parser.yy.result[suggestionType].tablePrimaries.forEach(tablePrimary => {
          if (!tablePrimary.subQueryAlias) {
            parser.yy.result[suggestionType].tables.push(
              tablePrimary.alias
                ? {
                    identifierChain: tablePrimary.identifierChain.concat(),
                    alias: tablePrimary.alias
                  }
                : { identifierChain: tablePrimary.identifierChain.concat() }
            );
          }
        });
        delete parser.yy.result[suggestionType].tablePrimaries;
        parser.yy.result[suggestionType].linked = true;
      }
    });

    if (
      typeof parser.yy.result.suggestColumns !== 'undefined' &&
      !parser.yy.result.suggestColumns.linked
    ) {
      const tablePrimaries = filterTablePrimariesForOwner(
        parser.yy.latestTablePrimaries,
        parser.yy.result.suggestColumns.owner
      );
      if (!parser.yy.result.suggestColumns.tables) {
        parser.yy.result.suggestColumns.tables = [];
      }
      if (parser.yy.subQueries.length > 0) {
        parser.yy.result.subQueries = parser.yy.subQueries;
      }
      if (
        typeof parser.yy.result.suggestColumns.identifierChain === 'undefined' ||
        parser.yy.result.suggestColumns.identifierChain.length === 0
      ) {
        if (tablePrimaries.length > 1) {
          convertTablePrimariesToSuggestions(tablePrimaries);
        } else {
          if (
            tablePrimaries.length === 1 &&
            (tablePrimaries[0].alias || tablePrimaries[0].subQueryAlias)
          ) {
            convertTablePrimariesToSuggestions(tablePrimaries);
          }
          parser.expandIdentifierChain({
            wrapper: parser.yy.result.suggestColumns,
            anyOwner: false,
            isColumnWrapper: true
          });
        }
      } else {
        if (!tablePrimaries.length) {
          // Without a table it can only be a function in a database, e.g. "SELECT db.|"
          parser.yy.result.suggestDatabaseFunctions = {
            identifierChain: parser.yy.result.suggestColumns.identifierChain.concat()
          };
        }
        parser.expandIdentifierChain({
          wrapper: parser.yy.result.suggestColumns,
          anyOwner: false,
          isColumnWrapper: true
        });
      }
    }

    if (typeof parser.yy.result.colRef !== 'undefined' && !parser.yy.result.colRef.linked) {
      parser.expandIdentifierChain({ wrapper: parser.yy.result.colRef });

      const primaries = filterTablePrimariesForOwner(parser.yy.latestTablePrimaries);
      if (
        primaries.length === 0 ||
        (primaries.length > 1 && parser.yy.result.colRef.identifierChain.length === 1)
      ) {
        parser.yy.result.colRef.identifierChain = [];
      }
    }
    if (
      typeof parser.yy.result.suggestKeyValues !== 'undefined' &&
      !parser.yy.result.suggestKeyValues.linked
    ) {
      parser.expandIdentifierChain({ wrapper: parser.yy.result.suggestKeyValues });
    }

    if (suggestColumnsToLink) {
      markWindowTvfTables(suggestColumnsToLink, columnsReference);
    }
  };

  parser.addTablePrimary = function (ref) {
    if (typeof parser.yy.latestTablePrimaries === 'undefined') {
      parser.yy.latestTablePrimaries = [];
    }
    if (ref.identifierChain && ref.identifierChain.length > 2) {
      // A table in another catalog, there's no metadata for those. It's handled like a sub-query with unknown columns.
      const alias = ref.alias || ref.identifierChain[ref.identifierChain.length - 1].name;
      parser.yy.subQueries.push({ alias, columns: [] });
      ref = { subQueryAlias: alias, owner: ref.owner };
    }
    parser.yy.latestTablePrimaries.push(ref);
  };

  /**
   * Adds the table as a primary together with the alias. With column aliases, e.g. "FROM tbl AS t (a, b)", only those
   * columns are known, the table is therefore handled like a sub-query.
   *
   * @param {Object} table - the table primary
   * @param {Object} [tableAlias] - the result of OptionalTableAlias, { alias, location, [columns] }
   */
  parser.addTablePrimaryWithAlias = function (table, tableAlias) {
    if (tableAlias) {
      table.alias = tableAlias.alias;
      const isKnownTable = table.identifierChain.length < 3;
      if (tableAlias.columns) {
        parser.addFunctionTablePrimary(tableAlias);
        return;
      }
      if (isKnownTable) {
        parser.addTableAliasLocation(tableAlias.location, tableAlias.alias, table.identifierChain);
      } else {
        parser.addSubqueryAliasLocation(tableAlias.location, tableAlias.alias);
      }
    }
    parser.addTablePrimary(table);
  };

  /**
   * Adds the result of a table function or UNNEST as a table primary, the columns are only known if there are column
   * aliases.
   *
   * @param {Object} [tableAlias] - the result of OptionalTableAlias
   */
  parser.addFunctionTablePrimary = function (tableAlias) {
    if (tableAlias) {
      const subQuery = { alias: tableAlias.alias, columns: [] };
      parser.renameSubQueryColumns(subQuery, tableAlias.columns);
      parser.yy.subQueries.push(subQuery);
      parser.addTablePrimary({ subQueryAlias: tableAlias.alias });
      parser.addSubqueryAliasLocation(tableAlias.location, tableAlias.alias);
    }
  };

  parser.createFunctionTablePrimary = function (functionCall, tableAlias) {
    parser.addFunctionTablePrimary(tableAlias);
    return tableAlias
      ? { primary: { tableFunction: true } }
      : { primary: { tableFunction: true }, suggestKeywords: ['AS'] };
  };

  /**
   * @param {Object} data - the data argument of the window function, either a table primary or a sub-query
   * @param {Object} [tableAlias] - the result of OptionalTableAlias
   */
  parser.createWindowTablePrimary = function (data, tableAlias) {
    if (!data.identifierChain) {
      // The data is a sub-query
      if (tableAlias) {
        data.alias = tableAlias.alias;
        data.columns = (data.columns || []).concat(
          WINDOW_COLUMNS.map(alias => ({ alias, type: 'TIMESTAMP' }))
        );
        parser.renameSubQueryColumns(data, tableAlias.columns);
        parser.addTablePrimary({ subQueryAlias: tableAlias.alias });
        parser.addSubqueryAliasLocation(tableAlias.location, tableAlias.alias);
      }
    } else {
      data.windowTvf = true;
      if (tableAlias) {
        data.alias = tableAlias.alias;
        parser.addTableAliasLocation(tableAlias.location, tableAlias.alias, data.identifierChain);
      }
    }
    return tableAlias ? { primary: data } : { primary: data, suggestKeywords: ['AS'] };
  };

  parser.addTableFunctionLocation = function (name) {
    if (parser.yy.locations) {
      // addFunctionLocation expects a location that includes the parenthesis
      const location = Object.assign({}, name.location, {
        last_column: name.location.last_column + 1
      });
      parser.addFunctionLocation(location, name.chain[name.chain.length - 1].name);
    }
  };

  /**
   * Ends the query state that was started for the clauses of MATCH_RECOGNIZE and adds the result as a sub-query.
   *
   * @param {Object[]} clauses - the result of MatchRecognizeClause or MatchRecognizeClause_EDIT
   * @param {Object} [tableAlias] - the result of OptionalTableAlias
   */
  parser.createMatchRecognizePrimary = function (clauses, tableAlias) {
    const subQuery = { columns: [] };
    let pattern = '';
    clauses.forEach(clause => {
      (clause.columns || []).forEach(({ columnReference }) => {
        if (columnReference) {
          const column = { identifierChain: columnReference.concat() };
          parser.expandIdentifierChain({ wrapper: column });
          delete column.linked;
          subQuery.columns.push(column);
        }
      });
      (clause.measures || []).forEach(alias => subQuery.columns.push({ alias, type: 'T' }));
      pattern = clause.pattern || pattern;
    });

    const { suggestColumns } = parser.yy.result;
    const table = parser.yy.latestTablePrimaries[0];
    if (!suggestColumns || clauses.some(clause => clause.usesVariables)) {
      // The pattern variables can be used like table aliases, e.g. "DEFINE A AS A.price > 10"
      const chain = suggestColumns && suggestColumns.identifierChain;
      const variables = (pattern.replace(/^pattern/i, '').match(/[a-z_]\w*/gi) || []).filter(
        (variable, index, all) => !/^permute$/i.test(variable) && all.indexOf(variable) === index
      );
      if (chain && chain.length && !variables.length && chain[0].name !== table.alias) {
        // The pattern isn't known yet
        variables.push(chain[0].name);
      }
      variables.forEach(variable => {
        if (table.subQueryAlias) {
          const source = parser.yy.subQueries.find(({ alias }) => alias === table.subQueryAlias);
          parser.yy.subQueries.push(Object.assign({}, source, { alias: variable }));
          parser.addTablePrimary({ subQueryAlias: variable });
        } else {
          parser.addTablePrimary({
            identifierChain: table.identifierChain.concat(),
            alias: variable
          });
        }
      });
    }
    parser.popQueryState(subQuery);

    if (tableAlias) {
      subQuery.alias = tableAlias.alias;
      parser.renameSubQueryColumns(subQuery, tableAlias.columns);
      parser.addTablePrimary({ subQueryAlias: tableAlias.alias });
      parser.addSubqueryAliasLocation(tableAlias.location, tableAlias.alias);
      return { primary: subQuery };
    }
    return { primary: subQuery, suggestKeywords: ['AS'] };
  };

  // Suggests the clauses that can follow the given ones
  parser.suggestMatchRecognizeKeywords = function (clauses) {
    const names = clauses.map(({ name }) => name);
    const last = clauses[clauses.length - 1];
    const position = last ? MATCH_RECOGNIZE_CLAUSES.indexOf(last.name) : -1;
    let keywords = MATCH_RECOGNIZE_CLAUSES.slice(position + 1);
    if (names.indexOf('PATTERN (') === -1) {
      keywords = keywords.slice(0, keywords.indexOf('PATTERN (') + 1);
    }
    parser.suggestKeywords(
      parser
        .createWeightedKeywords((last && last.suggestKeywords) || [], 2)
        .concat(keywords)
        .concat(
          last && last.valueExpression
            ? parser.getValueExpressionKeywords(last.valueExpression).suggestKeywords
            : []
        )
    );
  };

  parser.suggestMaterializedTableKeywords = function (options, freshness, refreshMode) {
    const keywords = ['AS'];
    if (!refreshMode) {
      keywords.push('REFRESH_MODE');
      if (!freshness) {
        keywords.push('FRESHNESS');
        if (!options.with) {
          keywords.push('WITH');
          if (!options.partitioned) {
            keywords.push('PARTITIONED BY');
            if (!options.distributed) {
              keywords.push('DISTRIBUTED BY', 'DISTRIBUTED INTO');
              if (!options.comment) {
                keywords.push('COMMENT');
              }
            }
          }
        }
      }
    }
    parser.suggestKeywords(keywords);
  };

  // The columns of the TABLE arguments of table functions are only available inside of the argument list
  parser.removeFunctionTablePrimaries = function () {
    parser.yy.latestTablePrimaries = parser.yy.latestTablePrimaries.filter(
      primary => !primary.functionArgument
    );
  };

  // (TABLE tbl) is the same as (SELECT * FROM tbl)
  parser.createTableSubQuery = function (table) {
    const subQuery = {
      columns:
        table.identifierChain.length < 3
          ? [
              {
                tables: [{ identifierChain: table.identifierChain }],
                identifierChain: [{ asterisk: true }]
              }
            ]
          : []
    };
    parser.yy.subQueries.push(subQuery);
    return subQuery;
  };

  /**
   * Applies column aliases to a sub-query, e.g. "(SELECT a, b FROM tbl) AS t (c, d)"
   *
   * @param {Object} subQuery
   * @param {string[]} [names]
   */
  parser.renameSubQueryColumns = function (subQuery, names) {
    if (!subQuery || !names) {
      return;
    }
    const columns = subQuery.columns || [];
    const hasAsterisk = columns.some(
      column => column.identifierChain && column.identifierChain[0].asterisk
    );
    subQuery.columns = names.map((name, index) =>
      hasAsterisk || !columns[index]
        ? { alias: name, type: 'T' }
        : Object.assign({}, columns[index], { alias: name })
    );
  };

  // Adds to the current keyword suggestions instead of replacing them
  parser.addKeywordSuggestions = function (keywords) {
    parser.suggestKeywords((parser.yy.result.suggestKeywords || []).concat(keywords));
  };

  parser.suggestGroupingKeywords = function () {
    parser.addKeywordSuggestions(['CUBE', 'GROUPING SETS', 'ROLLUP']);
  };

  parser.getExtractUnitKeywords = function () {
    return [
      'CENTURY',
      'DAY',
      'DECADE',
      'DOW',
      'DOY',
      'EPOCH',
      'HOUR',
      'MILLENNIUM',
      'MINUTE',
      'MONTH',
      'QUARTER',
      'SECOND',
      'WEEK',
      'YEAR'
    ];
  };

  /**
   * Adds the keywords that can follow a function call to the keywords of the expression.
   *
   * @param {Object} expression
   * @param {Object} suffix - the result of OptionalFunctionSuffix
   * @param {boolean} [isAggregate] - true for aggregate and window functions, for other functions only OVER is suggested
   */
  parser.addFunctionSuffixKeywords = function (expression, suffix, isAggregate) {
    if (!suffix || suffix.over) {
      return;
    }
    const keywords = [{ value: 'OVER', weight: 2 }];
    if (isAggregate && !suffix.filter) {
      keywords.push('FILTER (WHERE');
    }
    expression.suggestKeywords = (expression.suggestKeywords || []).concat(keywords);
  };

  /**
   * @param {string} functionName
   * @param {Object} argumentsEdit - the result of ArbitraryFunctionRightPart_EDIT
   * @param {string[]} [keywords] - keywords that can follow an argument
   * @param {string[]} [firstKeywords] - keywords that can be before the first argument
   */
  parser.suggestForSpecialFunction = function (
    functionName,
    argumentsEdit,
    keywords,
    firstKeywords
  ) {
    if (argumentsEdit.afterArguments) {
      if (keywords) {
        parser.addKeywordSuggestions(keywords);
      }
    } else if (argumentsEdit.activePosition) {
      parser.applyArgumentTypesToSuggestions(functionName, argumentsEdit.activePosition);
      if (
        firstKeywords &&
        argumentsEdit.activePosition === 1 &&
        argumentsEdit.expressions.length === 1 &&
        argumentsEdit.expressions[0].expression.text === ''
      ) {
        parser.addKeywordSuggestions(firstKeywords);
      }
    }
  };

  // The values of ANY, SOME and ALL, e.g. "a = ANY (|"
  parser.suggestQuantifiedValues = function (expression, operator, values) {
    if (values.inValueEdit) {
      parser.valueExpressionSuggest(expression, operator);
      parser.applyTypeToSuggestions(expression);
    }
    if (values.cursorAtStart) {
      parser.suggestKeywords(['SELECT']);
    }
  };

  parser.suggestFileFormats = function () {
    parser.suggestKeywords([
      'AVRO',
      'KUDU',
      'ORC',
      'PARQUET',
      'RCFILE',
      'SEQUENCEFILE',
      'TEXTFILE'
    ]);
  };

  parser.getKeywordsForOptionalsLR = function (optionals, keywords, override) {
    let result = [];

    for (let i = 0; i < optionals.length; i++) {
      if (!optionals[i] && (typeof override === 'undefined' || override[i])) {
        if (keywords[i] instanceof Array) {
          result = result.concat(keywords[i]);
        } else {
          result.push(keywords[i]);
        }
      } else if (optionals[i]) {
        break;
      }
    }
    return result;
  };

  parser.suggestDdlAndDmlKeywords = function (extraKeywords) {
    let keywords = [
      'ALTER',
      'ANALYZE TABLE',
      'CALL',
      'COMPILE PLAN',
      'CREATE',
      'DELETE FROM',
      'DESC',
      'DESCRIBE',
      'DROP',
      'EXECUTE',
      'EXPLAIN',
      'INSERT',
      'REPLACE TABLE',
      'RESET',
      'SELECT',
      'SET',
      'SHOW',
      'STOP JOB',
      'TRUNCATE',
      'UPDATE',
      'USE',
      'VALUES',
      'WITH'
    ];

    if (extraKeywords) {
      keywords = keywords.concat(extraKeywords);
    }

    parser.suggestKeywords(keywords);
  };

  parser.checkForSelectListKeywords = function (selectList) {
    if (selectList.length === 0) {
      return;
    }
    const last = selectList[selectList.length - 1];
    if (!last || !last.valueExpression) {
      return;
    }
    const valueExpressionKeywords = parser.getValueExpressionKeywords(last.valueExpression);
    let keywords = [];
    if (last.suggestKeywords) {
      keywords = keywords.concat(last.suggestKeywords);
    }
    if (valueExpressionKeywords.suggestKeywords) {
      keywords = keywords.concat(valueExpressionKeywords.suggestKeywords);
    }
    if (valueExpressionKeywords.suggestColRefKeywords) {
      parser.suggestColRefKeywords(valueExpressionKeywords.suggestColRefKeywords);
      parser.addColRefIfExists(last.valueExpression);
    }
    if (!last.alias) {
      keywords.push('AS');
    }
    if (keywords.length > 0) {
      parser.suggestKeywords(keywords);
    }
  };

  parser.checkForKeywords = function (expression) {
    if (expression) {
      if (expression.suggestKeywords && expression.suggestKeywords.length > 0) {
        parser.suggestKeywords(expression.suggestKeywords);
      }
      if (expression.suggestColRefKeywords) {
        parser.suggestColRefKeywords(expression.suggestColRefKeywords);
        parser.addColRefIfExists(expression);
      }
    }
  };

  parser.createWeightedKeywords = function (keywords, weight) {
    const result = [];
    keywords.forEach(keyword => {
      if (typeof keyword.weight !== 'undefined') {
        keyword.weight = weight + keyword.weight / 10;
        result.push(keyword);
      } else {
        result.push({ value: keyword, weight: weight });
      }
    });
    return result;
  };

  parser.suggestKeywords = function (keywords) {
    const weightedKeywords = [];
    if (keywords.length === 0) {
      return;
    }
    keywords.forEach(keyword => {
      if (typeof keyword.weight !== 'undefined') {
        weightedKeywords.push(keyword);
      } else {
        weightedKeywords.push({ value: keyword, weight: -1 });
      }
    });
    weightedKeywords.sort((a, b) => {
      if (a.weight !== b.weight) {
        return b.weight - a.weight;
      }
      return a.value.localeCompare(b.value);
    });
    parser.yy.result.suggestKeywords = weightedKeywords;
  };

  parser.suggestColRefKeywords = function (colRefKeywords) {
    parser.yy.result.suggestColRefKeywords = colRefKeywords;
  };

  parser.suggestTablesOrColumns = function (identifier) {
    if (typeof parser.yy.latestTablePrimaries == 'undefined') {
      parser.suggestTables({ identifierChain: [{ name: identifier }] });
      return;
    }
    const tableRef = parser.yy.latestTablePrimaries.filter(tablePrimary => {
      return equalIgnoreCase(tablePrimary.alias, identifier);
    });
    if (tableRef.length > 0) {
      parser.suggestColumns({ identifierChain: [{ name: identifier }] });
    } else {
      parser.suggestTables({ identifierChain: [{ name: identifier }] });
    }
  };

  parser.suggestFunctions = function (details) {
    parser.yy.result.suggestFunctions = details || {};
  };

  parser.suggestAggregateFunctions = function () {
    const primaries = [];
    const aliases = {};
    parser.yy.latestTablePrimaries.forEach(primary => {
      if (typeof primary.alias !== 'undefined') {
        aliases[primary.alias] = true;
      }
      // Drop if the first one refers to a table alias (...FROM tbl t, t.map tm ...)
      if (
        typeof primary.identifierChain !== 'undefined' &&
        !aliases[primary.identifierChain[0].name] &&
        typeof primary.owner === 'undefined'
      ) {
        primaries.push(primary);
      }
    });
    parser.yy.result.suggestAggregateFunctions = { tablePrimaries: primaries };
  };

  parser.suggestAnalyticFunctions = function () {
    parser.yy.result.suggestAnalyticFunctions = true;
  };

  parser.suggestSetOptions = function () {
    parser.yy.result.suggestSetOptions = true;
  };

  parser.suggestIdentifiers = function (identifiers) {
    parser.yy.result.suggestIdentifiers = identifiers;
  };

  parser.suggestColumns = function (details) {
    if (typeof details === 'undefined') {
      details = { identifierChain: [] };
    } else if (typeof details.identifierChain === 'undefined') {
      details.identifierChain = [];
    }
    parser.yy.result.suggestColumns = details;
  };

  parser.suggestGroupBys = function (details) {
    parser.yy.result.suggestGroupBys = details || {};
  };

  parser.suggestOrderBys = function (details) {
    parser.yy.result.suggestOrderBys = details || {};
  };

  parser.suggestFilters = function (details) {
    parser.yy.result.suggestFilters = details || {};
  };

  parser.suggestKeyValues = function (details) {
    parser.yy.result.suggestKeyValues = details || {};
  };

  parser.suggestTables = function (details) {
    parser.yy.result.suggestTables = details || {};
  };

  parser.firstDefined = function () {
    for (let i = 0; i + 1 < arguments.length; i += 2) {
      if (arguments[i]) {
        return arguments[i + 1];
      }
    }
  };

  parser.addColRefToVariableIfExists = function (left, right) {
    if (
      left &&
      left.columnReference &&
      left.columnReference.length &&
      right &&
      right.columnReference &&
      right.columnReference.length &&
      parser.yy.locations.length > 1
    ) {
      const addColRefToVariableLocation = function (variableValue, colRef) {
        // See if colref is actually an alias
        if (colRef.length === 1 && colRef[0].name) {
          parser.yy.locations.some(location => {
            if (location.type === 'column' && location.alias === colRef[0].name) {
              colRef = location.identifierChain;
              return true;
            }
          });
        }

        for (let i = parser.yy.locations.length - 1; i > 0; i--) {
          const location = parser.yy.locations[i];
          if (location.type === 'variable' && location.value === variableValue) {
            location.colRef = { identifierChain: colRef };
            break;
          }
        }
      };

      if (/\${[^}]*}/.test(left.columnReference[0].name)) {
        // left is variable
        addColRefToVariableLocation(left.columnReference[0].name, right.columnReference);
      } else if (/\${[^}]*}/.test(right.columnReference[0].name)) {
        // right is variable
        addColRefToVariableLocation(right.columnReference[0].name, left.columnReference);
      }
    }
  };

  parser.suggestDatabases = function (details) {
    parser.yy.result.suggestDatabases = details || {};
  };

  parser.suggestHdfs = function (details) {
    parser.yy.result.suggestHdfs = details || {};
  };

  parser.suggestValues = function (details) {
    parser.yy.result.suggestValues = details || {};
  };

  parser.determineCase = function (text) {
    if (!parser.yy.caseDetermined) {
      parser.yy.lowerCase = text.toLowerCase() === text;
      parser.yy.caseDetermined = true;
    }
  };

  parser.handleQuotedValueWithCursor = function (lexer, yytext, yylloc, quoteChar) {
    if (yytext.indexOf('\u2020') !== -1 || yytext.indexOf('\u2021') !== -1) {
      parser.yy.partialCursor = yytext.indexOf('\u2021') !== -1;
      const cursorIndex = parser.yy.partialCursor
        ? yytext.indexOf('\u2021')
        : yytext.indexOf('\u2020');
      parser.yy.cursorFound = {
        first_line: yylloc.first_line,
        last_line: yylloc.last_line,
        first_column: yylloc.first_column + cursorIndex,
        last_column: yylloc.first_column + cursorIndex + 1
      };
      const remainder = yytext.substring(cursorIndex + 1);
      const remainingQuotes = (lexer.upcomingInput().match(new RegExp(quoteChar, 'g')) || [])
        .length;
      if (remainingQuotes > 0 && (remainingQuotes & 1) !== 0) {
        parser.yy.missingEndQuote = false;
        lexer.input();
      } else {
        parser.yy.missingEndQuote = true;
        lexer.unput(remainder);
      }
      lexer.popState();
      return true;
    }
    return false;
  };

  let lexerModified = false;

  /**
   * Main parser function
   */
  parser.parseSql = function (beforeCursor, afterCursor, debug) {
    // Jison counts CRLF as two lines in the locations
    beforeCursor = beforeCursor.replace(/\r\n|\n\r/gm, '\n');
    afterCursor = afterCursor.replace(/\r\n|\n\r/gm, '\n');
    parser.yy.result = { locations: [] };
    parser.yy.lowerCase = false;
    parser.yy.locations = [];
    parser.yy.definitions = [];
    parser.yy.allLocations = [];
    parser.yy.subQueries = [];
    parser.yy.errors = [];
    parser.yy.selectListAliases = [];
    parser.yy.activeDialect = 'generic';

    parser.yy.locationsStack = [];
    parser.yy.primariesStack = [];
    parser.yy.subQueriesStack = [];
    parser.yy.resultStack = [];
    parser.yy.selectListAliasesStack = [];

    delete parser.yy.caseDetermined;
    delete parser.yy.cursorFound;
    delete parser.yy.partialCursor;

    // Fix for parser bug when switching lexer states
    if (!lexerModified) {
      const originalSetInput = parser.lexer.setInput;
      parser.lexer.setInput = function (input, yy) {
        return originalSetInput.bind(parser.lexer)(input, yy);
      };
      lexerModified = true;
    }

    parser.prepareNewStatement();

    const REASONABLE_SURROUNDING_LENGTH = 150000; // About 3000 lines before and after

    if (beforeCursor.length > REASONABLE_SURROUNDING_LENGTH) {
      if (beforeCursor.length - beforeCursor.lastIndexOf(';') > REASONABLE_SURROUNDING_LENGTH) {
        // Bail out if the last complete statement is more than 150000 chars before
        return {};
      }
      // Cut it at the first statement found within 150000 chars before
      const lastReasonableChunk = beforeCursor.substring(
        beforeCursor.length - REASONABLE_SURROUNDING_LENGTH
      );
      beforeCursor = lastReasonableChunk.substring(lastReasonableChunk.indexOf(';') + 1);
    }

    if (afterCursor.length > REASONABLE_SURROUNDING_LENGTH) {
      if (afterCursor.length - afterCursor.indexOf(';') > REASONABLE_SURROUNDING_LENGTH) {
        // No need to bail out for what's comes after, we can still get keyword completion
        afterCursor = '';
      } else {
        // Cut it at the last statement found within 150000 chars after
        const firstReasonableChunk = afterCursor.substring(0, REASONABLE_SURROUNDING_LENGTH);
        afterCursor = firstReasonableChunk.substring(0, firstReasonableChunk.lastIndexOf(';'));
      }
    }

    parser.yy.partialLengths = parser.identifyPartials(beforeCursor, afterCursor);

    if (parser.yy.partialLengths.left > 0) {
      beforeCursor = beforeCursor.substring(0, beforeCursor.length - parser.yy.partialLengths.left);
    }

    if (parser.yy.partialLengths.right > 0) {
      afterCursor = afterCursor.substring(parser.yy.partialLengths.right);
    }

    let result;
    try {
      // Add |CURSOR| or |PARTIAL_CURSOR| to represent the different cursor states in the lexer
      result = parser.parse(
        beforeCursor +
          (beforeCursor.length === 0 || /[\s(]$/.test(beforeCursor) ? ' \u2020 ' : '\u2021') +
          afterCursor
      );
    } catch (err) {
      // On any error try to at least return any existing result
      if (typeof parser.yy.result === 'undefined') {
        throw err;
      }
      if (debug) {
        console.warn(err);
        console.warn(err.stack);
      }
      result = parser.yy.result;
    }
    if (parser.yy.errors.length > 0) {
      parser.yy.result.errors = parser.yy.errors;
      if (debug) {
        console.warn(parser.yy.errors);
      }
    }
    try {
      suggestSystemTimeForJoin();
      linkTablePrimaries();
      parser.commitLocations();
      // Clean up and prioritize
      adjustForPartialBackticks(parser);
      prioritizeSuggestions();
    } catch (err) {
      if (debug) {
        console.warn(err);
        console.warn(err.stack);
      }
    }

    parser.yy.allLocations.sort((a, b) => {
      if (a.location.first_line !== b.location.first_line) {
        return a.location.first_line - b.location.first_line;
      }
      if (a.location.first_column !== b.location.first_column) {
        return a.location.first_column - b.location.first_column;
      }
      if (a.location.last_column !== b.location.last_column) {
        return b.location.last_column - a.location.last_column;
      }
      return b.type.localeCompare(a.type);
    });
    parser.yy.result.locations = parser.yy.allLocations;
    parser.yy.result.definitions = parser.yy.definitions;

    parser.yy.result.locations.forEach(location => {
      delete location.linked;
    });
    if (typeof parser.yy.result.suggestColumns !== 'undefined') {
      delete parser.yy.result.suggestColumns.linked;
    }

    SIMPLE_TABLE_REF_SUGGESTIONS.forEach(suggestionType => {
      if (typeof parser.yy.result[suggestionType] !== 'undefined') {
        delete parser.yy.result[suggestionType].linked;
      }
    });

    if (typeof parser.yy.result.colRef !== 'undefined') {
      delete parser.yy.result.colRef.linked;
    }
    if (typeof parser.yy.result.suggestKeyValues !== 'undefined') {
      delete parser.yy.result.suggestKeyValues.linked;
    }

    if (typeof result.error !== 'undefined' && typeof result.error.expected !== 'undefined') {
      // Remove the cursor from expected tokens
      result.error.expected = result.error.expected.filter(token => token.indexOf('CURSOR') === -1);
    }

    if (typeof result.error !== 'undefined' && result.error.recoverable) {
      delete result.error;
    }

    // Adjust all the statement locations to include white space surrounding them
    let lastStatementLocation = null;
    result.locations.forEach(location => {
      if (location.type === 'statement') {
        if (lastStatementLocation === null) {
          location.location.first_line = 1;
          location.location.first_column = 1;
        } else {
          location.location.first_line = lastStatementLocation.location.last_line;
          location.location.first_column = lastStatementLocation.location.last_column + 1;
        }
        lastStatementLocation = location;
      }
    });

    return result;
  };
};

export default {
  initSqlParser: initSqlParser,
  initSyntaxParser: initSyntaxParser
};
