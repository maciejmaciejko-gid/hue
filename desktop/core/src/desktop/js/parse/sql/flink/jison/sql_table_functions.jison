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

// Table functions of Flink 2.2: user-defined table functions, process table functions (PTF), ML_PREDICT and VECTOR_SEARCH
//
//   FROM table_function(argument [, ...]) [[AS] alias [(column [, ...])]]
//   FROM TABLE(table_function(...)), FROM t, LATERAL TABLE(table_function(...)), FROM t, LATERAL (SELECT ...)
//
// Arguments are values, tables (TABLE t [PARTITION BY key] [ORDER BY time_col]), models (MODEL m) or descriptors
// (DESCRIPTOR(a, b)) and can be named, e.g. f(input => TABLE t PARTITION BY id, uid => 'a').
//
// The columns of the result are only known if the alias has column aliases. See sql_window_tvf.jison for TUMBLE, HOP,
// CUMULATE and SESSION.

TablePrimary
 : TableFunctionCall OptionalTableAlias
   {
     $$ = parser.createFunctionTablePrimary($1, $2);
   }
 | 'TABLE' '(' TableFunctionCall ')' OptionalTableAlias
   {
     $$ = parser.createFunctionTablePrimary($3, $5);
   }
 | 'LATERAL' 'TABLE' '(' TableFunctionCall ')' OptionalTableAlias
   {
     parser.yy.correlatedSubQuery = false;
     $$ = parser.createFunctionTablePrimary($4, $6);
   }
 | 'LATERAL' SubQueryInParentheses OptionalTableAlias
   {
     parser.yy.correlatedSubQuery = false;
     $$ = { primary: $2 };
     if ($3) {
       $2.alias = $3.alias;
       parser.renameSubQueryColumns($2, $3.columns);
       parser.addTablePrimary({ subQueryAlias: $3.alias });
       parser.addSubqueryAliasLocation($3.location, $3.alias);
     } else {
       $$.suggestKeywords = ['AS'];
     }
   }
 ;

TablePrimary_EDIT
 : TableFunctionCall_EDIT OptionalTableAlias
 | 'TABLE' '(' AnyCursor RightParenthesisOrError OptionalTableAlias
   {
     parser.suggestFunctions();
     parser.suggestKeywords(['CUMULATE', 'HOP', 'ML_PREDICT', 'SESSION', 'TUMBLE', 'VECTOR_SEARCH']);
   }
 | 'TABLE' '(' TableFunctionCall_EDIT RightParenthesisOrError OptionalTableAlias
 | 'LATERAL' 'CURSOR'
   {
     parser.suggestKeywords(['(SELECT', 'TABLE']);
   }
 | 'LATERAL' 'TABLE' '(' AnyCursor RightParenthesisOrError OptionalTableAlias
   {
     parser.suggestFunctions();
     parser.suggestKeywords(['VECTOR_SEARCH']);
   }
 | 'LATERAL' 'TABLE' '(' TableFunctionCall_EDIT RightParenthesisOrError OptionalTableAlias
 | 'LATERAL' SubQueryInParentheses_EDIT OptionalTableAlias
 | 'LATERAL' '(' AnyCursor RightParenthesisOrError OptionalTableAlias
   {
     parser.suggestKeywords(['SELECT']);
   }
 ;

// Joins in parentheses, e.g. FROM a LEFT JOIN (b JOIN c ON b.id = c.id) ON a.id = b.id
TablePrimary
 : '(' JoinedTable ')'  -> { primary: {} }
 ;

TablePrimary_EDIT
 : '(' JoinedTable_EDIT ')'
 | '(' JoinedTable 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords((($2 && $2.suggestKeywords) || []).concat(['JOIN']));
   }
 ;

// (TABLE t), without a query state as it has no expressions
SubQueryInParentheses
 : '(' 'TABLE' SchemaQualifiedTableIdentifier ')'
   {
     $$ = parser.createTableSubQuery($3);
   }
 ;

TableFunctionCall
 : TableFunctionStart ')'
   {
     parser.addTableFunctionLocation($1);
   }
 | TableFunctionStart TableFunctionArgumentList ')'
   {
     parser.addTableFunctionLocation($1);
     parser.removeFunctionTablePrimaries();
   }
 ;

TableFunctionCall_EDIT
 : TableFunctionStart AnyCursor RightParenthesisOrError
   {
     parser.addTableFunctionLocation($1);
     parser.valueExpressionSuggest();
     parser.addKeywordSuggestions(['MODEL', 'TABLE']);
   }
 | TableFunctionStart TableFunctionArgumentList_EDIT RightParenthesisOrError
   {
     parser.addTableFunctionLocation($1);
   }
 ;

// Doesn't include non-reserved keywords as that would be ambiguous with the window functions
TableFunctionStart
 : 'REGULAR_IDENTIFIER' '('                                     -> { chain: [{ name: $1 }], location: @1 }
 | 'BACKTICK' 'VALUE' 'BACKTICK' '('                            -> { chain: [{ name: $2 }], location: @2 }
 | RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier '('
   {
     $$ = { chain: [{ name: $1 }, { name: $3 }], location: @3 };
   }
 | RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier '('
   {
     $$ = { chain: [{ name: $1 }, { name: $3 }, { name: $5 }], location: @5 };
   }
 ;

TableFunctionArgumentList
 : TableFunctionArgument
 | TableFunctionArgumentList ',' TableFunctionArgument
 ;

TableFunctionArgumentList_EDIT
 : TableFunctionArgument_EDIT
 | TableFunctionArgumentList ',' TableFunctionArgument_EDIT
 | TableFunctionArgument_EDIT ',' TableFunctionArgumentList
 | TableFunctionArgumentList ',' TableFunctionArgument_EDIT ',' TableFunctionArgumentList
 | TableFunctionArgumentList ',' AnyCursor
   {
     parser.valueExpressionSuggest();
     parser.addKeywordSuggestions(['DESCRIPTOR', 'MODEL', 'TABLE']);
   }
 | TableFunctionArgumentList ',' AnyCursor ',' TableFunctionArgumentList
   {
     parser.valueExpressionSuggest();
     parser.addKeywordSuggestions(['DESCRIPTOR', 'MODEL', 'TABLE']);
   }
 ;

TableFunctionArgument
 : UdfArgument
 | TableOrModelArgument
 | NamedArgument TableOrModelArgument
 ;

TableFunctionArgument_EDIT
 : UdfArgument_EDIT
   {
     if ($1.named) {
       parser.addKeywordSuggestions(['DESCRIPTOR', 'MODEL', 'TABLE']);
     }
   }
 | TableOrModelArgument_EDIT
 | NamedArgument TableOrModelArgument_EDIT
 ;

TableOrModelArgument
 : 'TABLE' SchemaQualifiedTableIdentifier OptionalTableArgumentPartitionBy OptionalTableArgumentOrderBy
   {
     $2.functionArgument = true;
     parser.addTablePrimary($2);
   }
 | SubQueryInParentheses TableArgumentPartitionBy OptionalTableArgumentOrderBy
 | 'MODEL' SchemaQualifiedObjectName
 ;

TableOrModelArgument_EDIT
 : 'TABLE' 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | 'TABLE' SchemaQualifiedTableIdentifier_EDIT
 | 'TABLE' SchemaQualifiedTableIdentifier OptionalTableArgumentPartitionBy OptionalTableArgumentOrderBy 'CURSOR'
   {
     parser.addTablePrimary($2);
     if (!$4) {
       parser.suggestKeywords($3 ? ['ORDER BY'] : ['ORDER BY', 'PARTITION BY']);
     }
   }
 | 'TABLE' SchemaQualifiedTableIdentifier TableArgumentPartitionBy_EDIT
   {
     parser.addTablePrimary($2);
   }
 | 'TABLE' SchemaQualifiedTableIdentifier OptionalTableArgumentPartitionBy TableArgumentOrderBy_EDIT
   {
     parser.addTablePrimary($2);
   }
 ;

OptionalTableArgumentPartitionBy
 :
 | TableArgumentPartitionBy  -> true
 ;

// Multiple columns have to be in parentheses, the comma would be ambiguous otherwise
TableArgumentPartitionBy
 : 'PARTITION' 'BY' ValueExpression
 ;

TableArgumentPartitionBy_EDIT
 : 'PARTITION' 'CURSOR'
   {
     parser.suggestKeywords(['BY']);
   }
 | 'PARTITION' 'BY' AnyCursor
   {
     parser.suggestColumns();
   }
 | 'PARTITION' 'BY' ValueExpression_EDIT
 ;

OptionalTableArgumentOrderBy
 :
 | 'ORDER' 'BY' OrderByIdentifier  -> true
 ;

TableArgumentOrderBy_EDIT
 : 'ORDER' 'CURSOR'
   {
     parser.suggestKeywords(['BY']);
   }
 | 'ORDER' 'BY' AnyCursor
   {
     parser.suggestColumns();
   }
 | 'ORDER' 'BY' ValueExpression_EDIT OptionalAscOrDesc
 ;
