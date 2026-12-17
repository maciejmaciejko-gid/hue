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

// Pattern recognition of Flink 2.2
//
//   FROM table_name [[AS] alias] MATCH_RECOGNIZE (
//     [PARTITION BY column [, ...]] [ORDER BY column [, ...]] [MEASURES expression AS name [, ...]]
//     [{ ONE ROW | ALL ROWS } PER MATCH] [AFTER MATCH SKIP { PAST LAST ROW | TO ... }]
//     PATTERN (...) [WITHIN interval] [SUBSET name = (variable [, ...]) [, ...]] DEFINE variable AS condition [, ...]
//   ) [[AS] alias [(column [, ...])]]
//
// PATTERN (...), AFTER MATCH SKIP ... and { ONE ROW | ALL ROWS } PER MATCH are single tokens.
//
// The clauses have their own query state with the table as the only table primary, the pattern variables are aliases of
// it. The result is a sub-query with the partition columns and the measures. The order of the clauses is only defined in
// the syntax parser, see sql_strict_identifiers.jison and sql_lenient_identifiers.jison for MatchRecognizeClauses.

TablePrimary
 : MatchRecognizeStart MatchRecognizeClauses ')' OptionalTableAlias
   {
     $$ = parser.createMatchRecognizePrimary($2, $4);
   }
 ;

TablePrimary_EDIT
 : MatchRecognizeStart MatchRecognizeClauses_EDIT RightParenthesisOrError OptionalTableAlias
   {
     parser.createMatchRecognizePrimary($2, $4);
   }
 ;

MatchRecognizeStart
 : TableOrQueryName OptionalTableAlias 'MATCH_RECOGNIZE' '('
   {
     parser.pushQueryState();
     parser.addTablePrimaryWithAlias($1, $2);
   }
 ;

MatchRecognizeClause
 : 'PARTITION' 'BY' MatchPartitionList     -> { name: 'PARTITION BY', columns: $3 }
 | OrderByClause                           -> { name: 'ORDER BY', suggestKeywords: $1.suggestKeywords }
 | 'MEASURES' MeasureList                  -> { name: 'MEASURES', measures: $2 }
 | 'ROWS_PER_MATCH'                        -> { name: 'ONE ROW PER MATCH' }
 | 'AFTER_MATCH'                           -> { name: 'AFTER MATCH SKIP' }
 | 'MATCH_PATTERN'                         -> { name: 'PATTERN (', pattern: $1 }
 | 'MATCH_WITHIN' IntervalLiteral             -> { name: 'WITHIN INTERVAL' }
 | 'SUBSET' PatternSubsetList              -> { name: 'SUBSET' }
 | 'DEFINE' PatternVariableDefinitionList  -> { name: 'DEFINE', valueExpression: $2 }
 ;

MatchRecognizeClause_EDIT
 : MatchPartitionBy_EDIT                        -> { name: 'PARTITION BY' }
 | OrderByClause_EDIT                           -> { name: 'ORDER BY' }
 | 'MEASURES' MeasureList_EDIT                  -> { name: 'MEASURES', usesVariables: true }
 | 'MATCH_WITHIN' IntervalLiteral_EDIT                -> { name: 'WITHIN INTERVAL' }
 | 'DEFINE' PatternVariableDefinitionList_EDIT  -> { name: 'DEFINE', usesVariables: true }
 ;

MatchPartitionList
 : ValueExpression                         -> [ $1 ]
 | MatchPartitionList ',' ValueExpression  -> $1.concat([ $3 ])
 ;

MatchPartitionBy_EDIT
 : 'PARTITION' 'CURSOR'
   {
     parser.suggestKeywords(['BY']);
   }
 | 'PARTITION' 'BY' 'CURSOR'
   {
     parser.suggestColumns();
   }
 | 'PARTITION' 'BY' MatchPartitionList ',' 'CURSOR'
   {
     parser.suggestColumns();
   }
 | 'PARTITION' 'BY' ValueExpression_EDIT
 | 'PARTITION' 'BY' MatchPartitionList ',' ValueExpression_EDIT
 ;

MeasureList
 : Measure                  -> [ $1 ]
 | MeasureList ',' Measure  -> $1.concat([ $3 ])
 ;

MeasureList_EDIT
 : Measure_EDIT
 | Measure_EDIT ',' MeasureList
 | MeasureList ',' Measure_EDIT
 | MeasureList ',' Measure_EDIT ',' MeasureList
 ;

// [FINAL | RUNNING] expression AS name
Measure
 : ValueExpression 'AS' RegularOrBacktickedIdentifier                    -> $3
 | 'MATCH_SEMANTICS' ValueExpression 'AS' RegularOrBacktickedIdentifier  -> $4
 ;

Measure_EDIT
 : 'CURSOR'
   {
     parser.valueExpressionSuggest();
   }
 | ValueExpression_EDIT
 | ValueExpression_EDIT 'AS' RegularOrBacktickedIdentifier
 | 'MATCH_SEMANTICS' ValueExpression_EDIT
 | 'MATCH_SEMANTICS' ValueExpression_EDIT 'AS' RegularOrBacktickedIdentifier
 | ValueExpression 'CURSOR'
   {
     parser.suggestValueExpressionKeywords($1, [{ value: 'AS', weight: 2 }]);
   }
 | 'MATCH_SEMANTICS' ValueExpression 'CURSOR'
   {
     parser.suggestValueExpressionKeywords($2, [{ value: 'AS', weight: 2 }]);
   }
 | 'CURSOR' 'AS' RegularOrBacktickedIdentifier
   {
     parser.valueExpressionSuggest();
   }
 ;

// SUBSET s = (a, b), t = (b, c)
PatternSubsetList
 : PatternSubset
 | PatternSubsetList ',' PatternSubset
 ;

PatternSubset
 : RegularOrBacktickedIdentifier '=' '(' ColumnAliasNames ')'
 ;

ColumnAliasNames
 : RegularOrBacktickedIdentifier
 | ColumnAliasNames ',' RegularOrBacktickedIdentifier
 ;

PatternVariableDefinitionList
 : PatternVariableDefinition
 | PatternVariableDefinitionList ',' PatternVariableDefinition  -> $3
 ;

PatternVariableDefinitionList_EDIT
 : PatternVariableDefinition_EDIT
 | PatternVariableDefinition_EDIT ',' PatternVariableDefinitionList
 | PatternVariableDefinitionList ',' PatternVariableDefinition_EDIT
 | PatternVariableDefinitionList ',' PatternVariableDefinition_EDIT ',' PatternVariableDefinitionList
 ;

PatternVariableDefinition
 : RegularOrBacktickedIdentifier 'AS' ValueExpression  -> $3
 ;

PatternVariableDefinition_EDIT
 : RegularOrBacktickedIdentifier 'CURSOR'
   {
     parser.suggestKeywords(['AS']);
   }
 | RegularOrBacktickedIdentifier 'AS' 'CURSOR'
   {
     parser.valueExpressionSuggest();
   }
 | RegularOrBacktickedIdentifier 'AS' ValueExpression_EDIT
 ;
