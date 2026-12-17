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

// Based on generic/jison/select/having_clause.jison with the clauses that follow HAVING:
//
//   [HAVING condition] [WINDOW name AS (window) [, ...]] [QUALIFY condition]
//
// They are one nonterminal to keep the number of select conditions of the generic grammar.

OptionalHavingClause
 :
 | HavingClause
 ;

HavingClause
 : 'HAVING' ValueExpression                           -> { suggestKeywords: ['WINDOW', 'QUALIFY'] }
 | 'HAVING' ValueExpression WindowClause              -> { suggestKeywords: ['QUALIFY'] }
 | 'HAVING' ValueExpression QualifyClause             -> {}
 | 'HAVING' ValueExpression WindowClause QualifyClause  -> {}
 | WindowClause                                       -> { suggestKeywords: ['QUALIFY'] }
 | WindowClause QualifyClause                         -> {}
 | QualifyClause                                      -> {}
 ;

HavingClause_EDIT
 : 'HAVING' 'CURSOR'
   {
     parser.valueExpressionSuggest();
     parser.suggestAggregateFunctions();
     parser.suggestSelectListAliases(true);
   }
 | 'HAVING' ValueExpression_EDIT
   {
     parser.suggestAggregateFunctions();
     parser.suggestSelectListAliases(true);
   }
 | 'HAVING' ValueExpression WindowClause_EDIT
 | 'HAVING' ValueExpression QualifyClause_EDIT
 | 'HAVING' ValueExpression WindowClause QualifyClause_EDIT
 | WindowClause_EDIT
 | WindowClause QualifyClause_EDIT
 | QualifyClause_EDIT
 ;

WindowClause
 : 'WINDOW' WindowDefinitionList
 ;

WindowClause_EDIT
 : 'WINDOW' WindowDefinitionList_EDIT
 ;

WindowDefinitionList
 : WindowDefinition
 | WindowDefinitionList ',' WindowDefinition
 ;

WindowDefinitionList_EDIT
 : WindowDefinition_EDIT
 | WindowDefinitionList ',' WindowDefinition_EDIT
 ;

WindowDefinition
 : RegularOrBacktickedIdentifier 'AS' WindowExpression
 ;

WindowDefinition_EDIT
 : RegularOrBacktickedIdentifier 'CURSOR'
   {
     parser.suggestKeywords(['AS']);
   }
 | RegularOrBacktickedIdentifier 'AS' WindowExpression_EDIT
 ;

QualifyClause
 : 'QUALIFY' ValueExpression
 ;

QualifyClause_EDIT
 : 'QUALIFY' 'CURSOR'
   {
     parser.valueExpressionSuggest();
     parser.suggestAnalyticFunctions();
     parser.suggestSelectListAliases(true);
   }
 | 'QUALIFY' ValueExpression_EDIT
   {
     parser.suggestAnalyticFunctions();
     parser.suggestSelectListAliases(true);
   }
 ;
