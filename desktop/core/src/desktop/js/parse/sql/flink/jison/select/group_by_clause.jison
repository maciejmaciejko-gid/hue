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

// Based on generic/jison/select/group_by_clause.jison with GROUPING SETS and the empty grouping set.

OptionalGroupByClause
 :
 | GroupByClause
 ;

GroupByClause
 : 'GROUP' 'BY' OptionalAllOrDistinct GroupByColumnList
   {
     $$ = $4 && $4.types ? { valueExpression: $4 } : {};
   }
 ;

GroupByClause_EDIT
 : 'GROUP' 'BY' OptionalAllOrDistinct GroupByColumnList_EDIT
   {
     parser.suggestSelectListAliases();
   }
 | 'GROUP' 'BY' OptionalAllOrDistinct 'CURSOR'
   {
     parser.valueExpressionSuggest();
     parser.suggestGroupingKeywords();
     parser.suggestSelectListAliases();
     parser.suggestGroupBys({ tablePrimaries: parser.yy.latestTablePrimaries.concat() });
   }
 | 'GROUP' 'CURSOR'
   {
     parser.suggestKeywords(['BY']);
     parser.suggestGroupBys({ prefix: 'BY', tablePrimaries: parser.yy.latestTablePrimaries.concat() });
   }
 ;

GroupByColumnList
 : ValueExpression
 | GroupingSets                           -> {}
 | GroupByColumnList ',' ValueExpression  -> $3
 | GroupByColumnList ',' GroupingSets     -> {}
 ;

// ROLLUP (...) and CUBE (...) are handled as functions
GroupingSets
 : '(' ')'
 | 'GROUPING_SETS' '(' GroupingSetList ')'
 ;

GroupingSets_EDIT
 : 'GROUPING_SETS' '(' 'CURSOR' RightParenthesisOrError
   {
     parser.valueExpressionSuggest();
     parser.suggestGroupingKeywords();
   }
 | 'GROUPING_SETS' '(' GroupingSetList_EDIT RightParenthesisOrError
 ;

GroupingSetList
 : GroupingSet
 | GroupingSetList ',' GroupingSet
 ;

GroupingSetList_EDIT
 : GroupingSet_EDIT
 | GroupingSet_EDIT ',' GroupingSetList
 | GroupingSetList ',' GroupingSet_EDIT
 | GroupingSetList ',' GroupingSet_EDIT ',' GroupingSetList
 | GroupingSetList ',' 'CURSOR'
   {
     parser.valueExpressionSuggest();
     parser.suggestGroupingKeywords();
   }
 ;

GroupingSet
 : ValueExpression
 | GroupingSets
 ;

GroupingSet_EDIT
 : ValueExpression_EDIT
 | GroupingSets_EDIT
 ;

GroupByColumnList_EDIT
 : ValueExpression_EDIT
 | GroupingSets_EDIT
 | 'CURSOR' ValueExpression
   {
     parser.valueExpressionSuggest();
   }
 | 'CURSOR' ',' GroupByColumnList
   {
     parser.valueExpressionSuggest();
   }
 | ValueExpression_EDIT ',' GroupByColumnList
 | GroupByColumnList ',' GroupByColumnListPartTwo_EDIT
 | GroupByColumnList ',' GroupByColumnListPartTwo_EDIT ','
 | GroupByColumnList ',' GroupByColumnListPartTwo_EDIT ',' GroupByColumnList
 ;

GroupByColumnListPartTwo_EDIT
 : ValueExpression_EDIT
 | GroupingSets_EDIT
 | AnyCursor ValueExpression
   {
     parser.valueExpressionSuggest();
   }
 | AnyCursor
   {
     parser.valueExpressionSuggest();
   }
 ;
