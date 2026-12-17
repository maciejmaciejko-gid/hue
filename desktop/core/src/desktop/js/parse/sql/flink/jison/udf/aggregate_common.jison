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

// Based on generic/jison/udf/aggregate/aggregate_common.jison, includes the window functions (analytic functions).

UserDefinedFunction
 : AggregateFunction OptionalFunctionSuffix
   {
     parser.addFunctionSuffixKeywords($1, $2, true);
   }
 // Window functions, e.g. ROW_NUMBER() OVER (...), some of them are aggregate functions without OVER, e.g. LAST_VALUE(a)
 | 'ANALYTIC' ArbitraryFunctionRightPart OptionalFunctionSuffix
   {
     $$ = { function: $1, types: ['UDFREF'] };
     if ($2.expressions && $2.expressions.length) {
       parser.addFunctionArgumentLocations($1, $2.expressions);
       $$.expression = $2.expressions[$2.expressions.length - 1].expression;
     }
     parser.addFunctionSuffixKeywords($$, $3, true);
   }
 // ARRAY_AGG([DISTINCT] a [ORDER BY b])
 | 'ARRAY_AGG' ArbitraryFunctionRightPart OptionalFunctionSuffix
   {
     $$ = { function: $1, types: [ 'ARRAY' ] };
     parser.addFunctionSuffixKeywords($$, $3, true);
   }
 | 'ARRAY_AGG' '(' UdfArgumentList OrderByClause ')' OptionalFunctionSuffix             -> { types: [ 'ARRAY' ] }
 | 'ARRAY_AGG' '(' 'DISTINCT' UdfArgumentList OrderByClause ')' OptionalFunctionSuffix  -> { types: [ 'ARRAY' ] }
 ;

UserDefinedFunction_EDIT
 : AggregateFunction_EDIT OptionalFunctionSuffix
 | AggregateFunction FunctionSuffix_EDIT
 | 'ANALYTIC' ArbitraryFunctionRightPart_EDIT OptionalFunctionSuffix
   {
     if ($2.expressions) {
       parser.addFunctionArgumentLocations($1, $2.expressions);
     }
     if ($2.activePosition) {
       parser.applyArgumentTypesToSuggestions($1, $2.activePosition);
     }
     $$ = { function: $1, types: ['UDFREF'] };
   }
 | 'ANALYTIC' ArbitraryFunctionRightPart FunctionSuffix_EDIT  -> { function: $1, types: ['UDFREF'] }
 | 'ARRAY_AGG' ArbitraryFunctionRightPart_EDIT OptionalFunctionSuffix
   {
     if ($2.afterArguments) {
       parser.addKeywordSuggestions(['ORDER BY']);
     }
     if ($2.activePosition) {
       parser.applyArgumentTypesToSuggestions($1, $2.activePosition);
     }
     $$ = { types: [ 'ARRAY' ] };
   }
 | 'ARRAY_AGG' ArbitraryFunctionRightPart FunctionSuffix_EDIT                                    -> { types: [ 'ARRAY' ] }
 | 'ARRAY_AGG' '(' UdfArgumentList OrderByClause_EDIT RightParenthesisOrError                    -> { types: [ 'ARRAY' ] }
 | 'ARRAY_AGG' '(' 'DISTINCT' UdfArgumentList OrderByClause_EDIT RightParenthesisOrError         -> { types: [ 'ARRAY' ] }
 ;

AggregateFunction
 : OtherAggregateFunction
 ;

AggregateFunction_EDIT
 : OtherAggregateFunction_EDIT
 ;

OtherAggregateFunction
 : OtherAggregateFunction_Type '(' OptionalAllOrDistinct ')'
   {
     $$ = { function: $1, types: ['UDFREF'] };
   }
 | OtherAggregateFunction_Type '(' OptionalAllOrDistinct UdfArgumentList ')'
   {
     parser.addFunctionArgumentLocations($1, $4.expressions);
     $$ = { function: $1, types: ['UDFREF'] };
   }
 ;

OtherAggregateFunction_EDIT
 : OtherAggregateFunction_Type '(' OptionalAllOrDistinct AnyCursor RightParenthesisOrError
   {
     parser.valueExpressionSuggest();
     var keywords = parser.getSelectListKeywords(true);
     if (!$3) {
       if ($1.toLowerCase() === 'group_concat') {
         keywords.push('ALL');
       } else {
         keywords.push('DISTINCT');
       }
     }
     if (parser.yy.result.suggestKeywords) {
       keywords = parser.yy.result.suggestKeywords.concat(keywords);
     }
     parser.suggestKeywords(keywords);
     parser.applyArgumentTypesToSuggestions($1, 1);
     $$ = { function: $1, types: ['UDFREF'] };
   }
 | OtherAggregateFunction_Type '(' OptionalAllOrDistinct UdfArgumentList 'CURSOR' RightParenthesisOrError
   {
     parser.suggestValueExpressionKeywords($4.expressions[$4.expressions.length - 1].expression);
     $$ = { function: $1, types: ['UDFREF'] };
   }
 | OtherAggregateFunction_Type '(' OptionalAllOrDistinct UdfArgumentList_EDIT RightParenthesisOrError
   {
     if ($4.cursorAtStart) {
       var keywords = parser.getSelectListKeywords(true);
       if (!$3) {
         if ($1.toLowerCase() === 'group_concat') {
           keywords.push('ALL');
         } else {
           keywords.push('DISTINCT');
         }
       }
       if (parser.yy.result.suggestKeywords) {
         keywords = parser.yy.result.suggestKeywords.concat(keywords);
       }
       parser.suggestKeywords(keywords);
     }
     if (parser.yy.result.suggestFunctions && !parser.yy.result.suggestFunctions.types) {
       parser.applyArgumentTypesToSuggestions($1, $4.activePosition);
     }
     $$ = { function: $1, types: ['UDFREF'] };
   }
 ;
