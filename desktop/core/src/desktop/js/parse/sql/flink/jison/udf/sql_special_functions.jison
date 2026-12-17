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

// Functions with keywords in the argument list, the names are tokens as they're reserved keywords in Flink:
//
//   EXTRACT(unit FROM value), POSITION(a IN b [FROM c]), TRIM([LEADING | TRAILING | BOTH] [a] FROM b)
//   SUBSTRING(a FROM b [FOR c]), OVERLAY(a PLACING b FROM c [FOR d]), CEIL(time TO unit), FLOOR(time TO unit)
//
// and LEFT and RIGHT, that are keywords of joins too.

FunctionCall
 : SpecialFunction
 ;

FunctionCall_EDIT
 : SpecialFunction_EDIT
 ;

SpecialFunction
 : 'EXTRACT' '(' ExtractUnit 'FROM' ValueExpression ')'                                              -> { types: [ 'NUMBER' ] }
 | 'TRIM' ArbitraryFunctionRightPart                                                                 -> { types: [ 'STRING' ] }
 | 'TRIM' '(' ValueExpression 'FROM' ValueExpression ')'                                             -> { types: [ 'STRING' ] }
 | 'TRIM' '(' TrimSpecification 'FROM' ValueExpression ')'                                           -> { types: [ 'STRING' ] }
 | 'TRIM' '(' TrimSpecification ValueExpression 'FROM' ValueExpression ')'                           -> { types: [ 'STRING' ] }
 | 'SUBSTRING' ArbitraryFunctionRightPart                                                            -> { types: [ 'STRING' ] }
 | 'SUBSTRING' '(' ValueExpression 'FROM' ValueExpression ')'                                        -> { types: [ 'STRING' ] }
 | 'SUBSTRING' '(' ValueExpression 'FROM' ValueExpression 'FOR' ValueExpression ')'                  -> { types: [ 'STRING' ] }
 | 'POSITION' '(' ValueExpression 'IN' PositionOperand ')'                                           -> { types: [ 'NUMBER' ] }
 | 'POSITION' '(' ValueExpression 'IN' PositionOperand 'FROM' ValueExpression ')'                    -> { types: [ 'NUMBER' ] }
 | 'OVERLAY' '(' ValueExpression 'PLACING' ValueExpression 'FROM' ValueExpression ')'                -> { types: [ 'STRING' ] }
 | 'OVERLAY' '(' ValueExpression 'PLACING' ValueExpression 'FROM' ValueExpression 'FOR' ValueExpression ')'  -> { types: [ 'STRING' ] }
 | 'CEIL' ArbitraryFunctionRightPart                                                                 -> { types: [ 'T' ] }
 | 'CEIL' '(' ValueExpression 'TO' ExtractUnit ')'                                                   -> { types: [ 'T' ] }
 | 'LEFT_FUNCTION' ArbitraryFunctionRightPart                                                        -> { types: [ 'STRING' ] }
 | 'RIGHT_FUNCTION' ArbitraryFunctionRightPart                                                       -> { types: [ 'STRING' ] }
 ;

SpecialFunction_EDIT
 : SpecialFunctionWithArguments_EDIT
 | 'EXTRACT' '(' 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords(parser.getExtractUnitKeywords());
     $$ = { types: [ 'NUMBER' ] };
   }
 | 'EXTRACT' '(' ExtractUnit 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords(['FROM']);
     $$ = { types: [ 'NUMBER' ] };
   }
 | 'EXTRACT' '(' ExtractUnit 'FROM' SpecialFunctionArgument_EDIT                   -> { types: [ 'NUMBER' ] }
 | 'TRIM' '(' TrimSpecification SpecialFunctionArgument_EDIT                       -> { types: [ 'STRING' ] }
 | 'TRIM' '(' TrimSpecification ValueExpression 'CURSOR' RightParenthesisOrError
   {
     parser.suggestValueExpressionKeywords($4, ['FROM']);
     $$ = { types: [ 'STRING' ] };
   }
 | 'TRIM' '(' TrimSpecification 'FROM' SpecialFunctionArgument_EDIT                -> { types: [ 'STRING' ] }
 | 'TRIM' '(' TrimSpecification ValueExpression 'FROM' SpecialFunctionArgument_EDIT  -> { types: [ 'STRING' ] }
 | 'TRIM' '(' ValueExpression 'FROM' SpecialFunctionArgument_EDIT                  -> { types: [ 'STRING' ] }
 | 'SUBSTRING' '(' ValueExpression 'FROM' SpecialFunctionArgument_EDIT             -> { types: [ 'STRING' ] }
 | 'SUBSTRING' '(' ValueExpression 'FROM' ValueExpression 'CURSOR' RightParenthesisOrError
   {
     parser.suggestValueExpressionKeywords($5, ['FOR']);
     $$ = { types: [ 'STRING' ] };
   }
 | 'SUBSTRING' '(' ValueExpression 'FROM' ValueExpression 'FOR' SpecialFunctionArgument_EDIT  -> { types: [ 'STRING' ] }
 | 'POSITION' '(' SpecialFunctionArgument_EDIT                                     -> { types: [ 'NUMBER' ] }
 | 'POSITION' '(' ValueExpression 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords(['IN']);
     $$ = { types: [ 'NUMBER' ] };
   }
 | 'POSITION' '(' ValueExpression 'IN' 'CURSOR' RightParenthesisOrError
   {
     parser.valueExpressionSuggest();
     $$ = { types: [ 'NUMBER' ] };
   }
 | 'OVERLAY' '(' SpecialFunctionArgument_EDIT                                      -> { types: [ 'STRING' ] }
 | 'OVERLAY' '(' ValueExpression 'CURSOR' RightParenthesisOrError
   {
     parser.suggestValueExpressionKeywords($3, ['PLACING']);
     $$ = { types: [ 'STRING' ] };
   }
 | 'OVERLAY' '(' ValueExpression 'PLACING' SpecialFunctionArgument_EDIT            -> { types: [ 'STRING' ] }
 | 'OVERLAY' '(' ValueExpression 'PLACING' ValueExpression 'CURSOR' RightParenthesisOrError
   {
     parser.suggestValueExpressionKeywords($5, ['FROM']);
     $$ = { types: [ 'STRING' ] };
   }
 | 'OVERLAY' '(' ValueExpression 'PLACING' ValueExpression 'FROM' SpecialFunctionArgument_EDIT  -> { types: [ 'STRING' ] }
 | 'CEIL' '(' ValueExpression 'TO' 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords(parser.getExtractUnitKeywords());
     $$ = { types: [ 'T' ] };
   }
 ;

SpecialFunctionArgument_EDIT
 : AnyCursor RightParenthesisOrError
   {
     parser.valueExpressionSuggest();
   }
 | ValueExpression_EDIT RightParenthesisOrError
 ;

// The regular argument list, e.g. SUBSTRING(a, 1, |)
SpecialFunctionWithArguments_EDIT
 : 'TRIM' ArbitraryFunctionRightPart_EDIT
   {
     parser.suggestForSpecialFunction($1, $2, ['FROM'], ['BOTH', 'LEADING', 'TRAILING']);
     $$ = { types: [ 'STRING' ] };
   }
 | 'SUBSTRING' ArbitraryFunctionRightPart_EDIT
   {
     parser.suggestForSpecialFunction($1, $2, ['FROM']);
     $$ = { types: [ 'STRING' ] };
   }
 | 'CEIL' ArbitraryFunctionRightPart_EDIT
   {
     parser.suggestForSpecialFunction($1, $2, ['TO']);
     $$ = { types: [ 'T' ] };
   }
 | 'LEFT_FUNCTION' ArbitraryFunctionRightPart_EDIT
   {
     parser.suggestForSpecialFunction($1, $2);
     $$ = { types: [ 'STRING' ] };
   }
 | 'RIGHT_FUNCTION' ArbitraryFunctionRightPart_EDIT
   {
     parser.suggestForSpecialFunction($1, $2);
     $$ = { types: [ 'STRING' ] };
   }
 ;

TrimSpecification
 : 'BOTH'
 | 'LEADING'
 | 'TRAILING'
 ;

// "IN (...)" would be ambiguous with a regular value expression
PositionOperand
 : NonParenthesizedValueExpressionPrimary
 | PositionOperand '||' NonParenthesizedValueExpressionPrimary
 ;

// Names like EPOCH and DOW have no token
ExtractUnit
 : IntervalUnit
 | 'REGULAR_IDENTIFIER'
 ;
