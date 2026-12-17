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

// JSON functions with keywords in the argument list:
//
//   JSON_EXISTS(json, path [{ TRUE | FALSE | UNKNOWN | ERROR } ON ERROR])
//   JSON_VALUE(json, path [RETURNING type] [behavior ON EMPTY] [behavior ON ERROR])
//   JSON_QUERY(json, path [RETURNING type] [wrapper] [behavior ON EMPTY] [behavior ON ERROR])
//   JSON_OBJECT([[KEY] key VALUE value [, ...]] [{ NULL | ABSENT } ON NULL]), JSON_OBJECTAGG([KEY] key VALUE value [...])
//   JSON_ARRAY([value [, ...]] [{ NULL | ABSENT } ON NULL]), JSON_ARRAYAGG(value [...])

NonReservedKeyword
 : 'ABSENT'
 | 'CONDITIONAL'
 | 'ERROR'
 | 'OBJECT'
 | 'RETURNING'
 | 'UNCONDITIONAL'
 | 'WRAPPER'
 ;

FunctionCall
 : JsonFunction
 ;

FunctionCall_EDIT
 : JsonFunction_EDIT
 ;

JsonFunction
 : 'JSON_EXISTS' '(' UdfArgumentList OptionalJsonBehaviorList ')'                                         -> { types: [ 'BOOLEAN' ] }
 | 'JSON_VALUE' '(' UdfArgumentList OptionalJsonReturning OptionalJsonBehaviorList ')'                    -> { types: [ 'T' ] }
 | 'JSON_QUERY' '(' UdfArgumentList OptionalJsonReturning OptionalJsonWrapper OptionalJsonBehaviorList ')'  -> { types: [ 'T' ] }
 | 'JSON_OBJECT' '(' JsonNullClause ')'                                                                   -> { types: [ 'STRING' ] }
 | 'JSON_OBJECT' '(' ')'                                                                                  -> { types: [ 'STRING' ] }
 | 'JSON_OBJECT' '(' JsonEntryList OptionalJsonNullClause ')'                                             -> { types: [ 'STRING' ] }
 | 'JSON_OBJECTAGG' '(' JsonEntry OptionalJsonNullClause ')' OptionalFunctionSuffix                       -> { types: [ 'STRING' ] }
 | 'JSON_ARRAY' '(' ')'                                                                                   -> { types: [ 'STRING' ] }
 | 'JSON_ARRAY' '(' JsonNullClause ')'                                                                    -> { types: [ 'STRING' ] }
 | 'JSON_ARRAY' '(' UdfArgumentList OptionalJsonNullClause ')'                                            -> { types: [ 'STRING' ] }
 | 'JSON_ARRAYAGG' '(' ValueExpression OptionalOrderByClause OptionalJsonNullClause ')' OptionalFunctionSuffix  -> { types: [ 'STRING' ] }
 ;

JsonFunction_EDIT
 : 'JSON_EXISTS' ArbitraryFunctionRightPart_EDIT
   {
     parser.suggestForSpecialFunction($1, $2, ['ERROR ON ERROR', 'FALSE ON ERROR', 'TRUE ON ERROR', 'UNKNOWN ON ERROR']);
     $$ = { types: [ 'BOOLEAN' ] };
   }
 | 'JSON_VALUE' ArbitraryFunctionRightPart_EDIT
   {
     parser.suggestForSpecialFunction($1, $2, ['DEFAULT', 'ERROR ON EMPTY', 'ERROR ON ERROR', 'NULL ON EMPTY', 'NULL ON ERROR',
       'RETURNING']);
     $$ = { types: [ 'T' ] };
   }
 | 'JSON_VALUE' '(' UdfArgumentList 'RETURNING' 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords(['BOOLEAN', 'DOUBLE', 'INTEGER', 'STRING']);
     $$ = { types: [ 'T' ] };
   }
 | 'JSON_QUERY' ArbitraryFunctionRightPart_EDIT
   {
     parser.suggestForSpecialFunction($1, $2, ['EMPTY ARRAY ON EMPTY', 'EMPTY ARRAY ON ERROR', 'EMPTY OBJECT ON EMPTY',
       'EMPTY OBJECT ON ERROR', 'ERROR ON EMPTY', 'ERROR ON ERROR', 'NULL ON EMPTY', 'NULL ON ERROR', 'RETURNING',
       'WITH CONDITIONAL ARRAY WRAPPER', 'WITH UNCONDITIONAL ARRAY WRAPPER', 'WITHOUT ARRAY WRAPPER']);
     $$ = { types: [ 'T' ] };
   }
 | 'JSON_QUERY' '(' UdfArgumentList 'RETURNING' 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords(['ARRAY<STRING>', 'STRING']);
     $$ = { types: [ 'T' ] };
   }
 | 'JSON_OBJECT' '(' JsonEntryList_EDIT RightParenthesisOrError     -> { types: [ 'STRING' ] }
 | 'JSON_OBJECTAGG' '(' JsonEntry_EDIT RightParenthesisOrError      -> { types: [ 'STRING' ] }
 | 'JSON_ARRAY' ArbitraryFunctionRightPart_EDIT
   {
     parser.suggestForSpecialFunction($1, $2, ['ABSENT ON NULL', 'NULL ON NULL']);
     $$ = { types: [ 'STRING' ] };
   }
 | 'JSON_ARRAYAGG' ArbitraryFunctionRightPart_EDIT
   {
     parser.suggestForSpecialFunction($1, $2, ['ABSENT ON NULL', 'NULL ON NULL', 'ORDER BY']);
     $$ = { types: [ 'STRING' ] };
   }
 ;

OptionalJsonReturning
 :
 | 'RETURNING' ColumnDataType
 ;

// WITHOUT [ARRAY] WRAPPER or WITH [CONDITIONAL | UNCONDITIONAL] [ARRAY] WRAPPER, a single token as WITH and WITHOUT can also
// be part of the RETURNING type
OptionalJsonWrapper
 :
 | 'JSON_WRAPPER'
 ;

OptionalJsonBehaviorList
 :
 | JsonBehaviorList
 ;

JsonBehaviorList
 : JsonBehavior 'ON' JsonBehaviorTarget
 | JsonBehaviorList JsonBehavior 'ON' JsonBehaviorTarget
 ;

JsonBehaviorTarget
 : 'EMPTY'
 | 'ERROR'
 ;

JsonBehavior
 : 'NULL'
 | 'ERROR'
 | 'TRUE'
 | 'FALSE'
 | 'UNKNOWN'
 | 'EMPTY' 'ARRAY'
 | 'EMPTY' 'OBJECT'
 | 'DEFAULT' ValueExpression
 ;

OptionalJsonNullClause
 :
 | JsonNullClause
 ;

JsonNullClause
 : 'NULL' 'ON' 'NULL'
 | 'ABSENT' 'ON' 'NULL'
 ;

JsonEntryList
 : JsonEntry
 | JsonEntryList ',' JsonEntry
 ;

JsonEntryList_EDIT
 : JsonEntry_EDIT
 | JsonEntryList ',' JsonEntry_EDIT
 | JsonEntry_EDIT ',' JsonEntryList
 | JsonEntryList ',' JsonEntry_EDIT ',' JsonEntryList
 ;

JsonEntry
 : ValueExpression 'VALUE' ValueExpression
 | ValueExpression ':' ValueExpression
 | 'KEY' JsonEntryKey 'VALUE' ValueExpression
 ;

JsonEntry_EDIT
 : 'CURSOR'
   {
     parser.valueExpressionSuggest();
     parser.addKeywordSuggestions(['KEY']);
   }
 | ValueExpression_EDIT
 | ValueExpression 'CURSOR'
   {
     parser.suggestValueExpressionKeywords($1, ['VALUE']);
   }
 | 'KEY' JsonEntryKey 'CURSOR'
   {
     parser.suggestKeywords(['VALUE']);
   }
 | ValueExpression 'VALUE' 'CURSOR'
   {
     parser.valueExpressionSuggest();
   }
 | ValueExpression 'VALUE' ValueExpression_EDIT
 | ValueExpression 'VALUE' ValueExpression 'CURSOR'
   {
     parser.suggestValueExpressionKeywords($3, ['ABSENT ON NULL', 'NULL ON NULL']);
   }
 ;

// KEY is non-reserved, "KEY (" and "KEY -" are therefore parsed as a function and a column
JsonEntryKey
 : QuotedValue
 | ColumnOrArbitraryFunctionRef
 ;
