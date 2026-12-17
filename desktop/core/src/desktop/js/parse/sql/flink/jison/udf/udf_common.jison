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

// Based on generic/jison/udf/udf_common.jison with the function calls of Flink 2.2:
//
//   function_name([DISTINCT | ALL] argument [, ...]) [{ IGNORE | RESPECT } NULLS] [WITHIN GROUP (ORDER BY ...)]
//     [FILTER (WHERE condition)] [OVER { window_name | (window) }]
//
// Arguments can be named, e.g. f(a => 1), and fields or elements of the result can be accessed, e.g. f(x).y and f(x)[1].

NonParenthesizedValueExpressionPrimary
 : FunctionCall
 | ResultAccess
 ;

NonParenthesizedValueExpressionPrimary_EDIT
 : FunctionCall_EDIT
 | ResultAccess_EDIT
 ;

// Access to the fields and elements of function results, value constructors and expressions in parentheses, see
// ElementAccessChain for columns
ResultAccess
 : FunctionCall ResultAccessStep  -> { types: [ 'T' ] }
 | ResultAccess ResultAccessStep  -> { types: [ 'T' ] }
 ;

ResultAccess_EDIT
 : FunctionCall ResultAccessStep_EDIT  -> { types: [ 'T' ] }
 | ResultAccess ResultAccessStep_EDIT  -> { types: [ 'T' ] }
 ;

ValueExpression
 : ParenthesesAccess
 ;

ValueExpression_EDIT
 : ParenthesesAccess_EDIT
 ;

ParenthesesAccess
 : SubQueryInParentheses ResultAccessStep    -> { types: [ 'T' ] }
 | '(' ValueExpression ')' ResultAccessStep  -> { types: [ 'T' ] }
 | ParenthesesAccess ResultAccessStep        -> { types: [ 'T' ] }
 ;

ParenthesesAccess_EDIT
 : SubQueryInParentheses ResultAccessStep_EDIT    -> { types: [ 'T' ] }
 | '(' ValueExpression ')' ResultAccessStep_EDIT  -> { types: [ 'T' ] }
 | ParenthesesAccess ResultAccessStep_EDIT        -> { types: [ 'T' ] }
 ;

ResultAccessStep
 : '.' RegularOrBacktickedIdentifier
 | '[' ValueExpression ']'
 ;

ResultAccessStep_EDIT
 : '.' PartialBacktickedOrPartialCursor
 | '[' AnyCursor RightSquareBracketOrError
   {
     parser.valueExpressionSuggest();
   }
 | '[' ValueExpression_EDIT RightSquareBracketOrError
 ;

FunctionCall
 : ColumnOrArbitraryFunctionRef ArbitraryFunctionRightPart OptionalFunctionSuffix
   {
     // We need to handle arbitrary UDFs here instead of inside UserDefinedFunction or there will be a conflict
     // with columnReference for functions like: db.udf(foo)
     var fn = $1.chain[$1.chain.length - 1].name.toLowerCase();
     parser.addFunctionArgumentLocations(fn, $2.expressions, $1.chain);
     if ($1.lastLoc && $1.lastLoc.location) {
       $1.lastLoc.type = 'function';
       $1.lastLoc.function = fn;
       $1.lastLoc.location = {
         first_line: $1.lastLoc.location.first_line,
         last_line: $1.lastLoc.location.last_line,
         first_column: $1.lastLoc.location.first_column,
         last_column: $1.lastLoc.location.last_column - 1
       }
       if ($1.lastLoc !== $1.firstLoc) {
          $1.firstLoc.type = 'database';
       } else {
         delete $1.lastLoc.identifierChain;
       }
     }
     if ($2.expressions && $2.expressions.length) {
       $$ = { function: fn, expression: $2.expressions[$2.expressions.length - 1].expression, types: ['UDFREF'] }
     } else {
       $$ = { function: fn, types: ['UDFREF'] }
     }
     parser.addFunctionSuffixKeywords($$, $3);
   }
 | ArbitraryFunctionName ArbitraryFunctionRightPart OptionalFunctionSuffix
  {
    parser.addFunctionLocation(@1, $1);
    if ($2.expressions && $2.expressions.length) {
      $$ = { function: $1, expression: $2.expressions[$2.expressions.length - 1].expression, types: ['UDFREF'] }
    } else {
      $$ = { function: $1, types: ['UDFREF'] }
    }
  }
 | UserDefinedFunction
 ;

FunctionCall_EDIT
 : ColumnOrArbitraryFunctionRef ArbitraryFunctionRightPart FunctionSuffix_EDIT  -> { types: ['T'] }
 | ArbitraryFunctionName ArbitraryFunctionRightPart FunctionSuffix_EDIT         -> { types: ['T'] }
 | ColumnOrArbitraryFunctionRef ArbitraryFunctionRightPart_EDIT
   {
     var fn = $1.chain[$1.chain.length - 1].name.toLowerCase();
     parser.addFunctionArgumentLocations(fn, $2.expressions, $1.chain);
     $1.lastLoc.type = 'function';
     $1.lastLoc.function = fn;
     $1.lastLoc.location = {
       first_line: $1.lastLoc.location.first_line,
       last_line: $1.lastLoc.location.last_line,
       first_column: $1.lastLoc.location.first_column,
       last_column: $1.lastLoc.location.last_column - 1
     }
     if ($1.lastLoc !== $1.firstLoc) {
        $1.firstLoc.type = 'database';
     } else {
       delete $1.lastLoc.identifierChain;
     }
     if ($2.activePosition) {
       parser.applyArgumentTypesToSuggestions(fn, $2.activePosition);
     }
     $$ = { function: fn, types: ['UDFREF'] };
   }
 | ArbitraryFunctionName ArbitraryFunctionRightPart_EDIT
   {
     parser.addFunctionLocation(@1, $1);
     parser.addFunctionArgumentLocations($1, $2.expressions);
     if ($2.activePosition) {
       parser.applyArgumentTypesToSuggestions($1, $2.activePosition);
     }
     $$ = { function: $1, types: ['UDFREF'] };
   }
 | UserDefinedFunction_EDIT
 ;

ArbitraryFunctionRightPart
 : '(' ')'
 | '(' UdfArgumentList ')'             -> $2
 | '(' 'DISTINCT' UdfArgumentList ')'  -> $3
 | '(' 'ALL' UdfArgumentList ')'       -> $3
 ;

ArbitraryFunctionRightPart_EDIT
 : '(' AnyCursor RightParenthesisOrError
   {
     parser.valueExpressionSuggest();
     $$ = {
       activePosition: 1,
       expressions: [{ expression: { text: '' }, location: @2 }]
     }
   }
 | '(' UdfArgumentList 'CURSOR' RightParenthesisOrError
   {
     parser.suggestValueExpressionKeywords($2.expressions[$2.expressions.length - 1].expression);
     $$ = { afterArguments: $2 };
   }
 | '(' UdfArgumentList_EDIT RightParenthesisOrError      -> $2
 | '(' 'DISTINCT' AnyCursor RightParenthesisOrError
   {
     parser.valueExpressionSuggest();
     $$ = {
       activePosition: 1,
       expressions: [{ expression: { text: '' }, location: @3 }]
     }
   }
 | '(' 'DISTINCT' UdfArgumentList_EDIT RightParenthesisOrError  -> $3
 ;

UdfArgument
 : ValueExpression
 | NamedArgument ValueExpression
   {
     $$ = $2;
     $$.named = true;
   }
 | 'DEFAULT_ARGUMENT'                -> { types: [ 'T' ], text: $1 }
 | NamedArgument 'DEFAULT_ARGUMENT'  -> { types: [ 'T' ], text: $2, named: true }
 ;

UdfArgument_EDIT
 : ValueExpression_EDIT
 | NamedArgument ValueExpression_EDIT
   {
     $$ = $2;
     $$.named = true;
   }
 | NamedArgument AnyCursor
   {
     parser.valueExpressionSuggest();
     $$ = { types: [ 'T' ], named: true };
   }
 ;

// Named arguments, e.g. f(a => 1)
NamedArgument
 : RegularOrBacktickedIdentifier '=>'
 ;

UdfArgumentList
 : UdfArgument
   {
     $$ = {
       activePosition: $1.named ? undefined : 1,
       expressions: [{ expression: $1, location: @1 }]
     }
   }
 | UdfArgumentList ',' UdfArgument
   {
     $$ = {
       activePosition: $1.expressions.length + 1,
       expressions: $1.expressions.concat([{ expression: $3, location: @3 }])
     }
   }
 ;

UdfArgumentList_EDIT
 : UdfArgument_EDIT
   {
     $$ = {
       activePosition: $1.named ? undefined : 1,
       expressions: [{ expression: $1, location: @1 }]
     }
   }
 | UdfArgumentList ',' UdfArgument_EDIT
   {
     $$ = {
       activePosition: $3.named ? undefined : $1.expressions.length + 1,
       expressions: $1.expressions.concat([{ expression: $3, location: @3 }])
     }
   }
 | UdfArgument_EDIT ',' UdfArgumentList
   {
     $$ = {
       activePosition: 1,
       expressions: [{ expression: $1, location: @1 }].concat($3.expressions)
     }
   }
 | UdfArgumentList ',' UdfArgument_EDIT ',' UdfArgumentList
   {
     $$ = {
       activePosition: $1.expressions.length + 1,
       expressions: $1.expressions.concat([{ expression: $3, location: @3 }]).concat($5.expressions)
     }
   }
 | UdfArgumentList ',' AnyCursor
   {
     parser.valueExpressionSuggest();
     $$ = {
       activePosition: $1.expressions.length + 1,
       expressions: $1.expressions.concat([{ expression: { text: '' }, location: @3 }])
     }
   }
 | UdfArgumentList ',' AnyCursor ',' UdfArgumentList
   {
     parser.valueExpressionSuggest();
     $$ = {
       activePosition: $1.expressions.length + 1,
       expressions: $1.expressions.concat([{ expression: { text: '' }, location: @3 }]).concat($5.expressions)
     }
   }
 | UdfArgumentList 'CURSOR' ',' UdfArgumentList
   {
     parser.suggestValueExpressionKeywords($1.expressions[$1.expressions.length - 1].expression);
     $$ = {
       activePosition: $1.activePosition,
       expressions: $1.expressions.concat($4.expressions)
     }
   }
 | AnyCursor ',' UdfArgumentList
   {
     parser.valueExpressionSuggest();
     $$ = {
       cursorAtStart : true,
       activePosition: 1,
       expressions: [{ expression: { text: '' }, location: @1 }].concat($3.expressions)
     };
   }
 | AnyCursor ','
   {
     parser.valueExpressionSuggest();
     $$ = {
       cursorAtStart : true,
       activePosition: 1,
       expressions: [{ expression: { text: '' }, location: @1 }, { expression: { text: '' }, location: @2 }]
     };
   }
 | ',' AnyCursor
   {
     parser.valueExpressionSuggest();
     $$ = {
       activePosition: 2,
       expressions: [{ expression: { text: '' }, location: @1 }, { expression: { text: '' }, location: @2 }]
     };
   }
 | ',' AnyCursor ',' UdfArgumentList
   {
     parser.valueExpressionSuggest();
     $$ = {
       activePosition: 2,
       expressions: [{ expression: { text: '' }, location: @1 }, { expression: { text: '' }, location: @2 }].concat($4.expressions)
     };
   }
 ;

// What can follow the arguments of a function, in this order. The result contains the parts that are used.
OptionalFunctionSuffix
 : OptionalNullTreatment OptionalWithinGroup OptionalFilterClause OptionalOverClause
   {
     $$ = { nullTreatment: $1, withinGroup: $2, filter: $3, over: $4 };
   }
 ;

FunctionSuffix_EDIT
 : OptionalNullTreatment WithinGroup_EDIT OptionalFilterClause OptionalOverClause
 | OptionalNullTreatment OptionalWithinGroup FilterClause_EDIT OptionalOverClause
 | OptionalNullTreatment OptionalWithinGroup OptionalFilterClause OverClause_EDIT
 ;

// IGNORE NULLS or RESPECT NULLS, a single token
OptionalNullTreatment
 :
 | 'NULL_TREATMENT'
 ;

OptionalWithinGroup
 :
 | 'WITHIN' 'GROUP' '(' OrderByClause ')'  -> true
 ;

WithinGroup_EDIT
 : 'WITHIN' 'CURSOR'
   {
     parser.suggestKeywords(['GROUP (ORDER BY']);
   }
 | 'WITHIN' 'GROUP' '(' 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords(['ORDER BY']);
   }
 | 'WITHIN' 'GROUP' '(' OrderByClause_EDIT RightParenthesisOrError
 | 'WITHIN' 'GROUP' '(' OrderByClause 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords($4.suggestKeywords || []);
   }
 ;

OptionalFilterClause
 :
 | 'FILTER' '(' 'WHERE' ValueExpression ')'  -> true
 ;

FilterClause_EDIT
 : 'FILTER' '(' 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords(['WHERE']);
   }
 | 'FILTER' '(' 'WHERE' 'CURSOR' RightParenthesisOrError
   {
     parser.valueExpressionSuggest();
   }
 | 'FILTER' '(' 'WHERE' ValueExpression_EDIT RightParenthesisOrError
 | 'FILTER' '(' 'WHERE' ValueExpression 'CURSOR' RightParenthesisOrError
   {
     parser.suggestValueExpressionKeywords($4);
   }
 ;

OptionalOverClause
 :
 | OverClause
 ;

OverClause
 : 'OVER' RegularOrBacktickedIdentifier
 | 'OVER' WindowExpression
 ;

OverClause_EDIT
 : 'OVER' WindowExpression_EDIT
 ;
