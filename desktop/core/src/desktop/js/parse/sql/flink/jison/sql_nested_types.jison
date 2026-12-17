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

// Flink nested types: ROW, ARRAY, MAP and MULTISET. These are reserved keywords in Flink.

NonStartingToken
 : 'MULTISET'
 | 'UNNEST'
 ;

// Element access of ARRAY and MAP columns, e.g. "SELECT arr[1].field, m['key'].field FROM tbl". The identifier chain
// only keeps the column name, the array item or map value is resolved from the column type by the autocompleter.
//
// This is separate from BasicIdentifierChain as Flink doesn't support the asterisk after an element access, i.e.
// "SELECT col.a.* FROM tbl" is valid but "SELECT arr[1].a.* FROM tbl" is not.
ColumnReference
 : ElementAccessChain
   {
     parser.yy.locations[parser.yy.locations.length - 1].type = 'column';
   }
 ;

ColumnReference_EDIT
 : ElementAccessChain_EDIT
 ;

ColumnOrArbitraryFunctionRef
 : ElementAccessChain
   {
     var lastLoc = parser.yy.locations[parser.yy.locations.length - 1];
     if (lastLoc.type !== 'variable') {
       lastLoc.type = 'column';
     }
     var firstLoc = parser.yy.locations[parser.yy.locations.length - $1.length];
     $$ = { chain: $1, firstLoc: firstLoc, lastLoc: lastLoc }
   }
 ;

ColumnOrArbitraryFunctionRef_EDIT
 : ElementAccessChain_EDIT
 ;

ElementAccessChain
 : RegularOrBacktickedIdentifier ElementAccessList
   {
     $$ = [ { name: $1, keySet: true } ];
     parser.yy.firstChainLocation = parser.addUnknownLocation(@1, $$.concat());
   }
 | BasicIdentifierChain '.' RegularOrBacktickedIdentifier ElementAccessList
   {
     if (parser.yy.firstChainLocation) {
       parser.yy.firstChainLocation.firstInChain = true;
       delete parser.yy.firstChainLocation;
     }
     $1.push({ name: $3, keySet: true });
     parser.addUnknownLocation(@3, $1.concat());
   }
 | ElementAccessChain '.' RegularOrBacktickedIdentifier
   {
     if (parser.yy.firstChainLocation) {
       parser.yy.firstChainLocation.firstInChain = true;
       delete parser.yy.firstChainLocation;
     }
     $1.push({ name: $3 });
     parser.addUnknownLocation(@3, $1.concat());
   }
 | ElementAccessChain '.' RegularOrBacktickedIdentifier ElementAccessList
   {
     if (parser.yy.firstChainLocation) {
       parser.yy.firstChainLocation.firstInChain = true;
       delete parser.yy.firstChainLocation;
     }
     $1.push({ name: $3, keySet: true });
     parser.addUnknownLocation(@3, $1.concat());
   }
 ;

ElementAccessChain_EDIT
 : ElementAccessChain '.' PartialBacktickedOrPartialCursor
   {
     parser.suggestColumns({ identifierChain: $1 });
     $$ = {};
   }
 | ElementAccessChain '.' PartialBacktickedOrPartialCursor '.' BasicIdentifierChain
   {
     parser.suggestColumns({ identifierChain: $1 });
     $$ = {};
   }
 | ElementAccessChain '.' RegularOrBacktickedIdentifier ElementAccessList_EDIT  -> {}
 ;

ElementAccessList
 : '[' ValueExpression ']'
 | ElementAccessList '[' ValueExpression ']'
 ;

BasicIdentifierChain_EDIT
 : RegularOrBacktickedIdentifier ElementAccessList_EDIT                          -> {}
 | BasicIdentifierChain '.' RegularOrBacktickedIdentifier ElementAccessList_EDIT  -> {}
 ;

ElementAccessList_EDIT
 : '[' AnyCursor RightSquareBracketOrError
   {
     parser.valueExpressionSuggest();
   }
 | '[' ValueExpression_EDIT RightSquareBracketOrError
 | ElementAccessList '[' AnyCursor RightSquareBracketOrError
   {
     parser.valueExpressionSuggest();
   }
 | ElementAccessList '[' ValueExpression_EDIT RightSquareBracketOrError
 ;

RightSquareBracketOrError
 : ']'
 | error
 ;

// Value constructors, e.g. ROW(1, 'a'), ARRAY[1, 2], MAP['a', 1], their fields and elements can be accessed, see ResultAccess
ArbitraryFunctionName
 : 'ROW'
 ;

FunctionCall
 : 'ARRAY' SubQueryInParentheses             -> { types: [ 'ARRAY' ] }
 | 'MAP' SubQueryInParentheses               -> { types: [ 'MAP' ] }
 | 'MULTISET' SubQueryInParentheses          -> { types: [ 'MULTISET' ] }
 | 'ARRAY' '[' ValueExpressionList ']'     -> { types: [ 'ARRAY' ] }
 | 'ARRAY' '[' ']'                         -> { types: [ 'ARRAY' ] }
 | 'MAP' '[' ValueExpressionList ']'       -> { types: [ 'MAP' ] }
 | 'MAP' '[' ']'                           -> { types: [ 'MAP' ] }
 | 'MULTISET' '[' ValueExpressionList ']'  -> { types: [ 'MULTISET' ] }
 ;

FunctionCall_EDIT
 : 'ARRAY' SubQueryInParentheses_EDIT     -> { types: [ 'ARRAY' ] }
 | 'MAP' SubQueryInParentheses_EDIT       -> { types: [ 'MAP' ] }
 | 'MULTISET' SubQueryInParentheses_EDIT  -> { types: [ 'MULTISET' ] }
 | 'ARRAY' '[' AnyCursor RightSquareBracketOrError
   {
     parser.valueExpressionSuggest();
     $$ = { types: [ 'ARRAY' ] };
   }
 | 'ARRAY' '[' ValueExpressionList_EDIT RightSquareBracketOrError  -> { types: [ 'ARRAY' ] }
 | 'MAP' '[' AnyCursor RightSquareBracketOrError
   {
     parser.valueExpressionSuggest();
     $$ = { types: [ 'MAP' ] };
   }
 | 'MAP' '[' ValueExpressionList_EDIT RightSquareBracketOrError    -> { types: [ 'MAP' ] }
 | 'MULTISET' '[' AnyCursor RightSquareBracketOrError
   {
     parser.valueExpressionSuggest();
     $$ = { types: [ 'MULTISET' ] };
   }
 | 'MULTISET' '[' ValueExpressionList_EDIT RightSquareBracketOrError  -> { types: [ 'MULTISET' ] }
 ;

// CAST to a nested type, e.g. CAST(x AS ROW<a INT>)
CastFunction
 : 'CAST' '(' ValueExpression 'AS' NestedDataType ')'  -> { types: [ $5 ] }
 ;

CastFunction_EDIT
 : 'CAST' '(' ValueExpression 'AS' NestedDataType_EDIT RightParenthesisOrError  -> { types: [ 'T' ] }
 | 'CAST' '(' ValueExpression_EDIT 'AS' NestedDataType RightParenthesisOrError  -> { types: [ $5 ] }
 ;

NestedDataType
 : ArrayType                  -> 'ARRAY'
 | MapType                    -> 'MAP'
 | RowType                    -> 'ROW'
 | MultisetType               -> 'MULTISET'
 | StructuredType             -> 'STRUCTURED'
 | PrimitiveType 'ARRAY'      -> 'ARRAY'
 | PrimitiveType 'MULTISET'   -> 'MULTISET'
 | NestedDataType 'ARRAY'     -> 'ARRAY'
 | NestedDataType 'MULTISET'  -> 'MULTISET'
 ;

NestedDataType_EDIT
 : ArrayType_EDIT
 | MapType_EDIT
 | RowType_EDIT
 | MultisetType_EDIT
 ;

// Expanding arrays, maps and multisets into rows, e.g. "SELECT * FROM tbl CROSS JOIN UNNEST(tbl.arr) AS u (x)"
TablePrimary
 : 'UNNEST' '(' ValueExpressionList ')' OptionalTableAlias
   {
     $$ = { primary: { unnest: true } };
     parser.addFunctionTablePrimary($5);
     if (!$5) {
       $$.suggestKeywords = ['AS', 'WITH ORDINALITY'];
     }
   }
 | 'UNNEST' '(' ValueExpressionList ')' 'WITH_ORDINALITY' OptionalTableAlias
   {
     $$ = { primary: { unnest: true } };
     parser.addFunctionTablePrimary($6);
     if (!$6) {
       $$.suggestKeywords = ['AS'];
     }
   }
 ;

TablePrimary_EDIT
 : 'UNNEST' '(' AnyCursor RightParenthesisOrError
   {
     parser.valueExpressionSuggest();
   }
 | 'UNNEST' '(' ValueExpressionList_EDIT RightParenthesisOrError
 ;
