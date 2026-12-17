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

// Flink data types, e.g. INT, TIMESTAMP(3), ARRAY<STRING NOT NULL>, MAP<STRING, INT>, MULTISET<INT>,
// ROW<`a` INT NOT NULL 'description', b ARRAY<STRING>>, ROW(a INT), INT ARRAY, RAW('class', 'snapshot'),
// STRUCTURED<'class', a INT>. INTEGER, NUMERIC, DEC, REAL and CHARACTER are aliases that are handled by the lexer.

NonReservedKeyword
 : 'ZONE'
 ;

PrimitiveType
 : 'BINARY' OptionalTypeLength
 | 'BYTES'
 | 'DATE'
 | 'TIME' OptionalTypeLength
 | 'TIME' OptionalTypeLength 'WITHOUT' 'TIME' 'ZONE'
 | 'TIMESTAMP' '(' 'UNSIGNED_INTEGER' ')'
 | 'TIMESTAMP' OptionalTypeLength 'WITHOUT' 'TIME' 'ZONE'
 | 'TIMESTAMP' OptionalTypeLength 'WITH' 'LOCAL' 'TIME' 'ZONE'
 | IntervalType
 | 'TIMESTAMP_LTZ' OptionalTypeLength
 | 'VARBINARY' OptionalTypeLength
 | 'VARIANT'
 | 'DOUBLE' 'PRECISION'
 | 'CHAR' 'VARYING' OptionalTypeLength
 | 'RAW' '(' QuotedValue ',' QuotedValue ')'
 ;

// INTERVAL YEAR [(p)] [TO MONTH], INTERVAL DAY [(p1)] [TO SECOND [(p2)]] etc.
IntervalType
 : 'INTERVAL' IntervalTypeUnit OptionalTypeLength
 | 'INTERVAL' IntervalTypeUnit OptionalTypeLength 'TO' IntervalTypeUnit OptionalTypeLength
 ;

IntervalType_EDIT
 : 'INTERVAL' 'CURSOR'
   {
     parser.suggestKeywords(['DAY', 'HOUR', 'MINUTE', 'MONTH', 'SECOND', 'YEAR']);
   }
 | 'INTERVAL' IntervalTypeUnit OptionalTypeLength 'TO' 'CURSOR'
   {
     parser.suggestKeywords(['HOUR', 'MINUTE', 'MONTH', 'SECOND']);
   }
 ;

IntervalTypeUnit
 : 'YEAR'
 | 'MONTH'
 | 'DAY'
 | 'HOUR'
 | 'MINUTE'
 | 'SECOND'
 ;

ColumnDataType
 : PrimitiveType
 | ArrayType
 | MapType
 | RowType
 | MultisetType
 | StructuredType
 | ColumnDataType 'ARRAY'
 | ColumnDataType 'MULTISET'
 ;

ColumnDataType_EDIT
 : IntervalType_EDIT
 | ArrayType_EDIT
 | MapType_EDIT
 | RowType_EDIT
 | MultisetType_EDIT
 ;

OptionalTypeNullability
 :
 | 'NOT' 'NULL'  -> 'NOT NULL'
 | 'NULL'
 ;

ArrayType
 : 'ARRAY' '<' ColumnDataType OptionalTypeNullability '>'
 ;

ArrayType_EDIT
 : 'ARRAY' '<' AnyCursor GreaterThanOrError
   {
     parser.suggestKeywords(parser.getColumnDataTypeKeywords());
   }
 | 'ARRAY' '<' ColumnDataType_EDIT GreaterThanOrError
 | 'ARRAY' '<' ColumnDataType OptionalTypeNullability 'CURSOR' GreaterThanOrError
   {
     if (!$4) {
       parser.suggestKeywords(['NOT NULL']);
     }
   }
 ;

MapType
 : 'MAP' '<' ColumnDataType OptionalTypeNullability ',' ColumnDataType OptionalTypeNullability '>'
 ;

MapType_EDIT
 : 'MAP' '<' AnyCursor GreaterThanOrError
   {
     parser.suggestKeywords(parser.getColumnDataTypeKeywords());
   }
 | 'MAP' '<' ColumnDataType_EDIT GreaterThanOrError
 | 'MAP' '<' ColumnDataType OptionalTypeNullability ',' AnyCursor GreaterThanOrError
   {
     parser.suggestKeywords(parser.getColumnDataTypeKeywords());
   }
 | 'MAP' '<' ColumnDataType OptionalTypeNullability ',' ColumnDataType_EDIT GreaterThanOrError
 ;

RowType
 : 'ROW' '<' RowFieldList '>'
 | 'ROW' '(' RowFieldList ')'
 | 'EMPTY_ROW_TYPE'
 ;

StructuredType
 : 'STRUCTURED' '<' QuotedValue '>'
 | 'STRUCTURED' '<' QuotedValue ',' RowFieldList '>'
 ;

RowType_EDIT
 : 'ROW' '<' RowFieldList_EDIT GreaterThanOrError
 | 'ROW' '(' RowFieldList_EDIT RightParenthesisOrError
 ;

RowFieldList
 : RowField
 | RowFieldList ',' RowField
 ;

RowFieldList_EDIT
 : RowField_EDIT
 | RowField_EDIT ',' RowFieldList
 | RowFieldList ',' RowField_EDIT
 | RowFieldList ',' RowField_EDIT ',' RowFieldList
 ;

RowField
 : RegularOrBacktickedIdentifier ColumnDataType OptionalTypeNullability OptionalRowFieldDescription
 ;

RowField_EDIT
 : RegularOrBacktickedIdentifier AnyCursor
   {
     parser.suggestKeywords(parser.getColumnDataTypeKeywords());
   }
 | RegularOrBacktickedIdentifier ColumnDataType_EDIT
 | RegularOrBacktickedIdentifier ColumnDataType OptionalTypeNullability 'CURSOR'
   {
     if (!$3) {
       parser.suggestKeywords(['NOT NULL']);
     }
   }
 | RegularOrBacktickedIdentifier ColumnDataType 'NOT' 'CURSOR'
   {
     parser.suggestKeywords(['NULL']);
   }
 ;

OptionalRowFieldDescription
 :
 | QuotedValue
 ;

MultisetType
 : 'MULTISET' '<' ColumnDataType OptionalTypeNullability '>'
 ;

MultisetType_EDIT
 : 'MULTISET' '<' AnyCursor GreaterThanOrError
   {
     parser.suggestKeywords(parser.getColumnDataTypeKeywords());
   }
 | 'MULTISET' '<' ColumnDataType_EDIT GreaterThanOrError
 ;

GreaterThanOrError
 : '>'
 | error
 ;
