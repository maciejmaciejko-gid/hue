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

// Interval literals, e.g. INTERVAL '5' SECOND or INTERVAL '1 10' DAY TO HOUR, commonly used in WATERMARK definitions
// and window table-valued functions

NonReservedKeyword
 : 'DAYS'
 | 'HOURS'
 | 'MINUTES'
 | 'MONTHS'
 | 'QUARTER'
 | 'SECONDS'
 | 'WEEK'
 | 'YEARS'
 ;

NonParenthesizedValueExpressionPrimary
 : IntervalLiteral  -> { types: ['INTERVAL'] }
 ;

NonParenthesizedValueExpressionPrimary_EDIT
 : IntervalLiteral_EDIT  -> { types: ['INTERVAL'] }
 ;

IntervalLiteral
 : 'INTERVAL' OptionalIntervalSign IntervalValue IntervalUnit OptionalIntervalPrecision %prec INTERVAL_WITHOUT_RANGE
 | 'INTERVAL' OptionalIntervalSign IntervalValue IntervalUnit OptionalIntervalPrecision 'TO' IntervalUnit OptionalIntervalPrecision
 ;

OptionalIntervalSign
 :
 | '-'
 | 'ARITHMETIC_OPERATOR'
 ;

IntervalValue
 : QuotedValue
 | 'UNSIGNED_INTEGER'
 ;

// DAY(3) or SECOND(3, 2)
OptionalIntervalPrecision
 :
 | '(' 'UNSIGNED_INTEGER' ')'
 | '(' 'UNSIGNED_INTEGER' ',' 'UNSIGNED_INTEGER' ')'
 ;

IntervalLiteral_EDIT
 : 'INTERVAL' OptionalIntervalSign IntervalValue 'CURSOR'
   {
     parser.suggestKeywords(['DAY', 'HOUR', 'MINUTE', 'MONTH', 'SECOND', 'YEAR']);
   }
 | 'INTERVAL' OptionalIntervalSign IntervalValue IntervalUnit OptionalIntervalPrecision 'TO' 'CURSOR'
   {
     parser.suggestKeywords(['DAY', 'HOUR', 'MINUTE', 'MONTH', 'SECOND']);
   }
 ;

// Flink accepts the plural forms as well, e.g. INTERVAL '10' MINUTES
IntervalUnit
 : 'DAY'
 | 'DAYS'
 | 'HOUR'
 | 'HOURS'
 | 'MINUTE'
 | 'MINUTES'
 | 'MONTH'
 | 'MONTHS'
 | 'SECOND'
 | 'QUARTER'
 | 'QUARTERS'
 | 'SECONDS'
 | 'WEEK'
 | 'WEEKS'
 | 'YEAR'
 | 'YEARS'
 ;
