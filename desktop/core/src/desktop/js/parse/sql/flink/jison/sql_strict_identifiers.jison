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

// Syntax only: functions with the name of a reserved keyword. In the autocomplete parser these keywords are identifiers, see
// sql_lenient_identifiers.jison.

ArbitraryFunctionName
 : 'DATE'
 | 'TIME'
 ;

SpecialFunction
 : 'HOUR' ArbitraryFunctionRightPart
 | 'MINUTE' ArbitraryFunctionRightPart
 | 'MONTH' ArbitraryFunctionRightPart
 | 'SECOND' ArbitraryFunctionRightPart
 | 'YEAR' ArbitraryFunctionRightPart
 ;

// Ambiguous with ORDER BY | ASC in the autocomplete parser
NonReservedKeyword
 : 'ASC'
 | 'DESC'
 ;

NonParenthesizedValueExpressionPrimary
 : 'USER'  -> { types: [ 'STRING' ] }
 ;

// In the autocomplete parser these are the columns "watermark" and "distribution"
AlterTableAction
 : 'DROP' 'WATERMARK'
 | 'DROP' 'DISTRIBUTION'
 ;

UnquotedConfigurationWord
 : 'LOCAL'
 | 'MATERIALIZED'
 | 'WATERMARK'
 ;

// The units of TIMESTAMPADD and TIMESTAMPDIFF, e.g. TIMESTAMPDIFF(DAY, a, b)
UdfArgument
 : 'DAY'     -> { types: [ 'T' ], text: $1 }
 | 'HOUR'    -> { types: [ 'T' ], text: $1 }
 | 'MINUTE'  -> { types: [ 'T' ], text: $1 }
 | 'MONTH'   -> { types: [ 'T' ], text: $1 }
 | 'SECOND'  -> { types: [ 'T' ], text: $1 }
 | 'YEAR'    -> { types: [ 'T' ], text: $1 }
 ;

MatchRecognizeClauses
 : OptionalMatchPartitionBy OptionalOrderByClause OptionalMeasures OptionalRowsPerMatch OptionalAfterMatch 'MATCH_PATTERN'
   OptionalMatchWithin OptionalPatternSubsets 'DEFINE' PatternVariableDefinitionList
 ;

OptionalMatchPartitionBy
 :
 | 'PARTITION' 'BY' MatchPartitionList
 ;

OptionalMeasures
 :
 | 'MEASURES' MeasureList
 ;

OptionalRowsPerMatch
 :
 | 'ROWS_PER_MATCH'
 ;

OptionalAfterMatch
 :
 | 'AFTER_MATCH'
 ;

OptionalMatchWithin
 :
 | 'MATCH_WITHIN' IntervalLiteral
 ;

OptionalPatternSubsets
 :
 | 'SUBSET' PatternSubsetList
 ;
