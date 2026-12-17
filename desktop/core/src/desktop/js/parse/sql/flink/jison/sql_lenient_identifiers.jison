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

// Autocomplete only: reserved keywords of Flink that are accepted as identifiers without backticks, the statement can still
// be completed that way. The syntax parser rejects them as Flink does.

NonReservedKeyword
 : 'BEGIN'
 | 'BINARY'
 | 'BUCKETS'
 | 'BYTES'
 | 'CATALOGS'
 | 'CONTINUOUS'
 | 'DATABASES'
 | 'DAY'
 | 'DISTRIBUTED'
 | 'DISTRIBUTION'
 | 'EXTENDED'
 | 'FRESHNESS'
 | 'FUNCTIONS'
 | 'HASH'
 | 'HOUR'
 | 'ILIKE'
 | 'LANGUAGE'
 | 'LOCAL'
 | 'MATERIALIZED'
 | 'MINUTE'
 | 'MODELS'
 | 'MODIFY'
 | 'MODULES'
 | 'MONTH'
 | 'PROCEDURES'
 | 'REFRESH'
 | 'REFRESH_MODE'
 | 'RENAME'
 | 'RESET'
 | 'RESUME'
 | 'SCALA'
 | 'SECOND'
 | 'SQL'
 | 'STATEMENT'
 | 'SUSPEND'
 | 'SYSTEM'
 | 'TABLES'
 | 'TIMESTAMP_LTZ'
 | 'USER'
 | 'VARBINARY'
 | 'VIEWS'
 | 'WATERMARK'
 | 'WATERMARKS'
 | 'WITHOUT'
 | 'YEAR'
 ;

ArbitraryFunctionName
 : 'DATE'
 | 'TIME'
 ;

// The clauses of MATCH_RECOGNIZE in any order, the cursor can be between them
MatchRecognizeClauses
 : MatchRecognizeClause                        -> [ $1 ]
 | MatchRecognizeClauses MatchRecognizeClause  -> $1.concat([ $2 ])
 ;

MatchRecognizeClauses_EDIT
 : MatchRecognizePosition_EDIT
 | MatchRecognizePosition_EDIT MatchRecognizeClauses  -> $1.concat($2)
 ;

MatchRecognizePosition_EDIT
 : 'CURSOR'
   {
     parser.suggestMatchRecognizeKeywords([]);
     $$ = [];
   }
 | MatchRecognizeClauses 'CURSOR'
   {
     parser.suggestMatchRecognizeKeywords($1);
     $$ = $1;
   }
 | MatchRecognizeClause_EDIT                        -> [ $1 ]
 | MatchRecognizeClauses MatchRecognizeClause_EDIT  -> $1.concat([ $2 ])
 ;
