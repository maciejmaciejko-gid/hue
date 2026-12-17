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
// Flink 2.2 EXPLAIN and compiled plans
//
// EXPLAIN [ PLAN FOR | detail [, ...] ] { query | INSERT ... | EXECUTE ... | CREATE TABLE ... AS ... | REPLACE TABLE ... AS ... }
// COMPILE PLAN '<file>' [IF NOT EXISTS] FOR INSERT ...
// COMPILE AND EXECUTE PLAN '<file>' FOR INSERT ...
// EXECUTE PLAN '<file>'
// EXECUTE query

NonReservedKeyword
 : 'CHANGELOG_MODE'
 | 'COMPILE'
 | 'ESTIMATED_COST'
 | 'JSON_EXECUTION_PLAN'
 | 'PLAN'
 | 'PLAN_ADVICE'
 ;

DataManipulation
 : ExplainStatement
 | CompilePlanStatement
 | ExecuteQueryStatement
 | 'EXECUTE' 'PLAN' QuotedValue
 ;

DataManipulation_EDIT
 : ExplainStatement_EDIT
 | CompilePlanStatement_EDIT
 | 'EXECUTE' QuerySpecification_EDIT
 ;

ExecuteQueryStatement
 : 'EXECUTE' QuerySpecification
 ;

ExplainStatement
 : 'EXPLAIN' OptionalExplainDetails ExplainableStatement
 ;

ExplainStatement_EDIT
 : 'EXPLAIN' OptionalExplainDetails 'CURSOR'
   {
     var keywords = ['CREATE TABLE', 'EXECUTE', 'INSERT INTO', 'INSERT OVERWRITE', 'REPLACE TABLE', 'SELECT', 'WITH'];
     if (!$2) {
       keywords.push('CHANGELOG_MODE', 'ESTIMATED_COST', 'JSON_EXECUTION_PLAN', 'PLAN FOR', 'PLAN_ADVICE');
     }
     parser.suggestKeywords(keywords);
   }
 | 'EXPLAIN' 'PLAN' 'CURSOR'
   {
     parser.suggestKeywords(['FOR']);
   }
 | 'EXPLAIN' ExplainDetailList ',' 'CURSOR'
   {
     parser.suggestKeywords(['CHANGELOG_MODE', 'ESTIMATED_COST', 'JSON_EXECUTION_PLAN', 'PLAN_ADVICE'].filter(function (detail) {
       return $2.indexOf(detail) === -1;
     }));
   }
 | 'EXPLAIN' OptionalExplainDetails ExplainableStatement_EDIT
 ;

OptionalExplainDetails
 :
 | 'PLAN' 'FOR'
 | ExplainDetailList
 ;

ExplainDetailList
 : ExplainDetail                        -> [$1.toUpperCase()]
 | ExplainDetailList ',' ExplainDetail  -> $1.concat([$3.toUpperCase()])
 ;

ExplainDetail
 : 'CHANGELOG_MODE'
 | 'ESTIMATED_COST'
 | 'JSON_EXECUTION_PLAN'
 | 'PLAN_ADVICE'
 ;

ExplainableStatement
 : QuerySpecification
 | InsertStatement
 | ExecuteQueryStatement
 | CreateTableStatement
 ;

ExplainableStatement_EDIT
 : QuerySpecification_EDIT
 | InsertStatement_EDIT
 | 'EXECUTE' QuerySpecification_EDIT
 | CreateTableStatement_EDIT
 ;

CompilePlanStatement
 : CompilePlanLeftPart InsertStatementBody
 ;

CompilePlanStatement_EDIT
 : 'COMPILE' 'CURSOR'
   {
     parser.suggestKeywords(['AND EXECUTE PLAN', 'PLAN']);
   }
 | 'COMPILE' 'AND' 'CURSOR'
   {
     parser.suggestKeywords(['EXECUTE PLAN']);
   }
 | 'COMPILE' 'AND' 'EXECUTE' 'CURSOR'
   {
     parser.suggestKeywords(['PLAN']);
   }
 | 'COMPILE' 'AND' 'EXECUTE' 'PLAN' QuotedValue 'CURSOR'
   {
     parser.suggestKeywords(['FOR']);
   }
 | 'COMPILE' 'PLAN' QuotedValue OptionalIfNotExists 'CURSOR'
   {
     parser.suggestKeywords($4 ? ['FOR'] : ['FOR', 'IF NOT EXISTS']);
   }
 | 'COMPILE' 'PLAN' QuotedValue OptionalIfNotExists_EDIT
 | CompilePlanLeftPart 'CURSOR'
   {
     parser.suggestKeywords(['INSERT INTO', 'INSERT OVERWRITE']);
   }
 | CompilePlanLeftPart InsertStatementBody_EDIT
 ;

CompilePlanLeftPart
 : 'COMPILE' 'PLAN' QuotedValue OptionalIfNotExists 'FOR'
 | 'COMPILE' 'AND' 'EXECUTE' 'PLAN' QuotedValue 'FOR'
 ;
