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
// Flink 2.2 job statements, STOP JOB '<job_id>' [WITH SAVEPOINT [WITH DRAIN]], see also SHOW JOBS and DESCRIBE JOB

NonReservedKeyword
 : 'DRAIN'
 | 'STOP'
 ;

DataManipulation
 : StopJobStatement
 ;

DataManipulation_EDIT
 : StopJobStatement_EDIT
 ;

StopJobStatement
 : 'STOP' 'JOB' QuotedValue
 | 'STOP' 'JOB' QuotedValue 'WITH' 'SAVEPOINT'
 | 'STOP' 'JOB' QuotedValue 'WITH' 'SAVEPOINT' 'WITH' 'DRAIN'
 ;

StopJobStatement_EDIT
 : 'STOP' 'CURSOR'
   {
     parser.suggestKeywords(['JOB']);
   }
 | 'STOP' 'JOB' QuotedValue 'CURSOR'
   {
     parser.suggestKeywords(['WITH SAVEPOINT']);
   }
 | 'STOP' 'JOB' QuotedValue 'WITH' 'CURSOR'
   {
     parser.suggestKeywords(['SAVEPOINT']);
   }
 | 'STOP' 'JOB' QuotedValue 'WITH' 'SAVEPOINT' 'CURSOR'
   {
     parser.suggestKeywords(['WITH DRAIN']);
   }
 | 'STOP' 'JOB' QuotedValue 'WITH' 'SAVEPOINT' 'WITH' 'CURSOR'
   {
     parser.suggestKeywords(['DRAIN']);
   }
 ;
