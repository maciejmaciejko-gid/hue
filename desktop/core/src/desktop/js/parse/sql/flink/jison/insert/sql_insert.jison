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

// Flink 2.2 INSERT statements (see flink_syntax.md)
//
// [EXECUTE] INSERT { INTO | OVERWRITE } [db_name.]table_name [PARTITION (...)] [(column_list)] { select | VALUES ... }
// EXECUTE STATEMENT SET BEGIN insert_statement; ... END;
//
// Statements are split at ';' before parsing, the statements of a statement set are therefore handled one by one:
// "EXECUTE STATEMENT SET BEGIN" is followed by the first INSERT and the set is closed by a separate "END" statement
// (see sql_statement_set_end.jison).

DataManipulation
 : InsertStatement
 | 'EXECUTE' 'STATEMENT' 'SET' 'BEGIN' InsertStatement
 ;

DataManipulation_EDIT
 : InsertStatement_EDIT
 | 'EXECUTE' 'CURSOR'
   {
     parser.suggestKeywords(['INSERT INTO', 'INSERT OVERWRITE', 'STATEMENT SET BEGIN']);
   }
 | 'EXECUTE' 'STATEMENT' 'CURSOR'
   {
     parser.suggestKeywords(['SET BEGIN']);
   }
 | 'EXECUTE' 'STATEMENT' 'SET' 'CURSOR'
   {
     parser.suggestKeywords(['BEGIN']);
   }
 | 'EXECUTE' 'STATEMENT' 'SET' 'BEGIN' 'CURSOR'
   {
     parser.suggestKeywords(['INSERT INTO', 'INSERT OVERWRITE']);
   }
 | 'EXECUTE' 'STATEMENT' 'SET' 'BEGIN' InsertStatement_EDIT
 ;

InsertStatement
 : InsertStatementBody
 | 'EXECUTE' InsertStatementBody
 ;

InsertStatement_EDIT
 : InsertStatementBody_EDIT
 | 'EXECUTE' InsertStatementBody_EDIT
 ;

InsertStatementBody
 : InsertTarget InsertSource
 ;

InsertStatementBody_EDIT
 : 'INSERT' 'CURSOR'
   {
     parser.suggestKeywords(['INTO', 'OVERWRITE']);
   }
 | InsertTarget_EDIT
 | InsertTarget 'CURSOR'
   {
     var keywords = [];
     if (!$1.partition && !$1.columns) {
       keywords.push('PARTITION');
     }
     keywords.push('SELECT', 'VALUES', 'WITH');
     parser.suggestKeywords(keywords);
   }
 | InsertTarget InsertSource_EDIT
 | InsertTarget_EDIT InsertSource
 ;

InsertTarget
 : InsertIntoOrOverwrite SchemaQualifiedTableIdentifier OptionalPartitionSpec OptionalParenthesizedColumnList
   {
     $2.owner = 'insert';
     parser.addTablePrimary($2);
     $$ = { table: $2, partition: !!$3, columns: !!$4 };
   }
 ;

InsertTarget_EDIT
 : InsertIntoOrOverwrite 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | InsertIntoOrOverwrite SchemaQualifiedTableIdentifier_EDIT OptionalPartitionSpec OptionalParenthesizedColumnList
 | InsertIntoOrOverwrite SchemaQualifiedTableIdentifier PartitionSpec_EDIT OptionalParenthesizedColumnList
   {
     $2.owner = 'insert';
     parser.addTablePrimary($2);
     if (parser.yy.result.suggestColumns) {
       parser.yy.result.suggestColumns.owner = 'insert';
     }
   }
 | InsertIntoOrOverwrite SchemaQualifiedTableIdentifier OptionalPartitionSpec ParenthesizedColumnList_EDIT
   {
     $2.owner = 'insert';
     parser.addTablePrimary($2);
     if (parser.yy.result.suggestColumns) {
       parser.yy.result.suggestColumns.owner = 'insert';
     }
   }
 ;

InsertIntoOrOverwrite
 : 'INSERT' 'INTO'
 | 'INSERT' 'OVERWRITE'
 ;

InsertSource
 : 'VALUES' InsertValuesList
 | CommitLocations QuerySpecification
 ;

InsertSource_EDIT
 : CommitLocations QuerySpecification_EDIT
 ;

InsertValuesList
 : ParenthesizedRowValuesList
 | InsertValuesList ',' ParenthesizedRowValuesList
 ;

ParenthesizedRowValuesList
 : '(' InValueList ')'
 ;
