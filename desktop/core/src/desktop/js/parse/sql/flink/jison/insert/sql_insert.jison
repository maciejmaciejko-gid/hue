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
// [EXECUTE] INSERT { INTO | OVERWRITE } [[catalog_name.]db_name.]table_name [PARTITION (...)] [(column_list)] query
//
// where the query can be SELECT ..., VALUES ..., TABLE table_name or a query in parentheses.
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
     parser.suggestKeywords(['INSERT INTO', 'INSERT OVERWRITE', 'PLAN', 'SELECT', 'STATEMENT SET BEGIN', 'WITH']);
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
 | InsertTarget InsertColumns InsertSource
 | InsertTarget InsertColumns InsertQueryInParentheses
 | InsertTarget InsertQueryInParentheses
 ;

InsertStatementBody_EDIT
 : 'INSERT' 'CURSOR'
   {
     parser.suggestKeywords(['INTO', 'OVERWRITE']);
   }
 | InsertTarget_EDIT
 | InsertTarget_EDIT InsertColumns
 | InsertTarget 'CURSOR'
   {
     parser.suggestKeywords($1.partition ? ['SELECT', 'VALUES', 'WITH'] : ['PARTITION', 'SELECT', 'VALUES', 'WITH']);
   }
 | InsertTarget InsertColumns 'CURSOR'
   {
     parser.suggestKeywords(['SELECT', 'VALUES', 'WITH']);
   }
 | InsertTarget InsertSource_EDIT
 | InsertTarget InsertColumns InsertSource_EDIT
 | InsertTarget_EDIT InsertSource
 | InsertTarget_EDIT InsertColumns InsertSource
 | InsertTarget InsertColumns_EDIT
 | InsertTarget InsertColumns_EDIT InsertSource
 | InsertTarget '(' CommitLocations SimpleQuerySpecification_EDIT RightParenthesisOrError
 ;

InsertTarget
 : InsertIntoOrOverwrite SchemaQualifiedTableIdentifier OptionalPartitionSpec
   {
     $2.owner = 'insert';
     parser.addTablePrimary($2);
     $$ = { table: $2, partition: !!$3 };
   }
 ;

InsertTarget_EDIT
 : InsertIntoOrOverwrite 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | InsertIntoOrOverwrite SchemaQualifiedTableIdentifier_EDIT OptionalPartitionSpec
 | InsertIntoOrOverwrite SchemaQualifiedTableIdentifier PartitionSpec_EDIT
   {
     $2.owner = 'insert';
     parser.addTablePrimary($2);
     if (parser.yy.result.suggestColumns) {
       parser.yy.result.suggestColumns.owner = 'insert';
     }
   }
 ;

// The columns can be fields of rows, e.g. INSERT INTO t (a, b.c)
InsertColumns
 : ParenthesizedNestedColumnList
 ;

InsertColumns_EDIT
 : ParenthesizedNestedColumnList_EDIT
   {
     if (parser.yy.result.suggestColumns) {
       parser.yy.result.suggestColumns.owner = 'insert';
     }
   }
 ;

InsertQueryInParentheses
 : '(' CommitLocations SimpleQuerySpecification ')'
 ;

InsertIntoOrOverwrite
 : 'INSERT' 'INTO'
 | 'INSERT' 'OVERWRITE'
 ;

InsertSource
 : CommitLocations SimpleQuerySpecification
 | CommitLocations 'TABLE' SchemaQualifiedTableIdentifier
 ;

InsertSource_EDIT
 : CommitLocations SimpleQuerySpecification_EDIT
 | CommitLocations 'TABLE' 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | CommitLocations 'TABLE' SchemaQualifiedTableIdentifier_EDIT
 ;
