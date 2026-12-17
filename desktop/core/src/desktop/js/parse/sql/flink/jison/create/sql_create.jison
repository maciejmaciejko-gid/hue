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

// Flink 2.2 CREATE statements (see flink_syntax.md)

DataDefinition
 : CreateTableStatement
 | CreateCatalogStatement
 | CreateDatabaseStatement
 | CreateViewStatement
 | CreateFunctionStatement
 | CreateModelStatement
 ;

DataDefinition_EDIT
 : CreateTableStatement_EDIT
 | CreateCatalogStatement_EDIT
 | CreateDatabaseStatement_EDIT
 | CreateViewStatement_EDIT
 | CreateFunctionStatement_EDIT
 | CreateModelStatement_EDIT
 ;

// CREATE TABLE, CREATE TABLE AS SELECT (CTAS), [CREATE OR] REPLACE TABLE AS SELECT (RTAS)

CreateTableStatement
 : CreateTableLeftPart OptionalTableSchema TableOptions OptionalLikeOrAsSelect
 ;

CreateTableStatement_EDIT
 : CreateTableLeftPart_EDIT
 | CreateTableLeftPart TableSchema_EDIT
 | CreateTableLeftPart OptionalTableSchema TableOptions_EDIT
 | CreateTableLeftPart OptionalTableSchema TableOptions 'CURSOR'
   {
     var keywords = [];
     if (!$3.comment && !$3.distributed && !$3.partitioned && !$3.with) {
       keywords.push('COMMENT');
     }
     if (!$3.distributed && !$3.partitioned && !$3.with) {
       keywords.push('DISTRIBUTED BY', 'DISTRIBUTED INTO');
     }
     if ($3.distributed && !$3.distributed.buckets && !$3.partitioned && !$3.with) {
       keywords.push('INTO');
     }
     if (!$3.partitioned && !$3.with) {
       keywords.push('PARTITIONED BY');
     }
     if (!$3.with) {
       keywords.push('WITH');
     }
     keywords.push('AS');
     if ($2 && !$1.replace) {
       keywords.push('LIKE');
     }
     parser.suggestKeywords(keywords);
   }
 | CreateTableLeftPart OptionalTableSchema TableOptions LikeOrAsSelect_EDIT
 ;

CreateTableLeftPart
 : 'CREATE' 'TABLE' OptionalIfNotExists SchemaQualifiedObjectName
   {
     parser.addNewTableLocation(@4, $4);
     $$ = { replace: false };
   }
 | 'CREATE' 'TEMPORARY' 'TABLE' OptionalIfNotExists SchemaQualifiedObjectName
   {
     parser.addNewTableLocation(@5, $5);
     $$ = { replace: false, temporary: true };
   }
 | 'CREATE' 'OR' 'REPLACE' 'TABLE' SchemaQualifiedObjectName
   {
     parser.addNewTableLocation(@5, $5);
     $$ = { replace: true };
   }
 | 'REPLACE' 'TABLE' OptionalIfNotExists SchemaQualifiedObjectName
   {
     parser.addNewTableLocation(@4, $4);
     $$ = { replace: true };
   }
 | 'REPLACE' 'TEMPORARY' 'TABLE' OptionalIfNotExists SchemaQualifiedObjectName
   {
     parser.addNewTableLocation(@5, $5);
     $$ = { replace: true, temporary: true };
   }
 | 'CREATE' 'OR' 'REPLACE' 'TEMPORARY' 'TABLE' SchemaQualifiedObjectName
   {
     parser.addNewTableLocation(@6, $6);
     $$ = { replace: true, temporary: true };
   }
 ;

CreateTableLeftPart_EDIT
 : 'CREATE' 'TABLE' OptionalIfNotExists 'CURSOR'
   {
     if (!$3) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
     parser.suggestDatabases({ appendDot: true });
   }
 | 'CREATE' 'TABLE' OptionalIfNotExists 'CURSOR' SchemaQualifiedObjectName OptionalTableSchema TableOptions
   OptionalLikeOrAsSelect
   {
     if (!$3) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
   }
 | 'CREATE' 'TEMPORARY' 'TABLE' OptionalIfNotExists 'CURSOR'
   {
     if (!$4) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
     parser.suggestDatabases({ appendDot: true });
   }
 | 'CREATE' 'TEMPORARY' 'TABLE' OptionalIfNotExists 'CURSOR' SchemaQualifiedObjectName OptionalTableSchema
   TableOptions OptionalLikeOrAsSelect
   {
     if (!$4) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
   }
 | 'CREATE' 'TABLE' OptionalIfNotExists_EDIT
 | 'CREATE' 'TEMPORARY' 'TABLE' OptionalIfNotExists_EDIT
 | 'CREATE' 'TEMPORARY' 'TABLE' OptionalIfNotExists SchemaQualifiedObjectName_EDIT
 | 'CREATE' 'TABLE' OptionalIfNotExists SchemaQualifiedObjectName_EDIT
 | 'CREATE' 'OR' 'REPLACE' 'TABLE' SchemaQualifiedObjectName_EDIT
 | 'REPLACE' 'TABLE' OptionalIfNotExists SchemaQualifiedObjectName_EDIT
 ;

OptionalTableSchema
 :
 | '(' TableElementList ')'  -> true
 // CREATE TABLE t (b, a) AS SELECT a, b FROM u, the columns of the query in a different order
 | '(' ColumnList ')'        -> true
 ;

TableSchema_EDIT
 : '(' TableElementList_EDIT RightParenthesisOrError
 ;

TableElementList
 : TableElement
 | TableElementList ',' TableElement
 ;

TableElementList_EDIT
 : TableElement_EDIT
 | TableElement_EDIT ',' TableElementList
 | TableElementList ',' TableElement_EDIT
 | TableElementList ',' TableElement_EDIT ',' TableElementList
 | TableElementList ',' AnyCursor
   {
     parser.suggestKeywords(['CONSTRAINT', 'PRIMARY KEY', 'WATERMARK FOR']);
   }
 | AnyCursor
   {
     parser.suggestKeywords(['CONSTRAINT', 'PRIMARY KEY', 'WATERMARK FOR']);
   }
 ;

TableElement
 : ColumnDefinition
 | WatermarkDefinition
 | TableConstraint
 ;

TableElement_EDIT
 : ColumnDefinition_EDIT
 | ColumnDefinition 'CURSOR'
   {
     parser.suggestKeywords(parser.getColumnDefinitionKeywords($1));
   }
 | WatermarkDefinition_EDIT
 | TableConstraint_EDIT
 ;

// COMMENT, DISTRIBUTED BY/INTO, PARTITIONED BY and WITH, in this order
TableOptions
 : OptionalComment OptionalDistributedBy OptionalPartitionedBy OptionalWithProperties
   {
     $$ = { comment: !!$1, distributed: $2, partitioned: !!$3, with: !!$4 };
   }
 ;

TableOptions_EDIT
 : Comment_EDIT OptionalDistributedBy OptionalPartitionedBy OptionalWithProperties
 | OptionalComment DistributedBy_EDIT OptionalPartitionedBy OptionalWithProperties
 | OptionalComment OptionalDistributedBy PartitionedBy_EDIT OptionalWithProperties
 ;

OptionalDistributedBy
 :
 | 'DISTRIBUTED' DistributionRightPart  -> $2
 ;

DistributedBy_EDIT
 : 'DISTRIBUTED' DistributionRightPart_EDIT
 ;

OptionalPartitionedBy
 :
 | 'PARTITIONED' 'BY' ParenthesizedColumnList  -> true
 ;

PartitionedBy_EDIT
 : 'PARTITIONED' 'CURSOR'
   {
     parser.suggestKeywords(['BY']);
   }
 | 'PARTITIONED' 'BY' ParenthesizedColumnList_EDIT
 ;

OptionalLikeOrAsSelect
 :
 | 'LIKE' SchemaQualifiedTableIdentifier OptionalLikeOptions
   {
     parser.addTablePrimary($2);
   }
 | 'AS' CommitLocations QuerySpecification
 ;

LikeOrAsSelect_EDIT
 : 'LIKE' 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | 'LIKE' SchemaQualifiedTableIdentifier_EDIT
 | 'LIKE' SchemaQualifiedTableIdentifier 'CURSOR'
   {
     parser.addTablePrimary($2);
   }
 | 'LIKE' SchemaQualifiedTableIdentifier LikeOptions_EDIT
   {
     parser.addTablePrimary($2);
   }
 | 'AS' CommitLocations 'CURSOR'
   {
     parser.suggestKeywords(['SELECT', 'VALUES', 'WITH']);
   }
 | 'AS' CommitLocations QuerySpecification_EDIT
 ;

// LIKE source_table (INCLUDING ALL OVERWRITING OPTIONS EXCLUDING PARTITIONS)
OptionalLikeOptions
 :
 | '(' LikeOptionList ')'
 ;

LikeOptions_EDIT
 : '(' LikeOptionList_EDIT RightParenthesisOrError
 ;

LikeOptionList
 : LikeOption
 | LikeOptionList LikeOption
 ;

LikeOptionList_EDIT
 : LikeOption_EDIT
 | LikeOptionList LikeOption_EDIT
 | 'CURSOR'
   {
     parser.suggestKeywords(['EXCLUDING', 'INCLUDING', 'OVERWRITING']);
   }
 | LikeOptionList 'CURSOR'
   {
     parser.suggestKeywords(['EXCLUDING', 'INCLUDING', 'OVERWRITING']);
   }
 ;

LikeOption
 : 'INCLUDING' LikeOptionTarget
 | 'EXCLUDING' LikeOptionTarget
 | 'OVERWRITING' LikeOptionOverwritableTarget
 ;

LikeOption_EDIT
 : 'INCLUDING' 'CURSOR'
   {
     parser.suggestKeywords(['ALL', 'CONSTRAINTS', 'DISTRIBUTION', 'GENERATED', 'METADATA', 'OPTIONS', 'PARTITIONS',
       'WATERMARKS']);
   }
 | 'EXCLUDING' 'CURSOR'
   {
     parser.suggestKeywords(['ALL', 'CONSTRAINTS', 'DISTRIBUTION', 'GENERATED', 'METADATA', 'OPTIONS', 'PARTITIONS',
       'WATERMARKS']);
   }
 | 'OVERWRITING' 'CURSOR'
   {
     parser.suggestKeywords(['GENERATED', 'METADATA', 'OPTIONS', 'WATERMARKS']);
   }
 ;

LikeOptionTarget
 : 'ALL'
 | 'CONSTRAINTS'
 | 'DISTRIBUTION'
 | 'PARTITIONS'
 | LikeOptionOverwritableTarget
 ;

LikeOptionOverwritableTarget
 : 'GENERATED'
 | 'METADATA'
 | 'OPTIONS'
 | 'WATERMARKS'
 ;

// CREATE CATALOG [IF NOT EXISTS] catalog_name [COMMENT '...'] [WITH (...)]

CreateCatalogStatement
 : 'CREATE' 'CATALOG' OptionalIfNotExists RegularOrBacktickedIdentifier OptionalComment OptionalWithProperties
 ;

CreateCatalogStatement_EDIT
 : 'CREATE' 'CATALOG' OptionalIfNotExists 'CURSOR'
   {
     if (!$3) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
   }
 | 'CREATE' 'CATALOG' OptionalIfNotExists_EDIT
 | 'CREATE' 'CATALOG' OptionalIfNotExists RegularOrBacktickedIdentifier OptionalComment 'CURSOR'
   {
     parser.suggestKeywords($5 ? ['WITH'] : ['COMMENT', 'WITH']);
   }
 ;

// CREATE DATABASE [IF NOT EXISTS] db_name [COMMENT '...'] [WITH (...)]

CreateDatabaseStatement
 : 'CREATE' 'DATABASE' OptionalIfNotExists NewDatabaseName OptionalComment OptionalWithProperties
 ;

NewDatabaseName
 : RegularOrBacktickedIdentifier
   {
     parser.addNewDatabaseLocation(@1, [{ name: $1 }]);
   }
 | RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier
 ;

CreateDatabaseStatement_EDIT
 : 'CREATE' 'DATABASE' OptionalIfNotExists 'CURSOR'
   {
     if (!$3) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
   }
 | 'CREATE' 'DATABASE' OptionalIfNotExists 'CURSOR' NewDatabaseName OptionalComment OptionalWithProperties
   {
     if (!$3) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
   }
 | 'CREATE' 'DATABASE' OptionalIfNotExists_EDIT
 | 'CREATE' 'DATABASE' OptionalIfNotExists NewDatabaseName OptionalComment 'CURSOR'
   {
     parser.suggestKeywords($5 ? ['WITH'] : ['COMMENT', 'WITH']);
   }
 ;

// CREATE [TEMPORARY] VIEW [IF NOT EXISTS] view_name [(column_list)] [COMMENT '...'] AS query

CreateViewStatement
 : CreateViewLeftPart OptionalParenthesizedViewColumnList OptionalComment 'AS' CommitLocations QuerySpecification
 ;

CreateViewStatement_EDIT
 : 'CREATE' OptionalTemporary 'VIEW' OptionalIfNotExists 'CURSOR'
   {
     if (!$4) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
     parser.suggestDatabases({ appendDot: true });
   }
 | 'CREATE' OptionalTemporary 'VIEW' OptionalIfNotExists 'CURSOR' SchemaQualifiedObjectName
   OptionalParenthesizedViewColumnList OptionalComment 'AS' QuerySpecification
   {
     if (!$4) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
   }
 | 'CREATE' OptionalTemporary 'VIEW' OptionalIfNotExists_EDIT
 | 'CREATE' OptionalTemporary 'VIEW' OptionalIfNotExists SchemaQualifiedObjectName_EDIT
 | CreateViewLeftPart ParenthesizedViewColumnList_EDIT
 | CreateViewLeftPart OptionalParenthesizedViewColumnList OptionalComment 'CURSOR'
   {
     var keywords = [];
     if (!$2 && !$3) {
       keywords.push('(');
     }
     if (!$3) {
       keywords.push('COMMENT');
     }
     keywords.push('AS');
     parser.suggestKeywords(keywords);
   }
 | CreateViewLeftPart OptionalParenthesizedViewColumnList OptionalComment 'AS' CommitLocations 'CURSOR'
   {
     parser.suggestKeywords(['SELECT', 'VALUES', 'WITH']);
   }
 | CreateViewLeftPart OptionalParenthesizedViewColumnList OptionalComment 'AS' CommitLocations QuerySpecification_EDIT
 ;

CreateViewLeftPart
 : 'CREATE' OptionalTemporary 'VIEW' OptionalIfNotExists SchemaQualifiedObjectName
   {
     parser.addNewTableLocation(@5, $5);
   }
 ;

OptionalParenthesizedViewColumnList
 :
 | ParenthesizedViewColumnList
 ;

ParenthesizedViewColumnList
 : '(' ViewColumnList ')'  -> true
 ;

ParenthesizedViewColumnList_EDIT
 : '(' ViewColumnList_EDIT RightParenthesisOrError
 ;

ViewColumnList
 : ColumnIdentifier OptionalComment
 | ViewColumnList ',' ColumnIdentifier OptionalComment
 ;

ViewColumnList_EDIT
 : ColumnIdentifier OptionalComment 'CURSOR'
   {
     if (!$2) {
       parser.suggestKeywords(['COMMENT']);
     }
   }
 | ViewColumnList ',' ColumnIdentifier OptionalComment 'CURSOR'
   {
     if (!$4) {
       parser.suggestKeywords(['COMMENT']);
     }
   }
 ;

// CREATE [TEMPORARY [SYSTEM]] FUNCTION [IF NOT EXISTS] [db_name.]function_name AS 'identifier'
//   [LANGUAGE JAVA|SCALA|PYTHON|SQL] [USING JAR '<path>' [, JAR '<path>']*] [WITH (...)]

CreateFunctionStatement
 : CreateFunctionLeftPart OptionalIfNotExists SchemaQualifiedObjectName 'AS' QuotedValue OptionalLanguage
   OptionalUsingJars OptionalWithProperties
 ;

CreateFunctionStatement_EDIT
 : CreateFunctionLeftPart OptionalIfNotExists 'CURSOR'
   {
     if (!$2) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
   }
 | CreateFunctionLeftPart OptionalIfNotExists_EDIT
 | CreateFunctionLeftPart OptionalIfNotExists SchemaQualifiedObjectName 'CURSOR'
   {
     parser.suggestKeywords(['AS']);
   }
 | CreateFunctionLeftPart OptionalIfNotExists SchemaQualifiedObjectName 'AS' QuotedValue OptionalLanguage
   OptionalUsingJars 'CURSOR'
   {
     var keywords = [];
     if (!$6 && !$7) {
       keywords.push('LANGUAGE');
     }
     if (!$7) {
       keywords.push('USING JAR');
     }
     keywords.push('WITH');
     parser.suggestKeywords(keywords);
   }
 | CreateFunctionLeftPart OptionalIfNotExists SchemaQualifiedObjectName 'AS' QuotedValue OptionalLanguage_EDIT
 | CreateFunctionLeftPart OptionalIfNotExists SchemaQualifiedObjectName 'AS' QuotedValue OptionalLanguage
   'USING' 'CURSOR'
   {
     parser.suggestKeywords(['JAR']);
   }
 ;

CreateFunctionLeftPart
 : 'CREATE' OptionalTemporary 'FUNCTION'
 | 'CREATE' TemporarySystem 'FUNCTION'
 ;

OptionalUsingJars
 :
 | 'USING' JarList  -> true
 ;

JarList
 : 'JAR' QuotedValue
 | JarList ',' 'JAR' QuotedValue
 ;

// CREATE [TEMPORARY] MODEL [IF NOT EXISTS] [db_name.]model_name [INPUT (...) OUTPUT (...)] [COMMENT '...'] WITH (...)
//   [AS query]

CreateModelStatement
 : CreateModelLeftPart OptionalModelInputOutput OptionalComment WithProperties
 | CreateModelLeftPart OptionalModelInputOutput OptionalComment WithProperties 'AS' CommitLocations QuerySpecification
 ;

CreateModelStatement_EDIT
 : 'CREATE' OptionalTemporary 'MODEL' OptionalIfNotExists 'CURSOR'
   {
     if (!$4) {
       parser.suggestKeywords(['IF NOT EXISTS']);
     }
   }
 | 'CREATE' OptionalTemporary 'MODEL' OptionalIfNotExists_EDIT
 | CreateModelLeftPart OptionalModelInputOutput OptionalComment 'CURSOR'
   {
     var keywords = [];
     if (!$2 && !$3) {
       keywords.push('INPUT');
     }
     if (!$3) {
       keywords.push('COMMENT');
     }
     keywords.push('WITH');
     parser.suggestKeywords(keywords);
   }
 | CreateModelLeftPart OptionalModelInputOutput OptionalComment WithProperties 'CURSOR'
   {
     parser.suggestKeywords(['AS']);
   }
 | CreateModelLeftPart OptionalModelInputOutput OptionalComment WithProperties 'AS' CommitLocations 'CURSOR'
   {
     parser.suggestKeywords(['SELECT', 'VALUES', 'WITH']);
   }
 | CreateModelLeftPart OptionalModelInputOutput OptionalComment WithProperties 'AS' CommitLocations QuerySpecification_EDIT
 | CreateModelLeftPart 'INPUT' ParenthesizedModelColumnList 'CURSOR'
   {
     parser.suggestKeywords(['OUTPUT']);
   }
 | CreateModelLeftPart 'INPUT' ParenthesizedModelColumnList_EDIT
 | CreateModelLeftPart 'INPUT' ParenthesizedModelColumnList 'OUTPUT' ParenthesizedModelColumnList_EDIT
 ;

CreateModelLeftPart
 : 'CREATE' OptionalTemporary 'MODEL' OptionalIfNotExists SchemaQualifiedObjectName
 ;

OptionalModelInputOutput
 :
 | 'INPUT' ParenthesizedModelColumnList 'OUTPUT' ParenthesizedModelColumnList  -> true
 ;

ParenthesizedModelColumnList
 : '(' ModelColumnList ')'
 ;

ParenthesizedModelColumnList_EDIT
 : '(' ModelColumnList_EDIT RightParenthesisOrError
 ;

ModelColumnList
 : ModelColumn
 | ModelColumnList ',' ModelColumn
 ;

ModelColumnList_EDIT
 : ModelColumn_EDIT
 | ModelColumn_EDIT ',' ModelColumnList
 | ModelColumnList ',' ModelColumn_EDIT
 | ModelColumnList ',' ModelColumn_EDIT ',' ModelColumnList
 ;

ModelColumn
 : RegularOrBacktickedIdentifier ColumnDataType OptionalTypeNullability OptionalComment
 ;

ModelColumn_EDIT
 : RegularOrBacktickedIdentifier 'CURSOR'
   {
     parser.suggestKeywords(parser.getColumnDataTypeKeywords());
   }
 | RegularOrBacktickedIdentifier ColumnDataType_EDIT
 ;
