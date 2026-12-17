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

// Flink 2.2 materialized tables
//
//   CREATE MATERIALIZED TABLE [[catalog_name.]db_name.]table_name [([CONSTRAINT name] PRIMARY KEY (...) NOT ENFORCED)]
//     [COMMENT '...'] [DISTRIBUTED ...] [PARTITIONED BY (...)] [WITH (...)] [FRESHNESS = INTERVAL '...' unit]
//     [REFRESH_MODE = { CONTINUOUS | FULL }] AS query
//   ALTER MATERIALIZED TABLE table_name { SUSPEND | RESUME [WITH (...)] | REFRESH [PARTITION (...)] | AS query
//     | SET FRESHNESS = INTERVAL '...' unit | SET REFRESH_MODE = { CONTINUOUS | FULL } | SET (...) | RESET (...)
//     | { ADD | MODIFY } DISTRIBUTION ... | DROP DISTRIBUTION }
//   DROP MATERIALIZED TABLE [IF EXISTS] table_name

DataDefinition
 : CreateMaterializedTable
 | AlterMaterializedTable
 | DropMaterializedTable
 ;

DataDefinition_EDIT
 : CreateMaterializedTable_EDIT
 | AlterMaterializedTable_EDIT
 | DropMaterializedTable_EDIT
 ;

CreateMaterializedTable
 : CreateMaterializedTableLeftPart OptionalMaterializedTableConstraint TableOptions OptionalFreshness OptionalRefreshMode
   'AS' CommitLocations QuerySpecification
 ;

CreateMaterializedTable_EDIT
 : 'CREATE' 'MATERIALIZED' 'CURSOR'
   {
     parser.suggestKeywords(['TABLE']);
   }
 | 'CREATE' 'MATERIALIZED' 'TABLE' 'CURSOR'
   {
     parser.suggestDatabases({ appendDot: true });
   }
 | 'CREATE' 'MATERIALIZED' 'TABLE' SchemaQualifiedObjectName_EDIT
 | CreateMaterializedTableLeftPart '(' 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords(['CONSTRAINT', 'PRIMARY KEY']);
   }
 | CreateMaterializedTableLeftPart '(' TableConstraint_EDIT RightParenthesisOrError
 | CreateMaterializedTableLeftPart OptionalMaterializedTableConstraint TableOptions_EDIT
 | CreateMaterializedTableLeftPart OptionalMaterializedTableConstraint TableOptions OptionalFreshness OptionalRefreshMode
   'CURSOR'
   {
     parser.suggestMaterializedTableKeywords($3, $4, $5);
   }
 | CreateMaterializedTableLeftPart OptionalMaterializedTableConstraint TableOptions Freshness_EDIT
 | CreateMaterializedTableLeftPart OptionalMaterializedTableConstraint TableOptions OptionalFreshness RefreshMode_EDIT
 | CreateMaterializedTableLeftPart OptionalMaterializedTableConstraint TableOptions OptionalFreshness OptionalRefreshMode
   'AS' CommitLocations 'CURSOR'
   {
     parser.suggestKeywords(['SELECT', 'VALUES', 'WITH']);
   }
 | CreateMaterializedTableLeftPart OptionalMaterializedTableConstraint TableOptions OptionalFreshness OptionalRefreshMode
   'AS' CommitLocations QuerySpecification_EDIT
 ;

CreateMaterializedTableLeftPart
 : 'CREATE' 'MATERIALIZED' 'TABLE' SchemaQualifiedObjectName
   {
     parser.addNewTableLocation(@4, $4);
   }
 ;

OptionalMaterializedTableConstraint
 :
 | '(' TableConstraint ')'
 ;

OptionalFreshness
 :
 | Freshness
 ;

Freshness
 : 'FRESHNESS' '=' IntervalLiteral  -> true
 ;

Freshness_EDIT
 : 'FRESHNESS' 'CURSOR'
   {
     parser.suggestKeywords(['=']);
   }
 | 'FRESHNESS' '=' 'CURSOR'
   {
     parser.suggestKeywords(['INTERVAL']);
   }
 | 'FRESHNESS' '=' IntervalLiteral_EDIT
 ;

OptionalRefreshMode
 :
 | RefreshMode
 ;

RefreshMode
 : 'REFRESH_MODE' '=' 'CONTINUOUS'  -> true
 | 'REFRESH_MODE' '=' 'FULL'        -> true
 ;

RefreshMode_EDIT
 : 'REFRESH_MODE' 'CURSOR'
   {
     parser.suggestKeywords(['=']);
   }
 | 'REFRESH_MODE' '=' 'CURSOR'
   {
     parser.suggestKeywords(['CONTINUOUS', 'FULL']);
   }
 ;

AlterMaterializedTable
 : AlterMaterializedTableLeftPart AlterMaterializedTableAction
 ;

AlterMaterializedTable_EDIT
 : 'ALTER' 'MATERIALIZED' 'CURSOR'
   {
     parser.suggestKeywords(['TABLE']);
   }
 | 'ALTER' 'MATERIALIZED' 'TABLE' 'CURSOR'
   {
     parser.suggestTables({ onlyTables: true });
     parser.suggestDatabases({ appendDot: true });
   }
 | 'ALTER' 'MATERIALIZED' 'TABLE' SchemaQualifiedTableIdentifier_EDIT
   {
     if (parser.yy.result.suggestTables) {
       parser.yy.result.suggestTables.onlyTables = true;
     }
   }
 | AlterMaterializedTableLeftPart 'CURSOR'
   {
     parser.suggestKeywords(['ADD DISTRIBUTION', 'AS', 'DROP DISTRIBUTION', 'MODIFY DISTRIBUTION', 'REFRESH', 'RESET',
       'RESUME', 'SET', 'SUSPEND']);
   }
 | AlterMaterializedTableLeftPart AlterMaterializedTableAction_EDIT
 ;

AlterMaterializedTableLeftPart
 : 'ALTER' 'MATERIALIZED' 'TABLE' SchemaQualifiedTableIdentifier
   {
     parser.addTablePrimary($4);
   }
 ;

AlterMaterializedTableAction
 : 'SUSPEND'
 | 'RESUME' OptionalWithProperties
 | 'REFRESH' OptionalPartitionSpec
 | 'SET' Freshness
 | 'SET' RefreshMode
 | 'SET' ParenthesizedPropertyAssignmentList
 | 'RESET' ParenthesizedPropertyKeyList
 | 'ADD' 'DISTRIBUTION' DistributionRightPart
 | 'MODIFY' 'DISTRIBUTION' DistributionRightPart
 | 'DROP' 'DISTRIBUTION'
 | 'AS' CommitLocations QuerySpecification
 ;

AlterMaterializedTableAction_EDIT
 : 'RESUME' 'CURSOR'
   {
     parser.suggestKeywords(['WITH']);
   }
 | 'REFRESH' 'CURSOR'
   {
     parser.suggestKeywords(['PARTITION']);
   }
 | 'REFRESH' PartitionSpec_EDIT
 | 'SET' 'CURSOR'
   {
     parser.suggestKeywords(['FRESHNESS', 'REFRESH_MODE']);
   }
 | 'SET' Freshness_EDIT
 | 'SET' RefreshMode_EDIT
 | 'ADD' 'CURSOR'
   {
     parser.suggestKeywords(['DISTRIBUTION']);
   }
 | 'ADD' 'DISTRIBUTION' DistributionRightPart_EDIT
 | 'MODIFY' 'CURSOR'
   {
     parser.suggestKeywords(['DISTRIBUTION']);
   }
 | 'MODIFY' 'DISTRIBUTION' DistributionRightPart_EDIT
 | 'DROP' 'CURSOR'
   {
     parser.suggestKeywords(['DISTRIBUTION']);
   }
 | 'AS' CommitLocations 'CURSOR'
   {
     parser.suggestKeywords(['SELECT', 'VALUES', 'WITH']);
   }
 | 'AS' CommitLocations QuerySpecification_EDIT
 ;

DropMaterializedTable
 : 'DROP' 'MATERIALIZED' 'TABLE' OptionalIfExists SchemaQualifiedTableIdentifier
   {
     parser.addTablePrimary($5);
   }
 ;

DropMaterializedTable_EDIT
 : 'DROP' 'MATERIALIZED' 'CURSOR'
   {
     parser.suggestKeywords(['TABLE']);
   }
 | 'DROP' 'MATERIALIZED' 'TABLE' OptionalIfExists 'CURSOR'
   {
     if (!$4) {
       parser.suggestKeywords(['IF EXISTS']);
     }
     parser.suggestTables({ onlyTables: true });
     parser.suggestDatabases({ appendDot: true });
   }
 | 'DROP' 'MATERIALIZED' 'TABLE' OptionalIfExists_EDIT
 | 'DROP' 'MATERIALIZED' 'TABLE' OptionalIfExists SchemaQualifiedTableIdentifier_EDIT
   {
     if (parser.yy.result.suggestTables) {
       parser.yy.result.suggestTables.onlyTables = true;
     }
   }
 ;
