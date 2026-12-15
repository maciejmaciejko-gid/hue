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

// Flink 2.2 ALTER statements (see flink_syntax.md)

DataDefinition
 : AlterStatement
 ;

DataDefinition_EDIT
 : AlterStatement_EDIT
 ;

AlterStatement
 : AlterTableLeftSide AlterTableAction
 | AlterViewLeftSide 'RENAME' 'TO' RegularOrBacktickedIdentifier
 | AlterViewLeftSide 'AS' CommitLocations QuerySpecification
 | 'ALTER' 'DATABASE' DatabaseIdentifier 'SET' ParenthesizedPropertyAssignmentList
   {
     parser.addDatabaseLocation(@3, [ { name: $3 } ]);
   }
 | 'ALTER' 'CATALOG' RegularOrBacktickedIdentifier AlterCatalogAction
 | 'ALTER' OptionalTemporary 'FUNCTION' AlterFunctionRightPart
 | 'ALTER' TemporarySystem 'FUNCTION' AlterFunctionRightPart
 | 'ALTER' 'MODEL' OptionalIfExists SchemaQualifiedObjectName AlterModelAction
 ;

AlterStatement_EDIT
 : 'ALTER' 'TABLE' OptionalIfExists 'CURSOR'
   {
     if (!$3) {
       parser.suggestKeywords(['IF EXISTS']);
     }
     parser.suggestTables({ onlyTables: true });
     parser.suggestDatabases({ appendDot: true });
   }
 | 'ALTER' 'TABLE' OptionalIfExists_EDIT
 | 'ALTER' 'TABLE' OptionalIfExists SchemaQualifiedTableIdentifier_EDIT
   {
     if (parser.yy.result.suggestTables) {
       parser.yy.result.suggestTables.onlyTables = true;
     }
   }
 | AlterTableLeftSide 'CURSOR'
   {
     parser.suggestKeywords(['ADD', 'DROP', 'MODIFY', 'RENAME', 'RENAME TO', 'RESET', 'SET']);
   }
 | AlterTableLeftSide AlterTableAction_EDIT
 | 'ALTER' 'VIEW' 'CURSOR'
   {
     parser.suggestTables({ onlyViews: true });
     parser.suggestDatabases({ appendDot: true });
   }
 | 'ALTER' 'VIEW' SchemaQualifiedTableIdentifier_EDIT
   {
     if (parser.yy.result.suggestTables) {
       parser.yy.result.suggestTables.onlyViews = true;
     }
   }
 | AlterViewLeftSide 'CURSOR'
   {
     parser.suggestKeywords(['AS', 'RENAME TO']);
   }
 | AlterViewLeftSide 'RENAME' 'CURSOR'
   {
     parser.suggestKeywords(['TO']);
   }
 | AlterViewLeftSide 'AS' CommitLocations 'CURSOR'
   {
     parser.suggestKeywords(['SELECT']);
   }
 | AlterViewLeftSide 'AS' CommitLocations QuerySpecification_EDIT
 | 'ALTER' 'DATABASE' DatabaseIdentifier_EDIT
 | 'ALTER' 'DATABASE' DatabaseIdentifier 'CURSOR'
   {
     parser.addDatabaseLocation(@3, [ { name: $3 } ]);
     parser.suggestKeywords(['SET']);
   }
 | 'ALTER' 'CATALOG' RegularOrBacktickedIdentifier 'CURSOR'
   {
     parser.suggestKeywords(['COMMENT', 'RESET', 'SET']);
   }
 | 'ALTER' OptionalTemporary 'FUNCTION' AlterFunctionRightPart_EDIT
 | 'ALTER' TemporarySystem 'FUNCTION' AlterFunctionRightPart_EDIT
 | 'ALTER' 'MODEL' OptionalIfExists 'CURSOR'
   {
     if (!$3) {
       parser.suggestKeywords(['IF EXISTS']);
     }
   }
 | 'ALTER' 'MODEL' OptionalIfExists_EDIT
 | 'ALTER' 'MODEL' OptionalIfExists SchemaQualifiedObjectName 'CURSOR'
   {
     parser.suggestKeywords(['RENAME TO', 'RESET', 'SET']);
   }
 | 'ALTER' 'MODEL' OptionalIfExists SchemaQualifiedObjectName 'RENAME' 'CURSOR'
   {
     parser.suggestKeywords(['TO']);
   }
 ;

AlterTableLeftSide
 : 'ALTER' 'TABLE' OptionalIfExists SchemaQualifiedTableIdentifier
   {
     parser.addTablePrimary($4);
   }
 ;

AlterTableAction
 : 'ADD' SchemaComponent
 | 'ADD' '(' SchemaComponentList ')'
 | 'ADD' OptionalIfNotExists AddPartitionList
 | 'ADD' 'DISTRIBUTION' DistributionRightPart
 | 'MODIFY' SchemaComponent
 | 'MODIFY' '(' SchemaComponentList ')'
 | 'MODIFY' 'DISTRIBUTION' DistributionRightPart
 // DROP WATERMARK and DROP DISTRIBUTION parse as DROP ColumnIdentifier: WATERMARK and DISTRIBUTION
 // are non-reserved keywords, so both forms are accepted without a separate (conflicting) rule.
 | 'DROP' ColumnIdentifier
 | 'DROP' ParenthesizedColumnList
 | 'DROP' 'PRIMARY' 'KEY'
 | 'DROP' 'CONSTRAINT' RegularOrBacktickedIdentifier
 | 'DROP' OptionalIfExists DropPartitionList
 | 'RENAME' ColumnIdentifier 'TO' RegularOrBacktickedIdentifier
 | 'RENAME' 'TO' RegularOrBacktickedIdentifier
 | 'SET' ParenthesizedPropertyAssignmentList
 | 'RESET' ParenthesizedPropertyKeyList
 ;

AlterTableAction_EDIT
 : 'ADD' 'CURSOR'
   {
     parser.suggestKeywords(['CONSTRAINT', 'DISTRIBUTION', 'IF NOT EXISTS PARTITION', 'PARTITION', 'PRIMARY KEY',
       'WATERMARK FOR']);
   }
 | 'ADD' SchemaComponent_EDIT
   {
     if ($2 && $2.columnNameBeforeCursor === 'distribution') {
       parser.suggestKeywords($2.keywords.concat(parser.getDistributionKeywords()));
     }
   }
 | 'ADD' '(' SchemaComponentList_EDIT RightParenthesisOrError
 | 'ADD' OptionalIfNotExists_EDIT
 | 'ADD' OptionalIfNotExists AddPartitionList_EDIT
 | 'ADD' 'DISTRIBUTION' DistributionRightPartTail_EDIT
 | 'MODIFY' 'CURSOR'
   {
     parser.suggestColumns();
     parser.suggestKeywords(['CONSTRAINT', 'DISTRIBUTION', 'PRIMARY KEY', 'WATERMARK FOR']);
   }
 | 'MODIFY' SchemaComponent_EDIT
   {
     if ($2 && $2.columnNameBeforeCursor === 'distribution') {
       parser.suggestKeywords($2.keywords.concat(parser.getDistributionKeywords()));
     }
   }
 | 'MODIFY' '(' SchemaComponentList_EDIT RightParenthesisOrError
 | 'MODIFY' 'DISTRIBUTION' DistributionRightPartTail_EDIT
 | 'DROP' 'CURSOR'
   {
     parser.suggestColumns();
     parser.suggestKeywords(['CONSTRAINT', 'DISTRIBUTION', 'IF EXISTS PARTITION', 'PARTITION', 'PRIMARY KEY',
       'WATERMARK']);
   }
 | 'DROP' ParenthesizedColumnList_EDIT
 | 'DROP' 'PRIMARY' 'CURSOR'
   {
     parser.suggestKeywords(['KEY']);
   }
 | 'DROP' OptionalIfExists_EDIT
 | 'DROP' OptionalIfExists DropPartitionList_EDIT
 | 'RENAME' 'CURSOR'
   {
     parser.suggestColumns();
     parser.suggestKeywords(['TO']);
   }
 | 'RENAME' ColumnIdentifier 'CURSOR'
   {
     parser.suggestKeywords(['TO']);
   }
 ;

SchemaComponentList
 : SchemaComponent
 | SchemaComponentList ',' SchemaComponent
 ;

SchemaComponentList_EDIT
 : SchemaComponent_EDIT
 | SchemaComponent_EDIT ',' SchemaComponentList
 | SchemaComponentList ',' SchemaComponent_EDIT
 | SchemaComponentList ',' SchemaComponent_EDIT ',' SchemaComponentList
 | 'CURSOR'
   {
     parser.suggestKeywords(['CONSTRAINT', 'PRIMARY KEY', 'WATERMARK FOR']);
   }
 | SchemaComponentList ',' 'CURSOR'
   {
     parser.suggestKeywords(['CONSTRAINT', 'PRIMARY KEY', 'WATERMARK FOR']);
   }
 ;

SchemaComponent
 : ColumnDefinition OptionalColumnPosition
 | TableConstraint
 | WatermarkDefinition
 ;

SchemaComponent_EDIT
 : ColumnDefinition_EDIT  -> $1
 | ColumnDefinition OptionalColumnPosition 'CURSOR'
   {
     parser.suggestKeywords(parser.getColumnDefinitionKeywords($1, !$2));
   }
 | ColumnDefinition 'AFTER' 'CURSOR'
   {
     parser.suggestColumns();
   }
 | TableConstraint_EDIT
 | WatermarkDefinition_EDIT
 | 'WATERMARK' 'FOR' 'CURSOR'
   {
     parser.suggestColumns();
   }
 ;

OptionalColumnPosition
 :
 | 'FIRST'                      -> true
 | 'AFTER' ColumnIdentifier     -> true
 ;

AddPartitionList
 : PartitionDefinition
 | AddPartitionList PartitionDefinition
 ;

AddPartitionList_EDIT
 : PartitionSpec_EDIT
 | AddPartitionList PartitionSpec_EDIT
 | AddPartitionList 'CURSOR'
   {
     parser.suggestKeywords(['PARTITION', 'WITH']);
   }
 ;

PartitionDefinition
 : PartitionSpec OptionalWithProperties
 ;

DropPartitionList
 : PartitionSpec
 | DropPartitionList ',' PartitionSpec
 ;

DropPartitionList_EDIT
 : PartitionSpec_EDIT
 | DropPartitionList ',' PartitionSpec_EDIT
 | DropPartitionList ',' 'CURSOR'
   {
     parser.suggestKeywords(['PARTITION']);
   }
 ;

AlterViewLeftSide
 : 'ALTER' 'VIEW' SchemaQualifiedTableIdentifier
 ;

AlterCatalogAction
 : 'SET' ParenthesizedPropertyAssignmentList
 | 'RESET' ParenthesizedPropertyKeyList
 | Comment
 ;

AlterFunctionRightPart
 : OptionalIfExists SchemaQualifiedObjectName 'AS' QuotedValue OptionalLanguage
 ;

AlterFunctionRightPart_EDIT
 : OptionalIfExists 'CURSOR'
   {
     if (!$1) {
       parser.suggestKeywords(['IF EXISTS']);
     }
   }
 | OptionalIfExists_EDIT
 | OptionalIfExists SchemaQualifiedObjectName 'CURSOR'
   {
     parser.suggestKeywords(['AS']);
   }
 | OptionalIfExists SchemaQualifiedObjectName 'AS' QuotedValue OptionalLanguage 'CURSOR'
   {
     if (!$5) {
       parser.suggestKeywords(['LANGUAGE']);
     }
   }
 | OptionalIfExists SchemaQualifiedObjectName 'AS' QuotedValue OptionalLanguage_EDIT
 ;

AlterModelAction
 : 'SET' ParenthesizedPropertyAssignmentList
 | 'RESET' ParenthesizedPropertyKeyList
 | 'RENAME' 'TO' RegularOrBacktickedIdentifier
 ;
