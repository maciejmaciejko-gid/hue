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

// Flink 2.2 DROP statements (see flink_syntax.md)

DataDefinition
 : DropStatement
 ;

DataDefinition_EDIT
 : DropStatement_EDIT
 ;

DropStatement
 : 'DROP' OptionalTemporary DropTableOrView OptionalIfExists SchemaQualifiedTableIdentifier
   {
     parser.addTablePrimary($5);
   }
 | 'DROP' OptionalTemporary 'MODEL' OptionalIfExists SchemaQualifiedObjectName
 | 'DROP' OptionalTemporary 'FUNCTION' OptionalIfExists SchemaQualifiedObjectName
 | 'DROP' TemporarySystem 'FUNCTION' OptionalIfExists SchemaQualifiedObjectName
 | 'DROP' 'DATABASE' OptionalIfExists DatabaseIdentifier OptionalRestrictOrCascade
   {
     parser.addDatabaseLocation(@4, [ { name: $4 } ]);
   }
 | 'DROP' 'CATALOG' OptionalIfExists RegularOrBacktickedIdentifier
 ;

DropStatement_EDIT
 : 'DROP' OptionalTemporary DropTableOrView OptionalIfExists 'CURSOR'
   {
     if (!$4) {
       parser.suggestKeywords(['IF EXISTS']);
     }
     parser.suggestTables($3);
     parser.suggestDatabases({ appendDot: true });
   }
 | 'DROP' OptionalTemporary DropTableOrView OptionalIfExists_EDIT
 | 'DROP' OptionalTemporary DropTableOrView OptionalIfExists SchemaQualifiedTableIdentifier_EDIT
   {
     if (parser.yy.result.suggestTables) {
       Object.assign(parser.yy.result.suggestTables, $3);
     }
   }
 | 'DROP' OptionalTemporary DropTableOrView OptionalIfExists_EDIT SchemaQualifiedTableIdentifier
 | 'DROP' OptionalTemporary 'MODEL' OptionalIfExists 'CURSOR'
   {
     if (!$4) {
       parser.suggestKeywords(['IF EXISTS']);
     }
   }
 | 'DROP' OptionalTemporary 'MODEL' OptionalIfExists_EDIT
 | 'DROP' OptionalTemporary 'FUNCTION' OptionalIfExists 'CURSOR'
   {
     if (!$4) {
       parser.suggestKeywords(['IF EXISTS']);
     }
   }
 | 'DROP' OptionalTemporary 'FUNCTION' OptionalIfExists_EDIT
 | 'DROP' TemporarySystem 'FUNCTION' OptionalIfExists 'CURSOR'
   {
     if (!$4) {
       parser.suggestKeywords(['IF EXISTS']);
     }
   }
 | 'DROP' TemporarySystem 'FUNCTION' OptionalIfExists_EDIT
 | 'DROP' 'DATABASE' OptionalIfExists 'CURSOR'
   {
     if (!$3) {
       parser.suggestKeywords(['IF EXISTS']);
     }
     parser.suggestDatabases();
   }
 | 'DROP' 'DATABASE' OptionalIfExists_EDIT
 | 'DROP' 'DATABASE' OptionalIfExists PartialBacktickedIdentifier
   {
     parser.suggestDatabases();
   }
 | 'DROP' 'DATABASE' OptionalIfExists DatabaseIdentifier 'CURSOR'
   {
     parser.addDatabaseLocation(@4, [ { name: $4 } ]);
     parser.suggestKeywords(['CASCADE', 'RESTRICT']);
   }
 | 'DROP' 'CATALOG' OptionalIfExists 'CURSOR'
   {
     if (!$3) {
       parser.suggestKeywords(['IF EXISTS']);
     }
   }
 | 'DROP' 'CATALOG' OptionalIfExists_EDIT
 ;

DropTableOrView
 : 'TABLE'  -> { onlyTables: true }
 | 'VIEW'   -> { onlyViews: true }
 ;

OptionalRestrictOrCascade
 :
 | 'RESTRICT'
 | 'CASCADE'
 ;
