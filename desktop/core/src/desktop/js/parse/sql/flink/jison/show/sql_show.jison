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

// Flink 2.2 SHOW statements (see flink_syntax.md)

DataDefinition
 : ShowStatement
 ;

DataDefinition_EDIT
 : ShowStatement_EDIT
 ;

ShowStatement
 : 'SHOW' 'CATALOGS' OptionalShowLike
 | 'SHOW' 'CURRENT' 'CATALOG'
 | 'SHOW' 'CURRENT' 'DATABASE'
 | 'SHOW' 'CREATE' 'CATALOG' RegularOrBacktickedIdentifier
 | 'SHOW' 'DATABASES' OptionalShowFromCatalog OptionalShowLike
 | 'SHOW' ShowObjectsInDatabase OptionalShowFromDatabase OptionalShowLike
 | 'SHOW' 'CREATE' ShowCreateTableOrView SchemaQualifiedTableIdentifier
   {
     parser.addTablePrimary($4);
   }
 | 'SHOW' 'CREATE' 'MODEL' SchemaQualifiedObjectName
 | 'SHOW' 'COLUMNS' FromOrIn SchemaQualifiedTableIdentifier OptionalShowLike
   {
     parser.addTablePrimary($4);
   }
 | 'SHOW' 'PARTITIONS' SchemaQualifiedTableIdentifier OptionalPartitionSpec
   {
     parser.addTablePrimary($3);
   }
 | 'SHOW' 'MODULES'
 | 'SHOW' 'FULL' 'MODULES'
 | 'SHOW' 'JARS'
 | 'SHOW' 'JOBS'
 ;

ShowStatement_EDIT
 : 'SHOW' 'CURSOR'
   {
     parser.suggestKeywords(['CATALOGS', 'COLUMNS', 'CREATE CATALOG', 'CREATE MATERIALIZED TABLE', 'CREATE MODEL',
       'CREATE TABLE', 'CREATE VIEW', 'CURRENT CATALOG', 'CURRENT DATABASE', 'DATABASES', 'FULL MODULES', 'FUNCTIONS',
       'JARS', 'JOBS', 'MATERIALIZED TABLES', 'MODELS', 'MODULES', 'PARTITIONS', 'PROCEDURES', 'TABLES', 'USER FUNCTIONS',
       'VIEWS']);
   }
 | 'SHOW' 'CURRENT' 'CURSOR'
   {
     parser.suggestKeywords(['CATALOG', 'DATABASE']);
   }
 | 'SHOW' 'CREATE' 'CURSOR'
   {
     parser.suggestKeywords(['CATALOG', 'MATERIALIZED TABLE', 'MODEL', 'TABLE', 'VIEW']);
   }
 | 'SHOW' 'CREATE' 'MATERIALIZED' 'CURSOR'
   {
     parser.suggestKeywords(['TABLE']);
   }
 | 'SHOW' 'MATERIALIZED' 'CURSOR'
   {
     parser.suggestKeywords(['TABLES']);
   }
 | 'SHOW' 'USER' 'CURSOR'
   {
     parser.suggestKeywords(['FUNCTIONS']);
   }
 | 'SHOW' 'FULL' 'CURSOR'
   {
     parser.suggestKeywords(['MODULES']);
   }
 | 'SHOW' 'CATALOGS' 'CURSOR'
   {
     parser.suggestKeywords(parser.getShowLikeKeywords(true));
   }
 | 'SHOW' 'CATALOGS' OptionalShowLike_EDIT
 | 'SHOW' 'DATABASES' OptionalShowFromCatalog 'CURSOR'
   {
     var keywords = parser.getShowLikeKeywords(true);
     if (!$3) {
       keywords = ['FROM', 'IN'].concat(keywords);
     }
     parser.suggestKeywords(keywords);
   }
 | 'SHOW' 'DATABASES' OptionalShowFromCatalog OptionalShowLike_EDIT
 | 'SHOW' ShowObjectsInDatabase OptionalShowFromDatabase 'CURSOR'
   {
     var keywords = parser.getShowLikeKeywords($2.ilike);
     if (!$3) {
       keywords = ['FROM', 'IN'].concat(keywords);
     }
     parser.suggestKeywords(keywords);
   }
 | 'SHOW' ShowObjectsInDatabase FromOrIn 'CURSOR'
   {
     parser.suggestDatabases();
   }
 | 'SHOW' ShowObjectsInDatabase FromOrIn PartialBacktickedIdentifier
   {
     parser.suggestDatabases();
   }
 | 'SHOW' ShowObjectsInDatabase OptionalShowFromDatabase OptionalShowLike_EDIT
 | 'SHOW' 'CREATE' ShowCreateTableOrView 'CURSOR'
   {
     parser.suggestTables($3);
     parser.suggestDatabases({ appendDot: true });
   }
 | 'SHOW' 'CREATE' ShowCreateTableOrView SchemaQualifiedTableIdentifier_EDIT
   {
     if (parser.yy.result.suggestTables) {
       Object.assign(parser.yy.result.suggestTables, $3);
     }
   }
 | 'SHOW' 'COLUMNS' 'CURSOR'
   {
     parser.suggestKeywords(['FROM', 'IN']);
   }
 | 'SHOW' 'COLUMNS' FromOrIn 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | 'SHOW' 'COLUMNS' FromOrIn SchemaQualifiedTableIdentifier_EDIT
 | 'SHOW' 'COLUMNS' FromOrIn SchemaQualifiedTableIdentifier 'CURSOR'
   {
     parser.addTablePrimary($4);
     parser.suggestKeywords(parser.getShowLikeKeywords(false));
   }
 | 'SHOW' 'COLUMNS' FromOrIn SchemaQualifiedTableIdentifier OptionalShowLike_EDIT
   {
     parser.addTablePrimary($4);
   }
 | 'SHOW' 'PARTITIONS' 'CURSOR'
   {
     parser.suggestTables({ onlyTables: true });
     parser.suggestDatabases({ appendDot: true });
   }
 | 'SHOW' 'PARTITIONS' SchemaQualifiedTableIdentifier_EDIT
   {
     if (parser.yy.result.suggestTables) {
       parser.yy.result.suggestTables.onlyTables = true;
     }
   }
 | 'SHOW' 'PARTITIONS' SchemaQualifiedTableIdentifier 'CURSOR'
   {
     parser.addTablePrimary($3);
     parser.suggestKeywords(['PARTITION']);
   }
 | 'SHOW' 'PARTITIONS' SchemaQualifiedTableIdentifier PartitionSpec_EDIT
   {
     parser.addTablePrimary($3);
   }
 ;

// Objects listed per database, ilike tells if ILIKE is supported
ShowObjectsInDatabase
 : 'TABLES'                   -> { ilike: false }
 | 'VIEWS'                    -> { ilike: false }
 | 'MATERIALIZED' 'TABLES'    -> { ilike: false }
 | 'FUNCTIONS'                -> { ilike: true }
 | 'USER' 'FUNCTIONS'         -> { ilike: true }
 | 'PROCEDURES'               -> { ilike: true }
 | 'MODELS'                   -> { ilike: true }
 ;

ShowCreateTableOrView
 : 'TABLE'                    -> { onlyTables: true }
 | 'VIEW'                     -> { onlyViews: true }
 | 'MATERIALIZED' 'TABLE'     -> { onlyTables: true }
 ;

OptionalShowFromCatalog
 :
 | FromOrIn RegularOrBacktickedIdentifier  -> true
 ;

OptionalShowFromDatabase
 :
 | FromOrIn DatabaseIdentifier
   {
     parser.addDatabaseLocation(@2, [ { name: $2 } ]);
     $$ = true;
   }
 | FromOrIn RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier  -> true
 ;

OptionalShowLike
 :
 | LikeOrILike QuotedValue          -> true
 | 'NOT' LikeOrILike QuotedValue    -> true
 ;

OptionalShowLike_EDIT
 : 'NOT' 'CURSOR'
   {
     parser.suggestKeywords(['ILIKE', 'LIKE']);
   }
 ;

LikeOrILike
 : 'LIKE'
 | 'ILIKE'
 ;
