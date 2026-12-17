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
// Flink 2.2 session statements
//
// SET, SET 'key' = 'value', SET key = value, RESET, RESET 'key', RESET key
// USE [catalog_name.]db_name, USE CATALOG catalog_name

DataDefinition
 : SetStatement
 | ResetStatement
 | UseStatement
 ;

DataDefinition_EDIT
 : UseStatement_EDIT
 ;

SetStatement
 : 'SET'
 | 'SET' ConfigurationKey '=' ConfigurationValue
 ;

ResetStatement
 : 'RESET'
 | 'RESET' ConfigurationKey
 ;

ConfigurationKey
 : QuotedValue
 | UnquotedConfigurationKey
 ;

// Flink also accepts keys and values without quotes, e.g. SET execution.runtime-mode = batch
UnquotedConfigurationKey
 : UnquotedConfigurationWord
 | UnquotedConfigurationKey '.' UnquotedConfigurationWord
 | UnquotedConfigurationKey '-' UnquotedConfigurationWord
 ;

UnquotedConfigurationWord
 : RegularIdentifier
 | '<flink>RESERVED'
 | 'CURRENT'
 | 'DATE'
 | 'FILTER'
 | 'INTERVAL'
 | 'LIMIT'
 | 'MAP'
 | 'PARTITION'
 | 'RANGE'
 | 'TABLE'
 | 'TIME'
 | 'TIMESTAMP'
 ;

ConfigurationValue
 : QuotedValue
 | UnquotedConfigurationValue
 ;

UnquotedConfigurationValue
 : UnquotedConfigurationValuePart
 | UnquotedConfigurationValue UnquotedConfigurationValuePart
 ;

UnquotedConfigurationValuePart
 : UnquotedConfigurationWord
 | 'UNSIGNED_INTEGER'
 | 'TRUE'
 | 'FALSE'
 | 'NULL'
 | '.'
 | '-'
 | ':'
 | ','
 | 'ARITHMETIC_OPERATOR'
 ;

UseStatement
 : 'USE' RegularOrBacktickedIdentifier
   {
     if (! parser.yy.cursorFound) {
       parser.yy.result.useDatabase = $2;
     }
   }
 // The databases of another catalog aren't known here
 | 'USE' RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier
 | 'USE' 'CATALOG' RegularOrBacktickedIdentifier
 ;

UseStatement_EDIT
 : 'USE' 'CURSOR'
   {
     parser.suggestDatabases();
     parser.suggestKeywords(['CATALOG']);
   }
 | 'USE' PartialBacktickedIdentifier
   {
     parser.suggestDatabases();
   }
 | 'USE' RegularOrBacktickedIdentifier 'CURSOR'
   {
     parser.yy.result.useDatabase = $2;
   }
 ;
