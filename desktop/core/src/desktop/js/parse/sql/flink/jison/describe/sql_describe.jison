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

// Flink 2.2 DESCRIBE statements (see flink_syntax.md)

DataDefinition
 : DescribeStatement
 ;

DataDefinition_EDIT
 : DescribeStatement_EDIT
 ;

DescribeStatement
 : DescribeKeyword SchemaQualifiedTableIdentifier
   {
     parser.addTablePrimary($2);
   }
 // DESCRIBE catalog.db.table, Hue only knows the databases and tables of the current catalog so the table isn't
 // added as a table primary.
 | DescribeKeyword 'EXTENDED' SchemaQualifiedTableIdentifier
   {
     parser.addTablePrimary($3);
   }
 | DescribeKeyword 'DATABASE' QualifiedDatabaseName
 | DescribeKeyword 'DATABASE' 'EXTENDED' QualifiedDatabaseName
 | DescribeKeyword 'CATALOG' RegularOrBacktickedIdentifier
 | DescribeKeyword 'CATALOG' 'EXTENDED' RegularOrBacktickedIdentifier
 | DescribeKeyword 'FUNCTION' SchemaQualifiedObjectName
 | DescribeKeyword 'FUNCTION' 'EXTENDED' SchemaQualifiedObjectName
 | DescribeKeyword 'MODEL' SchemaQualifiedObjectName
 | DescribeKeyword 'MODEL' 'EXTENDED' SchemaQualifiedObjectName
 | DescribeKeyword 'JOB' QuotedValue
 ;

DescribeStatement_EDIT
 : DescribeKeyword 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
     parser.suggestKeywords(['CATALOG', 'DATABASE', 'EXTENDED', 'FUNCTION', 'JOB', 'MODEL']);
   }
 | DescribeKeyword SchemaQualifiedTableIdentifier_EDIT
 | DescribeKeyword 'EXTENDED' 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | DescribeKeyword 'EXTENDED' SchemaQualifiedTableIdentifier_EDIT
 | DescribeKeyword 'DATABASE' 'CURSOR'
   {
     parser.suggestDatabases();
     parser.suggestKeywords(['EXTENDED']);
   }
 | DescribeKeyword 'DATABASE' 'EXTENDED' 'CURSOR'
   {
     parser.suggestDatabases();
   }
 | DescribeKeyword 'DATABASE' SchemaQualifiedObjectName_EDIT
 | DescribeKeyword 'CATALOG' 'CURSOR'
   {
     parser.suggestKeywords(['EXTENDED']);
   }
 | DescribeKeyword 'CATALOG' 'EXTENDED' 'CURSOR'
 | DescribeKeyword 'FUNCTION' 'CURSOR'
   {
     parser.suggestKeywords(['EXTENDED']);
   }
 | DescribeKeyword 'FUNCTION' 'EXTENDED' 'CURSOR'
 | DescribeKeyword 'MODEL' 'CURSOR'
   {
     parser.suggestKeywords(['EXTENDED']);
   }
 | DescribeKeyword 'MODEL' 'EXTENDED' 'CURSOR'
 ;

// EXTENDED is a non-reserved keyword, so it is spelled out instead of an empty OptionalExtended:
// that would have to be reduced before the parser knows whether EXTENDED is the keyword or a name.
DescribeKeyword
 : 'DESCRIBE'
 | 'DESC'
 ;
