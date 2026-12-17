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

// Shared parts of the Flink DDL statements (see flink_syntax.md)

// The non-reserved keywords of Flink, they can be used as identifiers (e.g. column names) without backticks. See
// sql_lenient_identifiers.jison and sql_strict_identifiers.jison for the reserved ones.
NonReservedKeyword
 : 'ADD'
 | 'AFTER'
 | 'CASCADE'
 | 'DATABASE'
 | 'FOLLOWING'
 | 'PRECEDING'
 | 'PURGE'
 | 'SCHEMA'
 | 'UNBOUNDED'
 | 'VIEW'
 | 'CATALOG'
 | 'COLUMNS'
 | 'CONSTRAINTS'
 | 'ENFORCED'
 | 'EXCLUDING'
 | 'FIRST'
 | 'GENERATED'
 | 'INCLUDING'
 | 'INPUT'
 | 'JAR'
 | 'JARS'
 | 'JAVA'
 | 'JOB'
 | 'JOBS'
 | 'KEY'
 | 'METADATA'
 | 'MODEL'
 | 'OPTIONS'
 | 'OUTPUT'
 | 'OVERWRITE'
 | 'OVERWRITING'
 | 'PARTITIONED'
 | 'PARTITIONS'
 | 'PYTHON'
 | 'REPLACE'
 | 'RESTRICT'
 | 'TEMPORARY'
 | 'VIRTUAL'
 ;

DataDefinition_EDIT
 : 'CREATE' 'CURSOR'
   {
     parser.suggestKeywords(['CATALOG', 'DATABASE', 'FUNCTION', 'MATERIALIZED TABLE', 'MODEL', 'OR REPLACE TABLE', 'TABLE', 'TEMPORARY FUNCTION',
       'TEMPORARY MODEL', 'TEMPORARY SYSTEM FUNCTION', 'TEMPORARY TABLE', 'TEMPORARY VIEW', 'VIEW']);
   }
 | 'CREATE' 'TEMPORARY' 'CURSOR'
   {
     parser.suggestKeywords(['FUNCTION', 'MODEL', 'SYSTEM FUNCTION', 'TABLE', 'VIEW']);
   }
 | 'CREATE' 'TEMPORARY' 'SYSTEM' 'CURSOR'
   {
     parser.suggestKeywords(['FUNCTION']);
   }
 | 'CREATE' 'OR' 'CURSOR'
   {
     parser.suggestKeywords(['REPLACE TABLE']);
   }
 | 'CREATE' 'OR' 'REPLACE' 'CURSOR'
   {
     parser.suggestKeywords(['TABLE']);
   }
 | 'REPLACE' 'CURSOR'
   {
     parser.suggestKeywords(['TABLE']);
   }
 | 'DROP' 'CURSOR'
   {
     parser.suggestKeywords(['CATALOG', 'DATABASE', 'FUNCTION', 'MATERIALIZED TABLE', 'MODEL', 'TABLE', 'TEMPORARY FUNCTION', 'TEMPORARY MODEL',
       'TEMPORARY SYSTEM FUNCTION', 'TEMPORARY TABLE', 'TEMPORARY VIEW', 'VIEW']);
   }
 | 'DROP' 'TEMPORARY' 'CURSOR'
   {
     parser.suggestKeywords(['FUNCTION', 'MODEL', 'SYSTEM FUNCTION', 'TABLE', 'VIEW']);
   }
 | 'DROP' 'TEMPORARY' 'SYSTEM' 'CURSOR'
   {
     parser.suggestKeywords(['FUNCTION']);
   }
 | 'ALTER' 'CURSOR'
   {
     parser.suggestKeywords(['CATALOG', 'DATABASE', 'FUNCTION', 'MATERIALIZED TABLE', 'MODEL', 'TABLE', 'TEMPORARY FUNCTION',
       'TEMPORARY SYSTEM FUNCTION', 'VIEW']);
   }
 | 'ALTER' 'TEMPORARY' 'CURSOR'
   {
     parser.suggestKeywords(['FUNCTION', 'SYSTEM FUNCTION']);
   }
 | 'ALTER' 'TEMPORARY' 'SYSTEM' 'CURSOR'
   {
     parser.suggestKeywords(['FUNCTION']);
   }
 ;

OptionalTemporary
 :
 | 'TEMPORARY'  -> true
 ;

// TEMPORARY SYSTEM is only allowed for functions
TemporarySystem
 : 'TEMPORARY' 'SYSTEM'
 ;

// [[catalog_name.]db_name.]object_name of new tables, views and databases or of functions and models
SchemaQualifiedObjectName
 : RegularOrBacktickedIdentifier                                                                       -> [{ name: $1 }]
 | RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier                                     -> [{ name: $1 }, { name: $3 }]
 | RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier  -> [{ name: $1 }, { name: $3 }, { name: $5 }]
 ;

// [catalog_name.]db_name
QualifiedDatabaseName
 : RegularOrBacktickedIdentifier
   {
     parser.addDatabaseLocation(@1, [ { name: $1 } ]);
     $$ = [{ name: $1 }];
   }
 | RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier  -> [{ name: $1 }, { name: $3 }]
 ;

SchemaQualifiedObjectName_EDIT
 : PartialBacktickedIdentifier
   {
     parser.suggestDatabases({ appendDot: true });
   }
 | PartialBacktickedIdentifier '.' RegularOrBacktickedIdentifier
   {
     parser.suggestDatabases();
   }
 ;

OptionalComment
 :
 | Comment
 ;

Comment
 : 'COMMENT' QuotedValue
 ;

Comment_EDIT
 : 'COMMENT' QuotedValue_EDIT
 ;

OptionalWithProperties
 :
 | WithProperties
 ;

WithProperties
 : 'WITH' ParenthesizedPropertyAssignmentList
 ;

ParenthesizedPropertyAssignmentList
 : '(' PropertyAssignmentList ')'
 ;

PropertyAssignmentList
 : PropertyAssignment
 | PropertyAssignmentList ',' PropertyAssignment
 ;

PropertyAssignment
 : QuotedValue '=' PropertyValue
 ;

PropertyValue
 : QuotedValue
 | UnsignedNumericLiteral
 | 'TRUE'
 | 'FALSE'
 ;

// RESET ('key1', 'key2')
ParenthesizedPropertyKeyList
 : '(' PropertyKeyList ')'
 ;

PropertyKeyList
 : QuotedValue
 | PropertyKeyList ',' QuotedValue
 ;

OptionalLanguage
 :
 | 'LANGUAGE' ProgrammingLanguage
 ;

OptionalLanguage_EDIT
 : 'LANGUAGE' 'CURSOR'
   {
     parser.suggestKeywords(['JAVA', 'PYTHON', 'SCALA', 'SQL']);
   }
 ;

ProgrammingLanguage
 : 'JAVA'
 | 'PYTHON'
 | 'SCALA'
 | 'SQL'
 ;

// DISTRIBUTED BY [HASH | RANGE] (columns) [INTO n BUCKETS] | DISTRIBUTED INTO n BUCKETS (or DISTRIBUTION for ALTER)
DistributionRightPart
 : 'BY' OptionalHashOrRange ParenthesizedColumnList OptionalIntoBuckets  -> { buckets: !!$4 }
 | IntoBuckets                                                          -> { buckets: true }
 ;

DistributionRightPart_EDIT
 : 'CURSOR'
   {
     parser.suggestKeywords(parser.getDistributionKeywords());
   }
 | DistributionRightPartTail_EDIT
 ;

// Without the cursor right after DISTRIBUTION, in ALTER TABLE that case is handled by ColumnDefinition_EDIT.
DistributionRightPartTail_EDIT
 : 'BY' 'CURSOR'
   {
     parser.suggestKeywords(['HASH', 'RANGE']);
   }
 | 'BY' OptionalHashOrRange ParenthesizedColumnList_EDIT
 | 'BY' OptionalHashOrRange ParenthesizedColumnList IntoBuckets_EDIT
 | IntoBuckets_EDIT
 ;

OptionalHashOrRange
 :
 | 'HASH'
 | 'RANGE'
 ;

OptionalIntoBuckets
 :
 | IntoBuckets  -> true
 ;

IntoBuckets
 : 'INTO' 'UNSIGNED_INTEGER' 'BUCKETS'
 ;

IntoBuckets_EDIT
 : 'INTO' 'UNSIGNED_INTEGER' 'CURSOR'
   {
     parser.suggestKeywords(['BUCKETS']);
   }
 ;

// Column definitions of CREATE TABLE and ALTER TABLE ADD/MODIFY
ColumnDefinition
 : ColumnIdentifier ColumnDefinitionBody  -> $2
 ;

ColumnDefinitionBody
 : PhysicalOrMetadataColumnBody
 | 'AS' ValueExpression OptionalComment  -> { computed: true, comment: !!$3 }
 ;

// Common edit cases of a column definition, the cursor right after a complete definition is handled by the statements.
ColumnDefinition_EDIT
 : ColumnIdentifier 'CURSOR'
   {
     // WATERMARK and DISTRIBUTION are non-reserved, so 'WATERMARK |' is parsed as a column named watermark.
     var columnName = $1.identifier.name.toLowerCase();
     var keywords = parser.getColumnDataTypeKeywords().concat(['AS']);
     if (columnName === 'watermark') {
       keywords.push('FOR');
     }
     parser.suggestKeywords(keywords);
     $$ = { columnNameBeforeCursor: columnName, keywords: keywords };
   }
 | ColumnIdentifier ColumnDataType_EDIT
 | ColumnIdentifier 'AS' 'CURSOR'
   {
     parser.valueExpressionSuggest();
   }
 | ColumnIdentifier 'AS' ValueExpression_EDIT
 | ColumnIdentifier ColumnDataType 'NOT' 'CURSOR'
   {
     parser.suggestKeywords(['NULL']);
   }
 | ColumnIdentifier ColumnDataType OptionalTypeNullability 'METADATA' 'FROM' 'CURSOR'
 | ColumnIdentifier ColumnDataType OptionalTypeNullability ColumnPrimaryKey_EDIT
 | ColumnIdentifier ColumnDataType OptionalTypeNullability 'CONSTRAINT' RegularOrBacktickedIdentifier ColumnPrimaryKey_EDIT
 | ColumnIdentifier ColumnDataType OptionalTypeNullability 'CONSTRAINT' RegularOrBacktickedIdentifier 'CURSOR'
   {
     parser.suggestKeywords(['PRIMARY KEY NOT ENFORCED']);
   }
 ;

PhysicalOrMetadataColumnBody
 : ColumnDataType OptionalTypeNullability OptionalColumnPrimaryKey OptionalComment
   {
     $$ = { type: $1, nullability: !!$2, primaryKey: !!$3, comment: !!$4 };
   }
 | ColumnDataType OptionalTypeNullability 'METADATA' OptionalMetadataFrom OptionalVirtual OptionalComment
   {
     $$ = { type: $1, metadata: true, metadataFrom: !!$4, virtual: !!$5, comment: !!$6 };
   }
 ;

OptionalColumnPrimaryKey
 :
 | ColumnPrimaryKey
 | 'CONSTRAINT' RegularOrBacktickedIdentifier ColumnPrimaryKey  -> $3
 ;

ColumnPrimaryKey
 : 'PRIMARY' 'KEY' 'NOT' 'ENFORCED'  -> true
 ;

ColumnPrimaryKey_EDIT
 : 'PRIMARY' 'CURSOR'
   {
     parser.suggestKeywords(['KEY NOT ENFORCED']);
   }
 | 'PRIMARY' 'KEY' 'CURSOR'
   {
     parser.suggestKeywords(['NOT ENFORCED']);
   }
 | 'PRIMARY' 'KEY' 'NOT' 'CURSOR'
   {
     parser.suggestKeywords(['ENFORCED']);
   }
 ;

OptionalMetadataFrom
 :
 | 'FROM' QuotedValue  -> true
 ;

OptionalVirtual
 :
 | 'VIRTUAL'  -> true
 ;

// WATERMARK FOR rowtime_column AS expression, the column can be a field of a row
WatermarkDefinition
 : 'WATERMARK' 'FOR' ColumnIdentifier 'AS' ValueExpression
 | 'WATERMARK' 'FOR' NestedColumnIdentifier 'AS' ValueExpression
 ;

// Fields of rows, e.g. a.b
NestedColumnIdentifier
 : ColumnIdentifier '.' DerivedColumnChain
 ;

ParenthesizedNestedColumnList
 : '(' NestedColumnList ')'
 ;

ParenthesizedNestedColumnList_EDIT
 : '(' NestedColumnList_EDIT RightParenthesisOrError
 ;

NestedColumnList
 : DerivedColumnChain
 | NestedColumnList ',' DerivedColumnChain
 ;

NestedColumnList_EDIT
 : NestedColumn_EDIT
 | NestedColumn_EDIT ',' NestedColumnList
 | NestedColumnList ',' NestedColumn_EDIT
 | NestedColumnList ',' NestedColumn_EDIT ',' NestedColumnList
 ;

NestedColumn_EDIT
 : AnyCursor
   {
     parser.suggestColumns();
   }
 | DerivedColumnChain '.' PartialBacktickedIdentifierOrPartialCursor
   {
     parser.suggestColumns({ identifierChain: $1 });
   }
 ;

WatermarkDefinition_EDIT
 // 'WATERMARK' 'CURSOR' is handled by ColumnDefinition_EDIT, WATERMARK being a non-reserved keyword.
 : 'WATERMARK' 'FOR' ColumnIdentifier 'CURSOR'
   {
     parser.suggestKeywords(['AS']);
   }
 | 'WATERMARK' 'FOR' ColumnIdentifier 'AS' 'CURSOR'
   {
     parser.valueExpressionSuggest();
   }
 | 'WATERMARK' 'FOR' ColumnIdentifier 'AS' ValueExpression_EDIT
 ;

// [CONSTRAINT name] PRIMARY KEY (columns) NOT ENFORCED
TableConstraint
 : TablePrimaryKey
 | 'CONSTRAINT' RegularOrBacktickedIdentifier TablePrimaryKey
 ;

TableConstraint_EDIT
 : TablePrimaryKey_EDIT
 | 'CONSTRAINT' RegularOrBacktickedIdentifier 'CURSOR'
   {
     parser.suggestKeywords(['PRIMARY KEY']);
   }
 | 'CONSTRAINT' RegularOrBacktickedIdentifier TablePrimaryKey_EDIT
 ;

TablePrimaryKey
 : 'PRIMARY' 'KEY' ParenthesizedColumnList 'NOT' 'ENFORCED'
 ;

TablePrimaryKey_EDIT
 : 'PRIMARY' 'CURSOR'
   {
     parser.suggestKeywords(['KEY']);
   }
 | 'PRIMARY' 'KEY' ParenthesizedColumnList_EDIT
 | 'PRIMARY' 'KEY' ParenthesizedColumnList 'CURSOR'
   {
     parser.suggestKeywords(['NOT ENFORCED']);
   }
 | 'PRIMARY' 'KEY' ParenthesizedColumnList 'NOT' 'CURSOR'
   {
     parser.suggestKeywords(['ENFORCED']);
   }
 ;

CommitLocations
 : /* empty */
   {
     parser.commitLocations();
   }
 ;
