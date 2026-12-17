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
// Flink 2.2 DELETE, CALL and ANALYZE TABLE, see also sql_insert.jison
//
// DELETE FROM table_name [[AS] alias] [WHERE condition]
// CALL [catalog_name.][db_name.]procedure_name ([argument [, ...]])
// ANALYZE TABLE table_name [PARTITION (key[=value] [, ...])] COMPUTE STATISTICS [FOR COLUMNS column [, ...] | FOR ALL COLUMNS]

NonReservedKeyword
 : 'ANALYZE'
 | 'COMPUTE'
 | 'STATISTICS'
 ;

DataManipulation
 : DeleteStatement
 | CallStatement
 | AnalyzeStatement
 ;

DataManipulation_EDIT
 : DeleteStatement_EDIT
 | CallStatement_EDIT
 | AnalyzeStatement_EDIT
 ;

DeleteStatement
 : 'DELETE' 'FROM' DeleteTarget OptionalWhereClause
 ;

DeleteStatement_EDIT
 : 'DELETE' 'CURSOR'
   {
     parser.suggestKeywords(['FROM']);
   }
 | 'DELETE' 'FROM' 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | 'DELETE' 'FROM' SchemaQualifiedTableIdentifier_EDIT OptionalWhereClause
 | 'DELETE' 'FROM' DeleteTarget 'CURSOR'
   {
     parser.suggestKeywords(['WHERE']);
     parser.suggestFilters({ prefix: 'WHERE', tablePrimaries: parser.yy.latestTablePrimaries.concat() });
   }
 | 'DELETE' 'FROM' DeleteTarget WhereClause 'CURSOR'
   {
     parser.suggestValueExpressionKeywords($4);
   }
 | 'DELETE' 'FROM' DeleteTarget WhereClause_EDIT
 ;

DeleteTarget
 : SchemaQualifiedTableIdentifier OptionalCorrelationName
   {
     if ($2) {
       $1.alias = $2.alias;
       parser.addTableAliasLocation($2.location, $2.alias, $1.identifierChain);
     }
     parser.addTablePrimary($1);
   }
 ;

CallStatement
 : 'CALL' ProcedureName ArbitraryFunctionRightPart
 ;

CallStatement_EDIT
 : 'CALL' ProcedureName ArbitraryFunctionRightPart_EDIT
 ;

ProcedureName
 : RegularOrBacktickedIdentifier
 | RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier
 | RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier
 ;

AnalyzeStatement
 : AnalyzeLeftPart 'COMPUTE' 'STATISTICS'
 | AnalyzeLeftPart 'COMPUTE' 'STATISTICS' 'FOR' 'ALL' 'COLUMNS'
 | AnalyzeLeftPart 'COMPUTE' 'STATISTICS' 'FOR' 'COLUMNS' ColumnList
 ;

AnalyzeStatement_EDIT
 : 'ANALYZE' 'CURSOR'
   {
     parser.suggestKeywords(['TABLE']);
   }
 | 'ANALYZE' 'TABLE' 'CURSOR'
   {
     parser.suggestTables({ onlyTables: true });
     parser.suggestDatabases({ appendDot: true });
   }
 | 'ANALYZE' 'TABLE' SchemaQualifiedTableIdentifier_EDIT
   {
     if (parser.yy.result.suggestTables) {
       parser.yy.result.suggestTables.onlyTables = true;
     }
   }
 | AnalyzeLeftPart 'CURSOR'
   {
     parser.suggestKeywords($1.partition ? ['COMPUTE STATISTICS'] : ['COMPUTE STATISTICS', 'PARTITION']);
   }
 | AnalyzeLeftPart_EDIT
 | AnalyzeLeftPart 'COMPUTE' 'CURSOR'
   {
     parser.suggestKeywords(['STATISTICS']);
   }
 | AnalyzeLeftPart 'COMPUTE' 'STATISTICS' 'CURSOR'
   {
     parser.suggestKeywords(['FOR ALL COLUMNS', 'FOR COLUMNS']);
   }
 | AnalyzeLeftPart 'COMPUTE' 'STATISTICS' 'FOR' 'CURSOR'
   {
     parser.suggestKeywords(['ALL COLUMNS', 'COLUMNS']);
   }
 | AnalyzeLeftPart 'COMPUTE' 'STATISTICS' 'FOR' 'COLUMNS' AnyCursor
   {
     parser.suggestColumns();
   }
 | AnalyzeLeftPart 'COMPUTE' 'STATISTICS' 'FOR' 'COLUMNS' ColumnList_EDIT
 ;

AnalyzeLeftPart
 : 'ANALYZE' 'TABLE' SchemaQualifiedTableIdentifier
   {
     parser.addTablePrimary($3);
     $$ = { partition: false };
   }
 | 'ANALYZE' 'TABLE' SchemaQualifiedTableIdentifier 'PARTITION' '(' AnalyzePartitionList ')'
   {
     parser.addTablePrimary($3);
     $$ = { partition: true };
   }
 ;

AnalyzeLeftPart_EDIT
 : 'ANALYZE' 'TABLE' SchemaQualifiedTableIdentifier 'PARTITION' '(' AnyCursor RightParenthesisOrError
   {
     parser.addTablePrimary($3);
     parser.suggestColumns();
   }
 | 'ANALYZE' 'TABLE' SchemaQualifiedTableIdentifier 'PARTITION' '(' AnalyzePartitionList ',' AnyCursor RightParenthesisOrError
   {
     parser.addTablePrimary($3);
     parser.suggestColumns();
   }
 ;

// The value of a partition key is optional, e.g. PARTITION (day = '2024-01-01', hour)
AnalyzePartitionList
 : AnalyzePartition
 | AnalyzePartitionList ',' AnalyzePartition
 ;

AnalyzePartition
 : ColumnIdentifier
 | ColumnIdentifier '=' ValueExpression
 ;

// UPDATE catalog_name.db_name.table_name, see generic/jison/update/update_table.jison
TargetTable
 : RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier '.' RegularOrBacktickedIdentifier
   {
     parser.addTablePrimary({ identifierChain: [{ name: $1 }, { name: $3 }, { name: $5 }] });
   }
 ;
