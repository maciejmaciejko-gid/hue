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

// Flink 2.2 windowing table-valued functions (window TVF), see flink_syntax.md:
//
//   FROM TUMBLE(TABLE t, DESCRIPTOR(time_col), size [, offset])
//   FROM TABLE(TUMBLE(TABLE t, DESCRIPTOR(time_col), size [, offset]))
//   FROM TABLE(HOP(TABLE t, DESCRIPTOR(time_col), slide, size [, offset]))
//   FROM TABLE(CUMULATE(TABLE t, DESCRIPTOR(time_col), step, size [, offset]))
//   FROM TABLE(SESSION(TABLE t [PARTITION BY key_col [, ...]], DESCRIPTOR(time_col), gap))
//
// Each argument can be named, e.g. TUMBLE(DATA => TABLE t, TIMECOL => DESCRIPTOR(ts), SIZE => INTERVAL '1' HOUR).
// The data can also be a sub-query, e.g. TUMBLE((SELECT * FROM t), DESCRIPTOR(ts), INTERVAL '1' HOUR).
// The table of the function is added as a table primary marked with windowTvf, its columns are suggested together with
// the window columns window_start, window_end and window_time.

NonReservedKeyword
 : 'CUMULATE'
 | 'DESCRIPTOR'
 | 'HOP'
 | 'SESSION'
 | 'TUMBLE'
 ;

TablePrimary
 : 'TABLE' '(' WindowTableFunction ')' OptionalTableAlias
   {
     $$ = parser.createWindowTablePrimary($3, $5);
   }
 | WindowTableFunction OptionalTableAlias
   {
     $$ = parser.createWindowTablePrimary($1, $2);
   }
 ;

TablePrimary_EDIT
 : 'TABLE' '(' WindowTableFunction_EDIT RightParenthesisOrError OptionalTableAlias
 | WindowTableFunction_EDIT OptionalTableAlias
 ;

// Returns the table primary of the TABLE argument
WindowTableFunction
 : WindowFunctionStart WindowTableArgument ',' WindowDescriptorArgument ',' WindowSizeArgumentList ')'  -> $2
 ;

WindowTableFunction_EDIT
 : WindowFunctionStart AnyCursor RightParenthesisOrError
   {
     parser.suggestKeywords(['TABLE']);
   }
 | WindowFunctionStart WindowTableArgument_EDIT RightParenthesisOrError
 | WindowFunctionStart WindowTableArgument ',' AnyCursor RightParenthesisOrError
   {
     parser.suggestKeywords(['DESCRIPTOR']);
   }
 | WindowFunctionStart WindowTableArgument ',' WindowDescriptorArgument_EDIT RightParenthesisOrError
 | WindowFunctionStart WindowTableArgument ',' WindowDescriptorArgument ',' WindowSizeArgumentList_EDIT
   RightParenthesisOrError
 ;

WindowFunctionStart
 : 'TUMBLE' '('
 | 'HOP' '('
 | 'CUMULATE' '('
 | 'SESSION' '('
 ;

WindowTableArgument
 : WindowTableArgumentBody
 | NamedArgument WindowTableArgumentBody  -> $2
 ;

WindowTableArgument_EDIT
 : WindowTableArgumentBody_EDIT
 | NamedArgument WindowTableArgumentBody_EDIT
 | NamedArgument AnyCursor
   {
     parser.suggestKeywords(['TABLE']);
   }
 ;

WindowTableArgumentBody
 : 'TABLE' SchemaQualifiedTableIdentifier OptionalWindowPartitionBy
   {
     $$ = $2;
     parser.addTablePrimary($$);
   }
 | SubQueryInParentheses OptionalWindowPartitionBy
   {
     $$ = $1;
   }
 ;

WindowTableArgumentBody_EDIT
 : SubQueryInParentheses_EDIT
 | 'TABLE' 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | 'TABLE' SchemaQualifiedTableIdentifier_EDIT
 | 'TABLE' SchemaQualifiedTableIdentifier 'CURSOR'
   {
     parser.addTablePrimary($2);
     parser.suggestKeywords(['PARTITION BY']);
   }
 | 'TABLE' SchemaQualifiedTableIdentifier WindowPartitionBy_EDIT
   {
     parser.addTablePrimary($2);
   }
 ;

// PARTITION BY is only allowed in SESSION windows, multiple columns have to be in parentheses as the comma would be
// ambiguous otherwise
OptionalWindowPartitionBy
 :
 | 'PARTITION' 'BY' ColumnIdentifier
 | 'PARTITION' 'BY' ParenthesizedColumnList
 ;

WindowPartitionBy_EDIT
 : 'PARTITION' 'CURSOR'
   {
     parser.suggestKeywords(['BY']);
   }
 | 'PARTITION' 'BY' AnyCursor
   {
     parser.suggestColumns();
   }
 | 'PARTITION' 'BY' ParenthesizedColumnList_EDIT
 ;

WindowDescriptorArgument
 : WindowDescriptor
 | NamedArgument WindowDescriptor
 ;

WindowDescriptorArgument_EDIT
 : WindowDescriptor_EDIT
 | NamedArgument WindowDescriptor_EDIT
 | NamedArgument AnyCursor
   {
     parser.suggestKeywords(['DESCRIPTOR']);
   }
 ;

WindowDescriptor
 : 'DESCRIPTOR' '(' ColumnIdentifier ')'
 ;

WindowDescriptor_EDIT
 : 'DESCRIPTOR' '(' AnyCursor RightParenthesisOrError
   {
     parser.suggestColumns();
   }
 ;

WindowSizeArgumentList
 : WindowSizeArgument
 | WindowSizeArgumentList ',' WindowSizeArgument
 ;

WindowSizeArgumentList_EDIT
 : WindowSizeArgument_EDIT
 | WindowSizeArgumentList ',' WindowSizeArgument_EDIT
 ;

WindowSizeArgument
 : ValueExpression
 | NamedArgument ValueExpression
 ;

WindowSizeArgument_EDIT
 : AnyCursor
   {
     parser.suggestKeywords(['INTERVAL']);
   }
 | NamedArgument AnyCursor
   {
     parser.suggestKeywords(['INTERVAL']);
   }
 | ValueExpression_EDIT
 | NamedArgument ValueExpression_EDIT
 ;
