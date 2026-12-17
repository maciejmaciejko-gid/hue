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

// Flink lookup joins and other temporal joins:
//
//   FROM orders AS o JOIN customers FOR SYSTEM_TIME AS OF o.proc_time [[AS] c] ON o.customer_id = c.id
//
// The alias comes after the clause, "customers AS c FOR SYSTEM_TIME ..." is invalid, and it can't be used for sub-queries.
// The same clause without a join is used for time travel, e.g. FROM tbl FOR SYSTEM_TIME AS OF TIMESTAMP '2024-01-01 00:00:00'

TablePrimary
 : TableOrQueryName ForSystemTime OptionalTableAlias
   {
     $1.systemTime = true;
     parser.addTablePrimaryWithAlias($1, $3);
     $$ = { primary: $1 };
     if (!$3) {
       $$.suggestKeywords = ['AS'];
     }
   }
 ;

// The table isn't added as a table primary, so only the columns of the preceding tables are suggested. The time has to
// be a time attribute of the left side of the join.
TablePrimary_EDIT
 : TableOrQueryName ForSystemTime_EDIT OptionalTableAlias
 ;

ForSystemTime
 : 'FOR' 'SYSTEM_TIME' 'AS' 'OF' ValueExpression
 ;

ForSystemTime_EDIT
 : 'FOR' 'CURSOR'
   {
     parser.suggestKeywords(['SYSTEM_TIME AS OF']);
   }
 | 'FOR' 'SYSTEM_TIME' 'CURSOR'
   {
     parser.suggestKeywords(['AS OF']);
   }
 | 'FOR' 'SYSTEM_TIME' 'AS' 'CURSOR'
   {
     parser.suggestKeywords(['OF']);
   }
 | 'FOR' 'SYSTEM_TIME' 'AS' 'OF' AnyCursor
   {
     parser.valueExpressionSuggest();
   }
 | 'FOR' 'SYSTEM_TIME' 'AS' 'OF' ValueExpression_EDIT
 ;

// Date and time literals, e.g. TIMESTAMP '2024-01-01 00:00:00'
NonParenthesizedValueExpressionPrimary
 : 'TIMESTAMP' QuotedValue                              -> { types: ['TIMESTAMP'] }
 | 'TIMESTAMP' 'WITH' 'LOCAL' 'TIME' 'ZONE' QuotedValue  -> { types: ['TIMESTAMP_LTZ'] }
 | 'DATE' QuotedValue                                   -> { types: ['DATE'] }
 | 'TIME' QuotedValue                                   -> { types: ['TIME'] }
 ;
