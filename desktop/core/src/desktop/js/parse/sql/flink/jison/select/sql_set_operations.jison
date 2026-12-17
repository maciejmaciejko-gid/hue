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

// Flink 2.2 queries:
//
//   [WITH cte [, ...]] query_term [{ UNION | INTERSECT | EXCEPT } [ALL | DISTINCT] query_term] ...
//
// where query_term is SELECT ..., VALUES ..., TABLE table_name or a query in parentheses.

QuerySpecification
 : SimpleQuerySpecification
 | 'TABLE' SchemaQualifiedTableIdentifier OptionalSetOperations
   {
     $$ = { selectList: [{ asterisk: true }] };
   }
 | QueryInParentheses OptionalSetOperations
 ;

QuerySpecification_EDIT
 : SimpleQuerySpecification_EDIT
 | 'TABLE' 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | 'TABLE' SchemaQualifiedTableIdentifier_EDIT
 | 'TABLE' SchemaQualifiedTableIdentifier 'CURSOR'
   {
     parser.suggestKeywords(['EXCEPT', 'INTERSECT', 'UNION']);
   }
 | 'TABLE' SchemaQualifiedTableIdentifier SetOperations_EDIT
 | QueryInParentheses_EDIT OptionalSetOperations
 | QueryInParentheses SetOperations_EDIT
 ;

// The queries that can be used as a sub-query, parentheses are handled by SubQueryInParentheses in that case
SimpleQuerySpecification
 : SelectStatement OptionalSetOperations                        -> $1
 | ValuesStatement OptionalSetOperations                        -> $1
 | CommonTableExpression SelectStatement OptionalSetOperations  -> $2
 | CommonTableExpression ValuesStatement OptionalSetOperations  -> $2
 | CommonTableExpression '(' QuerySpecification ')' OptionalSetOperations  -> $3
 ;

SimpleQuerySpecification_EDIT
 : SelectStatement_EDIT OptionalSetOperations
 | SelectStatement SetOperations_EDIT
 | ValuesStatement_EDIT OptionalSetOperations
 | ValuesStatement SetOperations_EDIT
 | CommonTableExpression '(' QuerySpecification_EDIT ')'
   {
     parser.addCommonTableExpressions($1);
   }
 | CommonTableExpression SelectStatement_EDIT OptionalSetOperations
   {
     parser.addCommonTableExpressions($1);
   }
 | CommonTableExpression SelectStatement SetOperations_EDIT
   {
     parser.addCommonTableExpressions($1);
   }
 | CommonTableExpression_EDIT
 | CommonTableExpression_EDIT '(' QuerySpecification ')'
 | CommonTableExpression_EDIT SelectStatement OptionalSetOperations
 ;

QueryInParentheses
 : '(' QuerySpecification ')' OptionalOrderByClause OptionalLimitClause  -> $2
 ;

QueryInParentheses_EDIT
 : '(' QuerySpecification_EDIT RightParenthesisOrError
 | '(' 'CURSOR' RightParenthesisOrError
   {
     parser.suggestKeywords(['SELECT', 'VALUES', 'WITH']);
   }
 | '(' QuerySpecification ')' 'CURSOR'
   {
     parser.suggestKeywords(['EXCEPT', 'INTERSECT', 'LIMIT', 'ORDER BY', 'UNION']);
   }
 ;

// VALUES (1, 'a'), (2, 'b'), the names of the columns are only known when the query has column aliases
ValuesStatement
 : 'VALUES' ValueExpressionList OptionalOrderByClause OptionalLimitClause
   {
     $$ = { selectList: [] };
   }
 ;

ValuesStatement_EDIT
 : 'VALUES' 'CURSOR'
 | 'VALUES' ValueExpressionList_EDIT
 ;

OptionalSetOperations
 :
 | SetOperations
 ;

SetOperations
 : SetOperation
 | SetOperations SetOperation
 ;

SetOperations_EDIT
 : SetOperation_EDIT
 | SetOperations SetOperation_EDIT
 | SetOperation_EDIT SetOperations
 | SetOperations SetOperation_EDIT SetOperations
 ;

SetOperation
 : SetOperator NewStatement OptionalAllOrDistinct SetOperand
 ;

SetOperation_EDIT
 : SetOperator NewStatement 'CURSOR'
   {
     parser.suggestKeywords(['ALL', 'DISTINCT', 'SELECT']);
   }
 | SetOperator NewStatement 'CURSOR' SelectStatement
   {
     parser.suggestKeywords(['ALL', 'DISTINCT']);
   }
 | SetOperator NewStatement OptionalAllOrDistinct SetOperand_EDIT
 ;

SetOperator
 : 'EXCEPT'
 | 'INTERSECT'
 | 'UNION'
 ;

SetOperand
 : SelectStatement
 | ValuesStatement
 | 'TABLE' SchemaQualifiedTableIdentifier
 | QueryInParentheses
 ;

SetOperand_EDIT
 : SelectStatement_EDIT
 | 'TABLE' 'CURSOR'
   {
     parser.suggestTables();
     parser.suggestDatabases({ appendDot: true });
   }
 | 'TABLE' SchemaQualifiedTableIdentifier_EDIT
 | QueryInParentheses_EDIT
 ;
