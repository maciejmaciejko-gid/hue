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

// Based on generic/jison/select/limit_clause.jison with OFFSET and FETCH:
//
//   LIMIT { count | ALL } [OFFSET start [ROW | ROWS]]
//   [OFFSET start [ROW | ROWS]] [FETCH { FIRST | NEXT } count { ROW | ROWS } ONLY]

OptionalLimitClause
 :
 | LimitClause
 ;

LimitClause
 : 'LIMIT' LimitCount               -> { suggestKeywords: ['OFFSET'] }
 | 'LIMIT' LimitCount OffsetClause  -> {}
 | OffsetClause                     -> { suggestKeywords: ['FETCH FIRST'] }
 | OffsetClause FetchClause         -> {}
 | FetchClause                      -> {}
 ;

LimitCount
 : 'UNSIGNED_INTEGER'
 | 'VARIABLE_REFERENCE'
 | 'ALL'
 ;

OffsetClause
 : 'OFFSET' OffsetCount OptionalRowOrRows
 ;

OffsetCount
 : 'UNSIGNED_INTEGER'
 | 'VARIABLE_REFERENCE'
 ;

FetchClause
 : 'FETCH' FirstOrNext OffsetCount RowOrRows 'ONLY'
 ;

FirstOrNext
 : 'FIRST'
 | 'NEXT'
 ;

OptionalRowOrRows
 :
 | RowOrRows
 ;

RowOrRows
 : 'ROW'
 | 'ROWS'
 ;

LimitClause_EDIT
 : 'LIMIT' 'CURSOR'
   {
     parser.suggestKeywords([{ value: '10', weight: 10000 }, { value: '100', weight: 10000 }, { value: '1000', weight: 10000 }, { value: '5000', weight: 10000 }, { value: '10000', weight: 10000 }, 'ALL'])
   }
 | 'FETCH' 'CURSOR'
   {
     parser.suggestKeywords(['FIRST', 'NEXT']);
   }
 | 'FETCH' FirstOrNext OffsetCount 'CURSOR'
   {
     parser.suggestKeywords(['ROWS ONLY']);
   }
 | 'FETCH' FirstOrNext OffsetCount RowOrRows 'CURSOR'
   {
     parser.suggestKeywords(['ONLY']);
   }
 ;
