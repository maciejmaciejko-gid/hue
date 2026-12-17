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

%options case-insensitive flex
%s between
%x hdfs doubleQuotedValue singleQuotedValue backtickedValue
%%

\s                                         { /* skip whitespace */ }
'--'.*                                     { /* skip comments */ }
[/][*][^*]*[*]+([^/*][^*]*[*]+)*[/]        { /* skip comments */ }

'\u2020'                                   { parser.yy.partialCursor = false; parser.yy.cursorFound = yylloc; return 'CURSOR'; }
'\u2021'                                   { parser.yy.partialCursor = true; parser.yy.cursorFound = yylloc; return 'PARTIAL_CURSOR'; }

<between>'AND'                             { this.popState(); return 'BETWEEN_AND'; }

// Keyword combinations, a single token keeps the first word usable as an identifier
'DEFAULT'(?=\s*[,)])                       { return 'DEFAULT_ARGUMENT'; }
GROUPING\s+SETS\b                          { return 'GROUPING_SETS'; }
IGNORE\s+NULLS\b                           { return 'NULL_TREATMENT'; }
RESPECT\s+NULLS\b                          { return 'NULL_TREATMENT'; }
NULLS\s+(?:FIRST|LAST)\b                   { return 'NULLS_ORDER'; }
SIMILAR\s+TO\b                             { return 'SIMILAR_TO'; }
BETWEEN\s+A?SYMMETRIC\b                    { this.begin('between'); return 'BETWEEN'; }
WITH\s+ORDINALITY\b                        { return 'WITH_ORDINALITY'; }
IS\s+(?:NOT\s+)?JSON(?:\s+(?:VALUE|SCALAR|ARRAY|OBJECT))?\b { return 'IS_JSON'; }
ROW\s*\<\>                                 { return 'EMPTY_ROW_TYPE'; }

// Prefixes of string literals, e.g. X'0AFF', U&'\00e9' and _UTF8'abc'
(?:[NX]|U\&|_[A-Z0-9_]+)(?=\')             { /* skip prefix */ }

// Reserved Keywords
'ABSENT'                                   { return 'ABSENT'; }
'ADD'                                      { return 'ADD'; }
AFTER\s+MATCH\s+SKIP\s+(?:PAST\s+LAST\s+ROW|TO\s+NEXT\s+ROW|TO\s+(?:(?:FIRST|LAST)\s+)?(?:[A-Za-z0-9_]+|\`[^\`]+\`))  { return 'AFTER_MATCH'; }
(?:ONE\s+ROW|ALL\s+ROWS)\s+PER\s+MATCH\b     { return 'ROWS_PER_MATCH'; }
PATTERN\s*\((?:[^()]|\((?:[^()]|\([^()]*\))*\))*\)  { return 'MATCH_PATTERN'; }
(?:FINAL|RUNNING)(?=\s+(?:FIRST|LAST|SUM|COUNT|MIN|MAX|AVG)\s*\()  { return 'MATCH_SEMANTICS'; }
'AFTER'                                    { return 'AFTER'; }
'ALL'                                      { return 'ALL'; }
'ALTER'                                    { parser.determineCase(yytext); parser.addStatementTypeLocation('ALTER', yylloc, yy.lexer.upcomingInput()); return 'ALTER'; }
'ANALYZE'                                  { parser.determineCase(yytext); return 'ANALYZE'; }
'AND'                                      { return 'AND'; }
'ANY'                                      { return 'ANY'; }
'ARRAY'                                    { return 'ARRAY'; }
'AS'                                       { return 'AS'; }
'ASC'                                      { return 'ASC'; }
'BEGIN'                                    { return 'BEGIN'; }
'BETWEEN'                                  { this.begin('between'); return 'BETWEEN'; }
'BIGINT'                                   { return 'BIGINT'; }
'BINARY'                                   { return 'BINARY'; }
'BOOLEAN'                                  { return 'BOOLEAN'; }
'BOTH'                                     { return 'BOTH'; }
'BUCKETS'                                  { return 'BUCKETS'; }
'BY'                                       { return 'BY'; }
'BYTES'                                    { return 'BYTES'; }
'CALL'                                     { parser.determineCase(yytext); return 'CALL'; }
'CASCADE'                                  { return 'CASCADE'; }
'CASE'                                     { return 'CASE'; }
'CATALOG'                                  { return 'CATALOG'; }
'CATALOGS'                                 { return 'CATALOGS'; }
'CHANGELOG_MODE'                           { return 'CHANGELOG_MODE'; }
'CHAR'                                     { return 'CHAR'; }
'CHARACTER'                                { return 'CHAR'; }
'COLUMNS'                                  { return 'COLUMNS'; }
'COMMENT'                                  { return 'COMMENT'; }
'COMPILE'                                  { parser.determineCase(yytext); return 'COMPILE'; }
'COMPUTE'                                  { return 'COMPUTE'; }
'CONDITIONAL'                              { return 'CONDITIONAL'; }
'CONSTRAINT'                               { return 'CONSTRAINT'; }
'CONSTRAINTS'                              { return 'CONSTRAINTS'; }
'CREATE'                                   { parser.determineCase(yytext); return 'CREATE'; }
'CROSS'                                    { return 'CROSS'; }
'CUMULATE'                                 { return 'CUMULATE'; }
'CURRENT'                                  { return 'CURRENT'; }
'DATABASE'                                 { return 'DATABASE'; }
'DATABASES'                                { return 'DATABASES'; }
'DATE'                                     { return 'DATE'; }
'DAY'                                      { return 'DAY'; }
'DAYS'                                     { return 'DAYS'; }
'DEC'                                      { return 'DECIMAL'; }
'DECIMAL'                                  { return 'DECIMAL'; }
'DEFAULT'                                  { return 'DEFAULT'; }
'DELETE'                                   { parser.determineCase(yytext); return 'DELETE'; }
'DESC'                                     { return 'DESC'; }
'DESCRIBE'                                 { parser.determineCase(yytext); parser.addStatementTypeLocation('DESCRIBE', yylloc); return 'DESCRIBE'; }
'DESCRIPTOR'                               { return 'DESCRIPTOR'; }
'DISTINCT'                                 { return 'DISTINCT'; }
'DISTRIBUTED'                              { return 'DISTRIBUTED'; }
'DISTRIBUTION'                             { return 'DISTRIBUTION'; }
'DOUBLE'                                   { return 'DOUBLE'; }
'DRAIN'                                    { return 'DRAIN'; }
'DROP'                                     { parser.determineCase(yytext); parser.addStatementTypeLocation('DROP', yylloc, yy.lexer.upcomingInput()); return 'DROP'; }
'ELSE'                                     { return 'ELSE'; }
'EMPTY'                                    { return 'EMPTY'; }
'END'                                      { return 'END'; }
'ENFORCED'                                 { return 'ENFORCED'; }
'ERROR'                                    { return 'ERROR'; }
'ESCAPE'                                   { return 'ESCAPE'; }
'ESTIMATED_COST'                           { return 'ESTIMATED_COST'; }
'EXCEPT'                                   { return 'EXCEPT'; }
'EXCLUDING'                                { return 'EXCLUDING'; }
'EXECUTE'                                  { parser.determineCase(yytext); return 'EXECUTE'; }
'EXISTS'                                   { parser.yy.correlatedSubQuery = true; return 'EXISTS'; }
'EXPLAIN'                                  { parser.determineCase(yytext); return 'EXPLAIN'; }
'EXTENDED'                                 { return 'EXTENDED'; }
'FALSE'                                    { return 'FALSE'; }
'FETCH'                                    { return 'FETCH'; }
'FILTER'                                   { return 'FILTER'; }
'FIRST'                                    { return 'FIRST'; }
'FLOAT'                                    { return 'FLOAT'; }
'FOLLOWING'                                { return 'FOLLOWING'; }
'FOR'                                      { return 'FOR'; }
'FROM'                                     { parser.determineCase(yytext); return 'FROM'; }
'FULL'                                     { return 'FULL'; }
'FUNCTION'                                 { return 'FUNCTION'; }
'FUNCTIONS'                                { return 'FUNCTIONS'; }
'GENERATED'                                { return 'GENERATED'; }
'GROUP'                                    { return 'GROUP'; }
'HASH'                                     { return 'HASH'; }
'HAVING'                                   { return 'HAVING'; }
'HOP'                                      { return 'HOP'; }
'HOUR'                                     { return 'HOUR'; }
'HOURS'                                    { return 'HOURS'; }
'IF'                                       { return 'IF'; }
'ILIKE'                                    { return 'ILIKE'; }
'IN'                                       { return 'IN'; }
'INCLUDING'                                { return 'INCLUDING'; }
'INNER'                                    { return 'INNER'; }
'INPUT'                                    { return 'INPUT'; }
'INSERT'                                   { return 'INSERT'; }
'INT'                                      { return 'INT'; }
'INTEGER'                                  { return 'INT'; }
'INTERSECT'                                { return 'INTERSECT'; }
'INTERVAL'                                 { return 'INTERVAL'; }
'INTO'                                     { return 'INTO'; }
'IS'                                       { return 'IS'; }
'JAR'                                      { return 'JAR'; }
'JARS'                                     { return 'JARS'; }
'JAVA'                                     { return 'JAVA'; }
'JOB'                                      { return 'JOB'; }
'JOBS'                                     { return 'JOBS'; }
'JOIN'                                     { return 'JOIN'; }
'JSON_EXECUTION_PLAN'                      { return 'JSON_EXECUTION_PLAN'; }
'KEY'                                      { return 'KEY'; }
'LANGUAGE'                                 { return 'LANGUAGE'; }
'LATERAL'                                  { parser.yy.correlatedSubQuery = true; return 'LATERAL'; }
'LEADING'                                  { return 'LEADING'; }
'LEFT'                                     { return 'LEFT'; }
'LIKE'                                     { return 'LIKE'; }
'LIMIT'                                    { return 'LIMIT'; }
'LOCAL'                                    { return 'LOCAL'; }
'MAP'                                      { return 'MAP'; }
'CONTINUOUS'                               { return 'CONTINUOUS'; }
'DEFINE'                                   { return 'DEFINE'; }
'FRESHNESS'                                { return 'FRESHNESS'; }
'MATCH_RECOGNIZE'                          { return 'MATCH_RECOGNIZE'; }
'MEASURES'                                 { return 'MEASURES'; }
'REFRESH_MODE'                             { return 'REFRESH_MODE'; }
'REFRESH'                                  { return 'REFRESH'; }
'RESUME'                                   { return 'RESUME'; }
'SUBSET'                                   { return 'SUBSET'; }
'SUSPEND'                                  { return 'SUSPEND'; }
'MATERIALIZED'                             { return 'MATERIALIZED'; }
'METADATA'                                 { return 'METADATA'; }
'MINUTE'                                   { return 'MINUTE'; }
'MINUTES'                                  { return 'MINUTES'; }
'MODEL'                                    { return 'MODEL'; }
'MODELS'                                   { return 'MODELS'; }
'MODIFY'                                   { return 'MODIFY'; }
'MODULES'                                  { return 'MODULES'; }
'MONTH'                                    { return 'MONTH'; }
'MONTHS'                                   { return 'MONTHS'; }
'MULTISET'                                 { return 'MULTISET'; }
'NATURAL'                                  { return 'NATURAL'; }
'NEXT'                                     { return 'NEXT'; }
'NOT'                                      { return 'NOT'; }
'NULL'                                     { return 'NULL'; }
'NUMERIC'                                  { return 'DECIMAL'; }
'OBJECT'                                   { return 'OBJECT'; }
'OF'                                       { return 'OF'; }
'OFFSET'                                   { return 'OFFSET'; }
'ON'                                       { return 'ON'; }
'ONLY'                                     { return 'ONLY'; }
'OPTION'                                   { return 'OPTION'; }
'OPTIONS'                                  { return 'OPTIONS'; }
'OR'                                       { return 'OR'; }
'ORDER'                                    { return 'ORDER'; }
'OUTER'                                    { return 'OUTER'; }
'OUTPUT'                                   { return 'OUTPUT'; }
'OVERLAPS'                                 { return 'OVERLAPS'; }
'OVERWRITE'                                { return 'OVERWRITE'; }
'OVERWRITING'                              { return 'OVERWRITING'; }
'PARTITION'                                { return 'PARTITION'; }
'PARTITIONED'                              { return 'PARTITIONED'; }
'PARTITIONS'                               { return 'PARTITIONS'; }
'PLACING'                                  { return 'PLACING'; }
'PLAN'                                     { return 'PLAN'; }
'PLAN_ADVICE'                              { return 'PLAN_ADVICE'; }
'PRECEDING'                                { return 'PRECEDING'; }
'PRECISION'                                { return 'PRECISION'; }
'PRIMARY'                                  { return 'PRIMARY'; }
'PROCEDURES'                               { return 'PROCEDURES'; }
'PURGE'                                    { return 'PURGE'; }
'PYTHON'                                   { return 'PYTHON'; }
'QUALIFY'                                  { return 'QUALIFY'; }
'QUARTER'                                  { return 'QUARTER'; }
'QUARTERS'                                 { return 'QUARTERS'; }
'RANGE'                                    { return 'RANGE'; }
'RAW'                                      { return 'RAW'; }
'REAL'                                     { return 'FLOAT'; }
'RENAME'                                   { return 'RENAME'; }
'REPLACE'                                  { return 'REPLACE'; }
'RESET'                                    { parser.determineCase(yytext); return 'RESET'; }
'RESTRICT'                                 { return 'RESTRICT'; }
'RETURNING'                                { return 'RETURNING'; }
'RIGHT'                                    { return 'RIGHT'; }
'ROLE'                                     { return 'ROLE'; }
'ROW'                                      { return 'ROW'; }
'ROWS'                                     { return 'ROWS'; }
'SAVEPOINT'                                { return 'SAVEPOINT'; }
'SCALA'                                    { return 'SCALA'; }
'SCHEMA'                                   { return 'SCHEMA'; }
'SECOND'                                   { return 'SECOND'; }
'SECONDS'                                  { return 'SECONDS'; }
'SELECT'                                   { parser.determineCase(yytext); parser.addStatementTypeLocation('SELECT', yylloc); return 'SELECT'; }
'SESSION'                                  { return 'SESSION'; }
'SET'                                      { parser.determineCase(yytext); parser.addStatementTypeLocation('SET', yylloc); return 'SET'; }
'SHOW'                                     { parser.determineCase(yytext); parser.addStatementTypeLocation('SHOW', yylloc); return 'SHOW'; }
'SMALLINT'                                 { return 'SMALLINT'; }
'SQL'                                      { return 'SQL'; }
'SOME'                                     { return 'SOME'; }
'STATEMENT'                                { return 'STATEMENT'; }
'STATISTICS'                               { return 'STATISTICS'; }
'STOP'                                     { parser.determineCase(yytext); return 'STOP'; }
'STRING'                                   { return 'STRING'; }
'STRUCTURED'                               { return 'STRUCTURED'; }
'SYSTEM'                                   { return 'SYSTEM'; }
'SYSTEM_TIME'                              { return 'SYSTEM_TIME'; }
'TABLE'                                    { return 'TABLE'; }
'TABLES'                                   { return 'TABLES'; }
'TEMPORARY'                                { return 'TEMPORARY'; }
'THEN'                                     { return 'THEN'; }
'TIME'                                     { return 'TIME'; }
'TIMESTAMP'                                { return 'TIMESTAMP'; }
'TIMESTAMP_LTZ'                            { return 'TIMESTAMP_LTZ'; }
'TINYINT'                                  { return 'TINYINT'; }
'TO'                                       { return 'TO'; }
'TRAILING'                                 { return 'TRAILING'; }
'TRUE'                                     { return 'TRUE'; }
'TRUNCATE'                                 { parser.determineCase(yytext); parser.addStatementTypeLocation('TRUNCATE', yylloc, yy.lexer.upcomingInput()); return 'TRUNCATE'; }
'TUMBLE'                                   { return 'TUMBLE'; }
'UESCAPE'                                  { return 'UESCAPE'; }
'UNBOUNDED'                                { return 'UNBOUNDED'; }
'UNCONDITIONAL'                            { return 'UNCONDITIONAL'; }
'UNION'                                    { return 'UNION'; }
'UNKNOWN'                                  { return 'UNKNOWN'; }
'UNNEST'                                   { return 'UNNEST'; }
'UPDATE'                                   { parser.determineCase(yytext); return 'UPDATE'; }
'USE'                                      { parser.determineCase(yytext); parser.addStatementTypeLocation('USE', yylloc); return 'USE'; }
'USER'                                     { return 'USER'; }
'USING'                                    { return 'USING'; }
'VALUE'                                    { return 'VALUE'; }
'VALUES'                                   { return 'VALUES'; }
'VARBINARY'                                { return 'VARBINARY'; }
'VARCHAR'                                  { return 'VARCHAR'; }
'VARIANT'                                  { return 'VARIANT'; }
'VARYING'                                  { return 'VARYING'; }
'VIEW'                                     { return 'VIEW'; }
'VIEWS'                                    { return 'VIEWS'; }
'VIRTUAL'                                  { return 'VIRTUAL'; }
'WATERMARK'                                { return 'WATERMARK'; }
'WATERMARKS'                               { return 'WATERMARKS'; }
'WEEK'                                     { return 'WEEK'; }
'WEEKS'                                    { return 'WEEKS'; }
'WHEN'                                     { return 'WHEN'; }
'WHERE'                                    { return 'WHERE'; }
'WINDOW'                                   { return 'WINDOW'; }
(?:WITH(?:\s+(?:UN)?CONDITIONAL)?|WITHOUT)(?:\s+ARRAY)?\s+WRAPPER  { return 'JSON_WRAPPER'; }
'WITH'                                     { parser.determineCase(yytext); parser.addStatementTypeLocation('WITH', yylloc); return 'WITH'; }
WITHIN(?=\s+INTERVAL\b)                   { return 'MATCH_WITHIN'; }
'WITHIN'                                   { return 'WITHIN'; }
'WITHOUT'                                  { return 'WITHOUT'; }
'WRAPPER'                                  { return 'WRAPPER'; }
'YEAR'                                     { return 'YEAR'; }
'YEARS'                                    { return 'YEARS'; }
'ZONE'                                     { return 'ZONE'; }

// Non-reserved Keywords
'OVER'                                     { return 'OVER'; }
'ROLE'                                     { return 'ROLE'; }

// --- UDFs ---
AVG\s*\(                                   { yy.lexer.unput('('); yytext = 'avg'; parser.addFunctionLocation(yylloc, yytext); return 'AVG'; }
CAST\s*\(                                  { yy.lexer.unput('('); yytext = 'cast'; parser.addFunctionLocation(yylloc, yytext); return 'CAST'; }
ARRAY_AGG\s*\(                             { yy.lexer.unput('('); yytext = 'array_agg'; parser.addFunctionLocation(yylloc, yytext); return 'ARRAY_AGG'; }
TRY_CAST\s*\(                              { yy.lexer.unput('('); yytext = 'try_cast'; parser.addFunctionLocation(yylloc, yytext); return 'CAST'; }
COUNT\s*\(                                 { yy.lexer.unput('('); yytext = 'count'; parser.addFunctionLocation(yylloc, yytext); return 'COUNT'; }
MAX\s*\(                                   { yy.lexer.unput('('); yytext = 'max'; parser.addFunctionLocation(yylloc, yytext); return 'MAX'; }
MIN\s*\(                                   { yy.lexer.unput('('); yytext = 'min'; parser.addFunctionLocation(yylloc, yytext); return 'MIN'; }
STDDEV_POP\s*\(                            { yy.lexer.unput('('); yytext = 'stddev_pop'; parser.addFunctionLocation(yylloc, yytext); return 'STDDEV_POP'; }
STDDEV_SAMP\s*\(                           { yy.lexer.unput('('); yytext = 'stddev_samp'; parser.addFunctionLocation(yylloc, yytext); return 'STDDEV_SAMP'; }
SUM\s*\(                                   { yy.lexer.unput('('); yytext = 'sum'; parser.addFunctionLocation(yylloc, yytext); return 'SUM'; }
VAR_POP\s*\(                               { yy.lexer.unput('('); yytext = 'var_pop'; parser.addFunctionLocation(yylloc, yytext); return 'VAR_POP'; }
VAR_SAMP\s*\(                              { yy.lexer.unput('('); yytext = 'var_samp'; parser.addFunctionLocation(yylloc, yytext); return 'VAR_SAMP'; }
VARIANCE\s*\(                              { yy.lexer.unput('('); yytext = 'variance'; parser.addFunctionLocation(yylloc, yytext); return 'VARIANCE'; }

// Functions with keywords in the argument list
CEIL\s*\(                                  { yy.lexer.unput('('); yytext = 'ceil'; parser.addFunctionLocation(yylloc, yytext); return 'CEIL'; }
CEILING\s*\(                               { yy.lexer.unput('('); yytext = 'ceiling'; parser.addFunctionLocation(yylloc, yytext); return 'CEIL'; }
FLOOR\s*\(                                 { yy.lexer.unput('('); yytext = 'floor'; parser.addFunctionLocation(yylloc, yytext); return 'CEIL'; }
EXTRACT\s*\(                               { yy.lexer.unput('('); yytext = 'extract'; parser.addFunctionLocation(yylloc, yytext); return 'EXTRACT'; }
JSON_ARRAY\s*\(                            { yy.lexer.unput('('); yytext = 'json_array'; parser.addFunctionLocation(yylloc, yytext); return 'JSON_ARRAY'; }
JSON_ARRAYAGG\s*\(                         { yy.lexer.unput('('); yytext = 'json_arrayagg'; parser.addFunctionLocation(yylloc, yytext); return 'JSON_ARRAYAGG'; }
JSON_EXISTS\s*\(                           { yy.lexer.unput('('); yytext = 'json_exists'; parser.addFunctionLocation(yylloc, yytext); return 'JSON_EXISTS'; }
JSON_OBJECT\s*\(                           { yy.lexer.unput('('); yytext = 'json_object'; parser.addFunctionLocation(yylloc, yytext); return 'JSON_OBJECT'; }
JSON_OBJECTAGG\s*\(                        { yy.lexer.unput('('); yytext = 'json_objectagg'; parser.addFunctionLocation(yylloc, yytext); return 'JSON_OBJECTAGG'; }
JSON_QUERY\s*\(                            { yy.lexer.unput('('); yytext = 'json_query'; parser.addFunctionLocation(yylloc, yytext); return 'JSON_QUERY'; }
JSON_VALUE\s*\(                            { yy.lexer.unput('('); yytext = 'json_value'; parser.addFunctionLocation(yylloc, yytext); return 'JSON_VALUE'; }
LEFT\s*\(                                  { yy.lexer.unput('('); yytext = 'left'; parser.addFunctionLocation(yylloc, yytext); return 'LEFT_FUNCTION'; }
OVERLAY\s*\(                               { yy.lexer.unput('('); yytext = 'overlay'; parser.addFunctionLocation(yylloc, yytext); return 'OVERLAY'; }
POSITION\s*\(                              { yy.lexer.unput('('); yytext = 'position'; parser.addFunctionLocation(yylloc, yytext); return 'POSITION'; }
RIGHT\s*\(                                 { yy.lexer.unput('('); yytext = 'right'; parser.addFunctionLocation(yylloc, yytext); return 'RIGHT_FUNCTION'; }
SUBSTRING\s*\(                             { yy.lexer.unput('('); yytext = 'substring'; parser.addFunctionLocation(yylloc, yytext); return 'SUBSTRING'; }
TRIM\s*\(                                  { yy.lexer.unput('('); yytext = 'trim'; parser.addFunctionLocation(yylloc, yytext); return 'TRIM'; }

// Analytical functions
CUME_DIST\s*\(                             { yy.lexer.unput('('); yytext = 'cume_dist'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
DENSE_RANK\s*\(                            { yy.lexer.unput('('); yytext = 'dense_rank'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
FIRST_VALUE\s*\(                           { yy.lexer.unput('('); yytext = 'first_value'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
LAG\s*\(                                   { yy.lexer.unput('('); yytext = 'lag'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
LAST_VALUE\s*\(                            { yy.lexer.unput('('); yytext = 'last_value'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
LEAD\s*\(                                  { yy.lexer.unput('('); yytext = 'lead'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
RANK\s*\(                                  { yy.lexer.unput('('); yytext = 'rank'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
ROW_NUMBER\s*\(                            { yy.lexer.unput('('); yytext = 'row_number'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }

[0-9]+(?:\.[0-9]*)?E[+-]?[0-9]+             { return 'UNSIGNED_INTEGER'; }
[0-9]+                                     { return 'UNSIGNED_INTEGER'; }
[0-9]+(?:[YSL]|BD)?                        { return 'UNSIGNED_INTEGER'; }
[0-9]+E                                    { return 'UNSIGNED_INTEGER_E'; }
[A-Za-z0-9_]+                              { return parser.isReservedKeyword(yytext, yy.lexer._input) ? '<flink>RESERVED' : 'REGULAR_IDENTIFIER'; }

<hdfs>'\u2020'                             { parser.yy.cursorFound = true; return 'CURSOR'; }
<hdfs>'\u2021'                             { parser.yy.cursorFound = true; return 'PARTIAL_CURSOR'; }
<hdfs>\s+['"]                              { return 'HDFS_START_QUOTE'; }
<hdfs>[^'"\u2020\u2021]+                   { parser.addFileLocation(yylloc, yytext); return 'HDFS_PATH'; }
<hdfs>['"]                                 { this.popState(); return 'HDFS_END_QUOTE'; }
<hdfs><<EOF>>                              { return 'EOF'; }

'||'                                       { return '||'; }

'=>'                                       { return '=>'; }
'='                                        { return '='; }
'<'                                        { return '<'; }
'>'                                        { return '>'; }
'!='                                       { return parser.isStrict ? 'UNSUPPORTED_OPERATOR' : 'COMPARISON_OPERATOR'; }
'<='                                       { return 'COMPARISON_OPERATOR'; }
'>='                                       { return 'COMPARISON_OPERATOR'; }
'<>'                                       { return 'COMPARISON_OPERATOR'; }

'-'                                        { return '-'; }
'*'                                        { return '*'; }
'+'                                        { return 'ARITHMETIC_OPERATOR'; }
'/'                                        { return 'ARITHMETIC_OPERATOR'; }
'%'                                        { return 'ARITHMETIC_OPERATOR'; }
'|'                                        { return parser.isStrict ? 'UNSUPPORTED_OPERATOR' : 'ARITHMETIC_OPERATOR'; }
'^'                                        { return parser.isStrict ? 'UNSUPPORTED_OPERATOR' : 'ARITHMETIC_OPERATOR'; }
'&'                                        { return parser.isStrict ? 'UNSUPPORTED_OPERATOR' : 'ARITHMETIC_OPERATOR'; }

','                                        { return ','; }
'.'                                        { return '.'; }
':'                                        { return ':'; }
';'                                        { return ';'; }
'~'                                        { return parser.isStrict ? 'UNSUPPORTED_OPERATOR' : '~'; }
'!'                                        { return parser.isStrict ? 'UNSUPPORTED_OPERATOR' : '!'; }

'('                                        { return '('; }
')'                                        { return ')'; }
'['                                        { return '['; }
']'                                        { return ']'; }

\$\{[^}]*\}                                { return 'VARIABLE_REFERENCE'; }

\`                                         { this.begin('backtickedValue'); return 'BACKTICK'; }
<backtickedValue>[^`]+                     {
                                             if (parser.handleQuotedValueWithCursor(this, yytext, yylloc, '`')) {
                                               return 'PARTIAL_VALUE';
                                             }
                                             return 'VALUE';
                                           }
<backtickedValue>\`                        { this.popState(); return 'BACKTICK'; }

\'                                         { this.begin('singleQuotedValue'); return 'SINGLE_QUOTE'; }
<singleQuotedValue>(?:\'\'|[^'])+         {
                                             if (parser.handleQuotedValueWithCursor(this, yytext, yylloc, '\'')) {
                                               return 'PARTIAL_VALUE';
                                             }
                                             return 'VALUE';
                                           }
<singleQuotedValue>\'                      { this.popState(); return 'SINGLE_QUOTE'; }

\"                                         { this.begin('doubleQuotedValue'); return 'DOUBLE_QUOTE'; }
<doubleQuotedValue>(?:\"\"|[^"])+         {
                                             if (parser.handleQuotedValueWithCursor(this, yytext, yylloc, '"')) {
                                               return 'PARTIAL_VALUE';
                                             }
                                             return 'VALUE';
                                           }
<doubleQuotedValue>\"                      { this.popState(); return 'DOUBLE_QUOTE'; }

<<EOF>>                                    { return 'EOF'; }

.                                          { /* To prevent console logging of unknown chars */ }
<between>.                                 { }
<hdfs>.                                    { }
<backtickedValue>.                         { }
<singleQuotedValue>.                       { }
<doubleQuotedValue>.                       { }
