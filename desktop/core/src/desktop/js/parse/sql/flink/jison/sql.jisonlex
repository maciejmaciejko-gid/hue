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

// Reserved Keywords
'ADD'                                      { return 'ADD'; }
'AFTER'                                    { return 'AFTER'; }
'ALL'                                      { return 'ALL'; }
'ALTER'                                    { parser.determineCase(yytext); parser.addStatementTypeLocation('ALTER', yylloc, yy.lexer.upcomingInput()); return 'ALTER'; }
'AND'                                      { return 'AND'; }
'ARRAY'                                    { return 'ARRAY'; }
'AS'                                       { return 'AS'; }
'ASC'                                      { return 'ASC'; }
'BEGIN'                                    { return 'BEGIN'; }
'BETWEEN'                                  { this.begin('between'); return 'BETWEEN'; }
'BIGINT'                                   { return 'BIGINT'; }
'BINARY'                                   { return 'BINARY'; }
'BOOLEAN'                                  { return 'BOOLEAN'; }
'BUCKETS'                                  { return 'BUCKETS'; }
'BY'                                       { return 'BY'; }
'BYTES'                                    { return 'BYTES'; }
'CASCADE'                                  { return 'CASCADE'; }
'CASE'                                     { return 'CASE'; }
'CATALOG'                                  { return 'CATALOG'; }
'CATALOGS'                                 { return 'CATALOGS'; }
'CHAR'                                     { return 'CHAR'; }
'COLUMNS'                                  { return 'COLUMNS'; }
'COMMENT'                                  { return 'COMMENT'; }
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
'DECIMAL'                                  { return 'DECIMAL'; }
'DESC'                                     { return 'DESC'; }
'DESCRIBE'                                 { parser.determineCase(yytext); parser.addStatementTypeLocation('DESCRIBE', yylloc); return 'DESCRIBE'; }
'DESCRIPTOR'                               { return 'DESCRIPTOR'; }
'DISTINCT'                                 { return 'DISTINCT'; }
'DISTRIBUTED'                              { return 'DISTRIBUTED'; }
'DISTRIBUTION'                             { return 'DISTRIBUTION'; }
'DIV'                                      { return 'ARITHMETIC_OPERATOR'; }
'DOUBLE'                                   { return 'DOUBLE'; }
'DROP'                                     { parser.determineCase(yytext); parser.addStatementTypeLocation('DROP', yylloc, yy.lexer.upcomingInput()); return 'DROP'; }
'ELSE'                                     { return 'ELSE'; }
'END'                                      { return 'END'; }
'ENFORCED'                                 { return 'ENFORCED'; }
'EXCLUDING'                                { return 'EXCLUDING'; }
'EXECUTE'                                  { return 'EXECUTE'; }
'EXISTS'                                   { parser.yy.correlatedSubQuery = true; return 'EXISTS'; }
'EXTENDED'                                 { return 'EXTENDED'; }
'FALSE'                                    { return 'FALSE'; }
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
'INTERVAL'                                 { return 'INTERVAL'; }
'INTO'                                     { return 'INTO'; }
'IS'                                       { return 'IS'; }
'JAR'                                      { return 'JAR'; }
'JARS'                                     { return 'JARS'; }
'JAVA'                                     { return 'JAVA'; }
'JOB'                                      { return 'JOB'; }
'JOBS'                                     { return 'JOBS'; }
'JOIN'                                     { return 'JOIN'; }
'KEY'                                      { return 'KEY'; }
'LANGUAGE'                                 { return 'LANGUAGE'; }
'LEFT'                                     { return 'LEFT'; }
'LIKE'                                     { return 'LIKE'; }
'LIMIT'                                    { return 'LIMIT'; }
'LOCAL'                                    { return 'LOCAL'; }
'MAP'                                      { return 'MAP'; }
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
'NOT'                                      { return 'NOT'; }
'NULL'                                     { return 'NULL'; }
'OF'                                       { return 'OF'; }
'ON'                                       { return 'ON'; }
'OPTION'                                   { return 'OPTION'; }
'OPTIONS'                                  { return 'OPTIONS'; }
'OR'                                       { return 'OR'; }
'ORDER'                                    { return 'ORDER'; }
'OUTER'                                    { return 'OUTER'; }
'OUTPUT'                                   { return 'OUTPUT'; }
'OVERWRITE'                                { return 'OVERWRITE'; }
'OVERWRITING'                              { return 'OVERWRITING'; }
'PARTITION'                                { return 'PARTITION'; }
'PARTITIONED'                              { return 'PARTITIONED'; }
'PARTITIONS'                               { return 'PARTITIONS'; }
'PRECEDING'                                { return 'PRECEDING'; }
'PRIMARY'                                  { return 'PRIMARY'; }
'PROCEDURES'                               { return 'PROCEDURES'; }
'PURGE'                                    { return 'PURGE'; }
'PYTHON'                                   { return 'PYTHON'; }
'RANGE'                                    { return 'RANGE'; }
'REGEXP'                                   { return 'REGEXP'; }
'RENAME'                                   { return 'RENAME'; }
'REPLACE'                                  { return 'REPLACE'; }
'RESET'                                    { return 'RESET'; }
'RESTRICT'                                 { return 'RESTRICT'; }
'RIGHT'                                    { return 'RIGHT'; }
'RLIKE'                                    { return 'RLIKE'; }
'ROLE'                                     { return 'ROLE'; }
'ROW'                                      { return 'ROW'; }
'ROWS'                                     { return 'ROWS'; }
'SCALA'                                    { return 'SCALA'; }
'SCHEMA'                                   { return 'SCHEMA'; }
'SECOND'                                   { return 'SECOND'; }
'SECONDS'                                  { return 'SECONDS'; }
'SELECT'                                   { parser.determineCase(yytext); parser.addStatementTypeLocation('SELECT', yylloc); return 'SELECT'; }
'SEMI'                                     { return 'SEMI'; }
'SESSION'                                  { return 'SESSION'; }
'SET'                                      { parser.determineCase(yytext); parser.addStatementTypeLocation('SET', yylloc); return 'SET'; }
'SHOW'                                     { parser.determineCase(yytext); parser.addStatementTypeLocation('SHOW', yylloc); return 'SHOW'; }
'SMALLINT'                                 { return 'SMALLINT'; }
'STATEMENT'                                { return 'STATEMENT'; }
'STRING'                                   { return 'STRING'; }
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
'TRUE'                                     { return 'TRUE'; }
'TRUNCATE'                                 { parser.determineCase(yytext); parser.addStatementTypeLocation('TRUNCATE', yylloc, yy.lexer.upcomingInput()); return 'TRUNCATE'; }
'TUMBLE'                                   { return 'TUMBLE'; }
'UNBOUNDED'                                { return 'UNBOUNDED'; }
'UNION'                                    { return 'UNION'; }
'UNNEST'                                   { return 'UNNEST'; }
'UPDATE'                                   { parser.determineCase(yytext); return 'UPDATE'; }
'USE'                                      { parser.determineCase(yytext); parser.addStatementTypeLocation('USE', yylloc); return 'USE'; }
'USER'                                     { return 'USER'; }
'USING'                                    { return 'USING'; }
'VALUES'                                   { return 'VALUES'; }
'VARBINARY'                                { return 'VARBINARY'; }
'VARCHAR'                                  { return 'VARCHAR'; }
'VIEW'                                     { return 'VIEW'; }
'VIEWS'                                    { return 'VIEWS'; }
'VIRTUAL'                                  { return 'VIRTUAL'; }
'WATERMARK'                                { return 'WATERMARK'; }
'WATERMARKS'                               { return 'WATERMARKS'; }
'WHEN'                                     { return 'WHEN'; }
'WHERE'                                    { return 'WHERE'; }
'WITH'                                     { parser.determineCase(yytext); parser.addStatementTypeLocation('WITH', yylloc); return 'WITH'; }
'WITHOUT'                                  { return 'WITHOUT'; }
'YEAR'                                     { return 'YEAR'; }
'YEARS'                                    { return 'YEARS'; }

'ZONE'                                     { return 'ZONE'; }
// Non-reserved Keywords
'OVER'                                     { return 'OVER'; }
'ROLE'                                     { return 'ROLE'; }

// --- UDFs ---
AVG\s*\(                                   { yy.lexer.unput('('); yytext = 'avg'; parser.addFunctionLocation(yylloc, yytext); return 'AVG'; }
CAST\s*\(                                  { yy.lexer.unput('('); yytext = 'cast'; parser.addFunctionLocation(yylloc, yytext); return 'CAST'; }
COUNT\s*\(                                 { yy.lexer.unput('('); yytext = 'count'; parser.addFunctionLocation(yylloc, yytext); return 'COUNT'; }
MAX\s*\(                                   { yy.lexer.unput('('); yytext = 'max'; parser.addFunctionLocation(yylloc, yytext); return 'MAX'; }
MIN\s*\(                                   { yy.lexer.unput('('); yytext = 'min'; parser.addFunctionLocation(yylloc, yytext); return 'MIN'; }
STDDEV_POP\s*\(                            { yy.lexer.unput('('); yytext = 'stddev_pop'; parser.addFunctionLocation(yylloc, yytext); return 'STDDEV_POP'; }
STDDEV_SAMP\s*\(                           { yy.lexer.unput('('); yytext = 'stddev_samp'; parser.addFunctionLocation(yylloc, yytext); return 'STDDEV_SAMP'; }
SUM\s*\(                                   { yy.lexer.unput('('); yytext = 'sum'; parser.addFunctionLocation(yylloc, yytext); return 'SUM'; }
VAR_POP\s*\(                               { yy.lexer.unput('('); yytext = 'var_pop'; parser.addFunctionLocation(yylloc, yytext); return 'VAR_POP'; }
VAR_SAMP\s*\(                              { yy.lexer.unput('('); yytext = 'var_samp'; parser.addFunctionLocation(yylloc, yytext); return 'VAR_SAMP'; }
VARIANCE\s*\(                              { yy.lexer.unput('('); yytext = 'variance'; parser.addFunctionLocation(yylloc, yytext); return 'VARIANCE'; }

// Analytical functions
CUME_DIST\s*\(                             { yy.lexer.unput('('); yytext = 'cume_dist'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
DENSE_RANK\s*\(                            { yy.lexer.unput('('); yytext = 'dense_rank'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
FIRST_VALUE\s*\(                           { yy.lexer.unput('('); yytext = 'first_value'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
LAG\s*\(                                   { yy.lexer.unput('('); yytext = 'lag'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
LAST_VALUE\s*\(                            { yy.lexer.unput('('); yytext = 'last_value'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
LEAD\s*\(                                  { yy.lexer.unput('('); yytext = 'lead'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
RANK\s*\(                                  { yy.lexer.unput('('); yytext = 'rank'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }
ROW_NUMBER\s*\(                            { yy.lexer.unput('('); yytext = 'row_number'; parser.addFunctionLocation(yylloc, yytext); return 'ANALYTIC'; }

[0-9]+                                     { return 'UNSIGNED_INTEGER'; }
[0-9]+(?:[YSL]|BD)?                        { return 'UNSIGNED_INTEGER'; }
[0-9]+E                                    { return 'UNSIGNED_INTEGER_E'; }
[A-Za-z0-9_]+                              { return 'REGULAR_IDENTIFIER'; }

<hdfs>'\u2020'                             { parser.yy.cursorFound = true; return 'CURSOR'; }
<hdfs>'\u2021'                             { parser.yy.cursorFound = true; return 'PARTIAL_CURSOR'; }
<hdfs>\s+['"]                              { return 'HDFS_START_QUOTE'; }
<hdfs>[^'"\u2020\u2021]+                   { parser.addFileLocation(yylloc, yytext); return 'HDFS_PATH'; }
<hdfs>['"]                                 { this.popState(); return 'HDFS_END_QUOTE'; }
<hdfs><<EOF>>                              { return 'EOF'; }

'&&'                                       { return 'AND'; }
'||'                                       { return 'OR'; }

'=>'                                       { return '=>'; }
'='                                        { return '='; }
'<'                                        { return '<'; }
'>'                                        { return '>'; }
'!='                                       { return 'COMPARISON_OPERATOR'; }
'<='                                       { return 'COMPARISON_OPERATOR'; }
'>='                                       { return 'COMPARISON_OPERATOR'; }
'<>'                                       { return 'COMPARISON_OPERATOR'; }
'<=>'                                      { return 'COMPARISON_OPERATOR'; }

'-'                                        { return '-'; }
'*'                                        { return '*'; }
'+'                                        { return 'ARITHMETIC_OPERATOR'; }
'/'                                        { return 'ARITHMETIC_OPERATOR'; }
'%'                                        { return 'ARITHMETIC_OPERATOR'; }
'|'                                        { return 'ARITHMETIC_OPERATOR'; }
'^'                                        { return 'ARITHMETIC_OPERATOR'; }
'&'                                        { return 'ARITHMETIC_OPERATOR'; }

','                                        { return ','; }
'.'                                        { return '.'; }
':'                                        { return ':'; }
';'                                        { return ';'; }
'~'                                        { return '~'; }
'!'                                        { return '!'; }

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
<singleQuotedValue>(?:\\\\|\\[']|[^'])+         {
                                             if (parser.handleQuotedValueWithCursor(this, yytext, yylloc, '\'')) {
                                               return 'PARTIAL_VALUE';
                                             }
                                             return 'VALUE';
                                           }
<singleQuotedValue>\'                      { this.popState(); return 'SINGLE_QUOTE'; }

\"                                         { this.begin('doubleQuotedValue'); return 'DOUBLE_QUOTE'; }
<doubleQuotedValue>(?:\\\\|\\["]|[^"])+         {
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
