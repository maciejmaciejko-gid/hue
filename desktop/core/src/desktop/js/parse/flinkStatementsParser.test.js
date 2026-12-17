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

import flinkStatementsParser from './flinkStatementsParser';
import { runSharedStatementsParserTests } from './sharedStatementsParserTests.ts';

describe('flinkStatementsParser.js', () => {
  runSharedStatementsParserTests(flinkStatementsParser);

  const split = text => flinkStatementsParser.parse(text).map(({ statement }) => statement);

  it('should handle block comments ending with more than one asterisk', () => {
    expect(split('/** a; b **/ SELECT 1; SELECT 2')).toEqual([
      '/** a; b **/ SELECT 1;',
      ' SELECT 2'
    ]);
    expect(split('SELECT 1 /* a ***/; SELECT 2')).toEqual(['SELECT 1 /* a ***/;', ' SELECT 2']);
    expect(split('/****/ SELECT 1; SELECT 2')).toEqual(['/****/ SELECT 1;', ' SELECT 2']);
    expect(split('/**/ SELECT 1; SELECT 2')).toEqual(['/**/ SELECT 1;', ' SELECT 2']);
    expect(split('/* a * b / c */ SELECT 1; SELECT 2')).toEqual([
      '/* a * b / c */ SELECT 1;',
      ' SELECT 2'
    ]);
  });

  it('should handle block comments without an end', () => {
    expect(split('SELECT 1; /* a; b')).toEqual(['SELECT 1;', ' /* a; b']);
    expect(split('SELECT 1; /* a; b *')).toEqual(['SELECT 1;', ' /* a; b *']);
  });

  it('should not treat the backslash as an escape character', () => {
    expect(split("SELECT SPLIT(a, '\\') FROM t; SELECT 2")).toEqual([
      "SELECT SPLIT(a, '\\') FROM t;",
      ' SELECT 2'
    ]);
  });

  it('should handle escaped quotes', () => {
    expect(split("SELECT 'it''s; x'; SELECT 2")).toEqual(["SELECT 'it''s; x';", ' SELECT 2']);
  });
});
