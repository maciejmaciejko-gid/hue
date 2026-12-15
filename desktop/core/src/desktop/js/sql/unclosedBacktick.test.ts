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

import { findUnclosedBacktickStart } from './unclosedBacktick';

describe('unclosedBacktick.ts', () => {
  it('should return the start of an unclosed backticked identifier', () => {
    expect(findUnclosedBacktickStart('SELECT `col.a')).toEqual(7);
    expect(findUnclosedBacktickStart('SELECT `a`.`b.c')).toEqual(11);
    expect(findUnclosedBacktickStart("SELECT '`', `col.a")).toEqual(12);
    expect(findUnclosedBacktickStart('SELECT `a``b')).toEqual(10);
  });

  it('should return -1 outside of a backticked identifier', () => {
    expect(findUnclosedBacktickStart('SELECT col')).toEqual(-1);
    expect(findUnclosedBacktickStart('SELECT `col`.a')).toEqual(-1);
    expect(findUnclosedBacktickStart("SELECT '`',col")).toEqual(-1);
    expect(findUnclosedBacktickStart('SELECT "`", col')).toEqual(-1);
    expect(findUnclosedBacktickStart("SELECT 'a\\'`', col")).toEqual(-1);
    expect(findUnclosedBacktickStart("SELECT 'a''`', col")).toEqual(-1);
    expect(findUnclosedBacktickStart("SELECT '`")).toEqual(-1);
    expect(findUnclosedBacktickStart('SELECT col -- `a')).toEqual(-1);
    expect(findUnclosedBacktickStart('SELECT /* ` */ col')).toEqual(-1);
  });
});
