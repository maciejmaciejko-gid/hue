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

import { getDatabaseUdfScope } from './databaseUdfScope';

describe('databaseUdfScope.ts', () => {
  const chain = (...names: string[]) => ({ identifierChain: names.map(name => ({ name })) });

  it('should return the database before the cursor', () => {
    const expected = { catalog: 'cat', database: 'udf' };
    const suggestColumns = { ...chain('udf'), tables: [] };

    expect(getDatabaseUdfScope({ suggestDatabaseFunctions: chain('udf') }, ['udf'], 'cat')).toEqual(
      expected
    );
    expect(getDatabaseUdfScope({ suggestColumns }, ['udf'], 'cat')).toEqual(expected);
    expect(
      getDatabaseUdfScope({ suggestDatabaseFunctions: chain('cat', 'udf') }, ['udf'], 'cat')
    ).toEqual(expected);
  });

  it.each([[['col']], [['other', 'udf']], [['cat', 'udf', 'x']], [[]]])(
    'should ignore %j',
    names => {
      expect(
        getDatabaseUdfScope({ suggestDatabaseFunctions: chain(...names) }, ['udf'], 'cat')
      ).toBeUndefined();
    }
  );
});
