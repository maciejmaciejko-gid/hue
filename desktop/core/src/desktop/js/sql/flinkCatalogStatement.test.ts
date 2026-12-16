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

import { getFlinkCatalogChange } from './flinkCatalogStatement';

describe('flinkCatalogStatement.ts', () => {
  it('should handle many leading comments', () => {
    const comments = '/* a */ /** b **/ -- c\n'.repeat(2000);
    const start = Date.now();
    expect(getFlinkCatalogChange(`${comments}SELECT 1`)).toBeUndefined();
    expect(getFlinkCatalogChange(`${comments}USE CATALOG b`)).toEqual({
      type: 'use',
      catalog: 'b'
    });
    expect(Date.now() - start).toBeLessThan(1000);
  });

  it('should find the catalog of USE statements', () => {
    expect(getFlinkCatalogChange('USE CATALOG abc')).toEqual({ type: 'use', catalog: 'abc' });
    expect(getFlinkCatalogChange('-- test\n/* a */ use catalog `a.b``c` ;')).toEqual({
      type: 'use',
      catalog: 'a.b`c'
    });
    expect(getFlinkCatalogChange('USE abc.`my.db`;')).toEqual({
      type: 'use',
      catalog: 'abc',
      database: 'my.db'
    });
  });

  it('should find the database of USE statements', () => {
    expect(getFlinkCatalogChange('USE db')).toEqual({ type: 'use', database: 'db' });
    expect(getFlinkCatalogChange('-- a\nuse `my.db`;')).toEqual({ type: 'use', database: 'my.db' });
  });

  it('should find statements that create or drop catalogs', () => {
    expect(getFlinkCatalogChange("CREATE CATALOG abc WITH ('type'='x')")).toEqual({ type: 'ddl' });
    expect(getFlinkCatalogChange('drop catalog if exists abc')).toEqual({ type: 'ddl' });
  });

  it('should ignore other statements', () => {
    expect(getFlinkCatalogChange('SHOW CATALOGS')).toBeUndefined();
    expect(getFlinkCatalogChange("SELECT 'USE CATALOG abc'")).toBeUndefined();
  });
});
