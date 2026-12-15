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

import AssistDbEntry from './assistDbEntry';
import sqlUtils from 'sql/sqlUtils';

describe('assistDbEntry.js', () => {
  jest.spyOn(sqlUtils, 'backTickIfNeeded').mockImplementation(async (connector, name) => name);

  // Creates the chain of entries for the given path below a table, e.g. [['m', 'map'], ['key', 'string']]
  const createEntry = (dialect, path) => {
    const createCatalogEntry = (name, type, isTableOrView = false) => ({
      name,
      getDialect: () => dialect,
      getConnector: () => ({ dialect }),
      isTableOrView: () => isTableOrView,
      isArray: () => type === 'array',
      isMap: () => type === 'map',
      isMultiset: () => type === 'multiset',
      isMapValue: () => name === 'value'
    });
    let entry = { catalogEntry: createCatalogEntry('t', 'table', true), sourceType: dialect };
    path.forEach(([name, type]) => {
      const child = Object.create(AssistDbEntry.prototype);
      child.catalogEntry = createCatalogEntry(name, type);
      child.parent = entry;
      child.sourceType = dialect;
      entry = child;
    });
    return entry;
  };

  const complexName = async (dialect, path) => await createEntry(dialect, path).getComplexName();

  it('should create Flink element access for arrays and map values', async () => {
    expect(await complexName('flink', [['r', 'row'], ['f', 'string']])).toEqual('r.f');
    expect(
      await complexName('flink', [
        ['arr', 'array'],
        ['item', 'row'],
        ['f', 'string']
      ])
    ).toEqual('arr[1].f');
    expect(
      await complexName('flink', [
        ['m', 'map'],
        ['value', 'row'],
        ['f', 'string']
      ])
    ).toEqual("m['key'].f");
  });

  it('should use MAP_KEYS for Flink map keys', async () => {
    expect(
      await complexName('flink', [
        ['m', 'map'],
        ['key', 'string']
      ])
    ).toEqual('MAP_KEYS(m)');
    expect(
      await complexName('flink', [
        ['r', 'row'],
        ['m', 'map'],
        ['key', 'row'],
        ['f', 'string']
      ])
    ).toEqual('MAP_KEYS(r.m)[1].f');
  });

  it('should use the multiset itself for Flink multiset elements', async () => {
    expect(
      await complexName('flink', [
        ['tags', 'multiset'],
        ['item', 'row'],
        ['f', 'string']
      ])
    ).toEqual('tags');
  });

  it('should not change other dialects', async () => {
    expect(await complexName('hive', [['s', 'struct'], ['f', 'string']])).toEqual('s.f');
    expect(
      await complexName('hive', [
        ['m', 'map'],
        ['key', 'string']
      ])
    ).toEqual('m.key');
  });
});
