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

import { Connector } from 'config/types';
import huePubSub from 'utils/huePubSub';
import * as apiCache from './apiCache';
import * as apiUtils from './apiUtils';
import {
  CLEAR_UDF_CACHE_EVENT,
  describeAllUdfs,
  findUdf,
  getUdfCategories
} from './sqlUdfRepository';
import { SqlReferenceProvider, UdfCategory } from './types';
import { UdfScope } from './udfScope';

describe('sqlUdfRepository.ts describe', () => {
  const connector = { id: 'flink', dialect: 'flink' } as Connector;

  const reference: UdfCategory[] = [
    {
      name: 'Aggregate',
      functions: {
        avg: {
          name: 'avg',
          returnTypes: ['T'],
          arguments: [],
          signature: 'avg(col)',
          draggable: ''
        }
      }
    }
  ];

  const provider = {
    getUdfCategories: async () => reference,
    hasUdfCategories: () => true
  } as unknown as SqlReferenceProvider;

  let cache: UdfCategory[] | undefined;

  const clear = () =>
    new Promise<void>(resolve =>
      huePubSub.publish(CLEAR_UDF_CACHE_EVENT, { connector, callback: resolve })
    );

  beforeEach(async () => {
    jest.spyOn(apiCache, 'clearUdfCache').mockImplementation(async () => {
      cache = undefined;
    });
    jest
      .spyOn(apiCache, 'getCachedUdfCategories')
      .mockImplementation(async () => cache as UdfCategory[]);
    jest.spyOn(apiCache, 'setCachedUdfCategories').mockImplementation(async (_, __, categories) => {
      cache = JSON.parse(JSON.stringify(categories));
      return categories;
    });
    jest
      .spyOn(apiUtils, 'fetchUdfs')
      .mockImplementation(async () =>
        apiUtils.adaptApiFunctions([{ name: 'avg' }, { name: 'LIKE' }])
      );
    jest.spyOn(apiUtils, 'fetchDescribedUdfs').mockImplementation(async () => [
      { name: 'avg', signature: 'avg(<NUMERIC>)' },
      { name: 'LIKE', signature: 'LIKE(<STRING>, <STRING>)' }
    ]);
    await clear();
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  const like = async () => (await findUdf(provider, connector, 'LIKE'))[0];

  it('should not mark the functions from the API as described after a refresh', async () => {
    expect((await like()).described).toBeFalsy();
    await clear();

    expect((await like()).described).toBeFalsy();
    expect(reference).toHaveLength(1);
  });

  it('should add the signatures of all the functions and keep the ones from the reference', async () => {
    await describeAllUdfs(provider, connector);

    expect(await like()).toMatchObject({ signature: 'LIKE(<STRING>, <STRING>)', described: true });
    expect((await findUdf(provider, connector, 'avg'))[0].signature).toEqual('avg(col)');
  });

  it('should keep the described signatures in the cache when the functions are listed again', async () => {
    await describeAllUdfs(provider, connector);
    const described = cache;
    await clear();
    cache = described;

    await getUdfCategories(provider, connector);
    await new Promise(resolve => setTimeout(resolve, 0));

    expect(cache).not.toBe(described);
    expect(cache?.[0].functions.LIKE.signature).toEqual('LIKE(<STRING>, <STRING>)');
  });

  it('should keep the functions of different catalogs apart', async () => {
    const names = async (scope?: UdfScope) =>
      (await getUdfCategories(provider, connector, undefined, scope)).flatMap(category =>
        Object.keys(category.functions)
      );
    cache = undefined;
    jest
      .spyOn(apiCache, 'getCachedUdfCategories')
      .mockImplementation(async () => undefined as never);
    const fetchSpy = jest
      .spyOn(apiUtils, 'fetchUdfs')
      .mockImplementation(async (_, __, ___, scope) =>
        apiUtils.adaptApiFunctions([{ name: `fn_${scope?.catalog}` }])
      );

    expect(await names({ catalog: 'a', database: 'db' })).toContain('fn_a');
    expect(await names({ catalog: 'b', database: 'db' })).toEqual(['fn_b', 'avg']);
    fetchSpy.mockClear();
    expect(await names({ catalog: 'a', database: 'db' })).not.toContain('fn_b');
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it('should keep the signatures when the catalog changes', async () => {
    const store: { [key: string]: UdfCategory[] } = {};
    jest
      .spyOn(apiCache, 'getCachedUdfCategories')
      .mockImplementation(async (_, key) => store[key || '']);
    jest
      .spyOn(apiCache, 'setCachedUdfCategories')
      .mockImplementation(async (_, key, categories) => (store[key || ''] = categories));
    jest
      .spyOn(apiUtils, 'fetchUdfs')
      .mockImplementation(async () => apiUtils.adaptApiFunctions([{ name: 'upper' }]));
    jest
      .spyOn(apiUtils, 'fetchDescribedUdfs')
      .mockImplementation(async () => [{ name: 'upper', signature: 'upper(x)' }]);

    await describeAllUdfs(provider, connector, { catalog: 'c' });
    const categories = await getUdfCategories(provider, connector, undefined, { catalog: 'd' });
    expect(categories[0].functions.upper.signature).toEqual('upper(x)');
  });
});
