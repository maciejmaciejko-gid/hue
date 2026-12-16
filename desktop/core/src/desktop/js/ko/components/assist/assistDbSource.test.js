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

import { CancellablePromise } from 'api/cancellablePromise';
import * as contextCatalog from 'catalog/contextCatalog';
import dataCatalog from 'catalog/dataCatalog';
import AssistDbSource from './assistDbSource';
import { ASSIST_CATALOG_SELECTED_EVENT } from './events';
import huePubSub from 'utils/huePubSub';

const flush = () => new Promise(resolve => setTimeout(resolve, 0));

const createNamespace = catalog => ({
  id: 'catalog_' + catalog,
  name: catalog,
  catalog,
  status: 'CREATED',
  computes: [{ id: 'default', name: 'default', type: 'direct' }]
});

const createSource = dialect =>
  new AssistDbSource({
    i18n: {},
    type: dialect,
    name: dialect,
    connector: { id: dialect, dialect },
    navigationSettings: {}
  });

describe('assistDbSource.js', () => {
  let catalogs;

  beforeEach(() => {
    localStorage.clear();
    window.HUE_URLS = {};
    catalogs = ['default_catalog', 'abc'];
    jest
      .spyOn(contextCatalog, 'getNamespaces')
      .mockImplementation(async () => ({ namespaces: catalogs.map(createNamespace) }));
    jest.spyOn(dataCatalog, 'getEntry').mockImplementation(async ({ namespace, connector }) => ({
      getChildren: () =>
        CancellablePromise.resolve(
          ['db1', 'db2'].map(name => ({
            name,
            path: [name],
            namespace,
            isTableOrView: () => false,
            isView: () => false,
            getDialect: () => connector.dialect,
            isDatabase: () => true,
            isField: () => false,
            isColumn: () => false,
            isModel: () => false,
            hasPossibleChildren: () => true,
            getConnector: () => connector,
            getSourceMeta: () => CancellablePromise.resolve({}),
            loadNavigatorMetaForChildren: () => CancellablePromise.resolve([])
          }))
        ),
      loadNavigatorMetaForChildren: () => CancellablePromise.resolve([])
    }));
  });

  afterEach(() => jest.restoreAllMocks());

  it('should only show the namespaces for dialects with catalogs', () => {
    expect(createSource('flink').showNamespaces).toBeTruthy();
    expect(createSource('hive').showNamespaces).toBeFalsy();
  });

  it('should load the databases and notify the editor when a catalog is selected', async () => {
    const source = createSource('flink');
    const onSelect = jest.fn();
    const sub = huePubSub.subscribe(ASSIST_CATALOG_SELECTED_EVENT, onSelect);

    await source.loadNamespaces();
    await flush();

    expect(source.selectedNamespace().name).toEqual('default_catalog');
    expect(onSelect).not.toHaveBeenCalled();

    source.selectNamespace(source.namespaces()[1]);
    await flush();

    expect(source.selectedNamespace().databases()).toHaveLength(2);
    expect(onSelect).toHaveBeenCalledTimes(1);
    expect(onSelect.mock.calls[0][0].namespace.catalog).toEqual('abc');
    sub.remove();
  });

  it('should restore the last selected catalog', async () => {
    const source = createSource('flink');
    await source.loadNamespaces();
    source.selectNamespace(source.namespaces()[1]);

    const otherSource = createSource('flink');
    await otherSource.loadNamespaces();

    expect(otherSource.selectedNamespace().name).toEqual('abc');
  });

  it('should follow USE statements', async () => {
    const source = createSource('flink');
    await source.loadNamespaces();

    source.followCatalogChange({ type: 'use', catalog: 'abc', database: 'db2' });
    await flush();

    expect(source.selectedNamespace().name).toEqual('abc');
    expect(source.selectedNamespace().selectedDatabase().catalogEntry.name).toEqual('db2');
  });

  it('should keep the selection for an unknown catalog', async () => {
    const source = createSource('flink');
    await source.loadNamespaces();

    source.followCatalogChange({ type: 'use', catalog: 'missing' });
    await flush();

    expect(source.selectedNamespace().name).toEqual('default_catalog');
  });
});
