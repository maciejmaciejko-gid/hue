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

import * as ApiUtils from 'api/utils';
import { CancellablePromise } from 'api/cancellablePromise';
import DataCatalogEntry, { SAMPLE_ON_REQUEST } from 'catalog/DataCatalogEntry';
import { fetchFlinkSample, POLL_INTERVAL_MS } from './flinkSample';

describe('flinkSample.ts', () => {
  const entry = {
    path: ['db', 'topic'],
    namespace: { id: 'ns', catalog: 'cat' },
    getConnector: () => ({ id: 'flink', type: 'flink' })
  } as unknown as DataCatalogEntry;
  const running = (token: number) => ({ status: 0, result: { handle: { guid: 'op1', token } } });

  let calls: { url: string; handle?: { guid: string; token: number } }[];
  let respond: ((response: unknown) => void)[];

  const flush = () => jest.advanceTimersByTimeAsync(0);
  const closed = () => calls.filter(call => call.url.includes('close_statement'));

  beforeEach(() => {
    jest.useFakeTimers();
    calls = [];
    respond = [];
    jest.spyOn(ApiUtils, 'post').mockImplementation(((url: string, data: { snippet: string }) => {
      calls.push({ url, handle: JSON.parse(data.snippet).result?.handle });
      return new CancellablePromise(resolve => {
        respond.push(resolve as (response: unknown) => void);
      });
    }) as typeof ApiUtils.post);
  });

  afterEach(() => {
    jest.useRealTimers();
    jest.restoreAllMocks();
  });

  it('should poll until there are rows', async () => {
    const promise = fetchFlinkSample({ entry });
    expect(calls).toEqual([{ url: '/api/v1/editor/sample/db/topic/', handle: undefined }]);
    respond[0](running(0));
    await jest.advanceTimersByTimeAsync(POLL_INTERVAL_MS);
    respond[1](running(1));
    await jest.advanceTimersByTimeAsync(POLL_INTERVAL_MS);
    respond[2]({ status: 0, result: {}, rows: [[1]], full_headers: [{ name: 'c' }] });

    expect(await promise).toEqual(expect.objectContaining({ data: [[1]], meta: [{ name: 'c' }] }));
    expect(calls.map(call => call.handle?.token)).toEqual([undefined, 0, 1]);
    expect(closed()).toEqual([]); // Closed by the server
  });

  it('should close the statement when cancelled', async () => {
    const promise = fetchFlinkSample({ entry });
    respond[0](running(0));
    await flush();
    promise.cancel();

    await expect(promise).rejects.toEqual(SAMPLE_ON_REQUEST);
    await jest.advanceTimersByTimeAsync(POLL_INTERVAL_MS * 4);
    expect(calls.length).toEqual(2);
    expect(closed().map(call => call.handle?.guid)).toEqual(['op1']);
  });

  it('should close the statement when cancelled before it has been started', async () => {
    const promise = fetchFlinkSample({ entry });
    promise.cancel();
    await expect(promise).rejects.toEqual(SAMPLE_ON_REQUEST);
    expect(closed()).toEqual([]);

    respond[0](running(0));
    await flush();
    expect(closed().map(call => call.handle?.guid)).toEqual(['op1']);
  });

  it('should close the statement when the page is closed', async () => {
    const fetchMock = jest.fn().mockResolvedValue({});
    const originalFetch = window.fetch;
    window.fetch = fetchMock;
    const promise = fetchFlinkSample({ entry });
    respond[0](running(0));
    await flush();
    window.dispatchEvent(new Event('pagehide'));

    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(fetchMock.mock.calls[0][1].keepalive).toBeTruthy();
    expect(fetchMock.mock.calls[0][1].body.get('snippet')).toContain('op1');
    promise.cancel();
    await expect(promise).rejects.toBeDefined();
    window.dispatchEvent(new Event('pagehide'));
    expect(fetchMock).toHaveBeenCalledTimes(1);
    window.fetch = originalFetch;
  });
});
