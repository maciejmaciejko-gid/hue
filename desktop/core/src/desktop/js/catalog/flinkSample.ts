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
import { post } from 'api/utils';
import {
  CLOSE_STATEMENT_URL,
  getAssistConnectorId,
  getEntryUrlPath,
  SAMPLE_URL_PREFIX,
  SampleResponse
} from 'catalog/api';
import DataCatalogEntry, { Sample, SAMPLE_ON_REQUEST } from 'catalog/DataCatalogEntry';
import { GLOBAL_ERROR_TOPIC } from 'reactComponents/GlobalAlert/events';
import { HueAlert } from 'reactComponents/GlobalAlert/types';
import { hueWindow } from 'types/types';
import huePubSub from 'utils/huePubSub';
import sleep from 'utils/timing/sleep';

export const POLL_INTERVAL_MS = 500;

/**
 * Closes the statement while the page is being closed, when regular requests are dropped by the browser.
 */
const closeOnPageHide = (data: Record<string, string>): void => {
  const { CSRF_TOKEN, HUE_BASE_URL } = window as hueWindow & { CSRF_TOKEN?: string };
  const token = CSRF_TOKEN || '';
  fetch(`${HUE_BASE_URL || ''}${CLOSE_STATEMENT_URL}`, {
    method: 'POST',
    keepalive: true,
    credentials: 'include',
    headers: { 'X-CSRFToken': token, 'X-Requested-With': 'XMLHttpRequest' },
    body: new URLSearchParams({ ...data, csrfmiddlewaretoken: token })
  }).catch(() => {});
};

/**
 * Fetches the sample of a Flink table, view or field.
 *
 * Every sample is a Flink job, which never ends when the source has no new rows. That's why the statement is closed when
 * the sample is cancelled. If it's cancelled before the statement is known, it's closed right after it has been started.
 */
export const fetchFlinkSample = ({
  entry,
  silenceErrors
}: {
  entry: DataCatalogEntry;
  silenceErrors?: boolean;
}): CancellablePromise<Sample> =>
  new CancellablePromise<Sample>(async (resolve, reject, onCancel) => {
    const notebook = JSON.stringify({ type: entry.getConnector().id });
    let handle: unknown;
    let cancelled = false;

    const getSnippet = () =>
      JSON.stringify({
        type: getAssistConnectorId(entry),
        compute: entry.compute,
        catalog: entry.namespace?.catalog,
        result: { handle }
      });

    const requestRows = async (): Promise<SampleResponse> => {
      const response = await post<SampleResponse>(
        `${SAMPLE_URL_PREFIX}${getEntryUrlPath(entry)}`,
        { notebook, snippet: getSnippet(), async: true, operation: '"default"' },
        { silenceErrors: true }
      );
      handle = response.result?.handle; // Not set with the rows, the statement is already closed then
      return response;
    };

    const close = () => {
      if (handle) {
        const snippet = getSnippet();
        handle = undefined;
        post(CLOSE_STATEMENT_URL, { notebook, snippet }, { silenceErrors: true }).catch(() => {});
      }
    };

    const onPageHide = () => {
      if (handle) {
        closeOnPageHide({ notebook, snippet: getSnippet() });
      }
    };

    onCancel(() => {
      cancelled = true;
      close();
      reject(SAMPLE_ON_REQUEST);
    });

    window.addEventListener('pagehide', onPageHide);
    try {
      let response = await requestRows();
      while (!cancelled && !response.rows) {
        await sleep(POLL_INTERVAL_MS);
        if (!cancelled) {
          response = await requestRows();
        }
      }
      if (!cancelled) {
        resolve({
          type: 'table',
          hueTimestamp: Date.now(),
          data: response.rows || [],
          meta: response.full_headers || []
        });
      }
    } catch (err) {
      if (!cancelled) {
        reject(err);
        if (!silenceErrors) {
          huePubSub.publish<HueAlert>(GLOBAL_ERROR_TOPIC, { message: String(err) });
        }
      }
    } finally {
      window.removeEventListener('pagehide', onPageHide);
      close();
    }
  });
