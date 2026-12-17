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

import * as ko from 'knockout';

import { SAMPLE_ON_REQUEST } from 'catalog/DataCatalogEntry';

class MetastoreTableSamples {
  /**
   * @param {Object} options
   * @param {MetastoreTable} options.metastoreTable
   */
  constructor(options) {
    this.rows = ko.observableArray();
    this.headers = ko.observableArray();
    this.metastoreTable = options.metastoreTable;

    this.hasErrors = ko.observable(false);
    this.errorMessage = ko.observable();
    this.onRequest = ko.observable(false);
    this.refreshRequested = false;
    this.isFlink = options.metastoreTable.catalogEntry.getDialect() === 'flink';
    this.closed = false;
    this.samplePromise = undefined;
    this.loaded = ko.observable(false);
    this.loading = ko.observable(false);

    this.preview = {
      headers: ko.observableArray(),
      rows: ko.observableArray()
    };
  }

  load() {
    if (this.loaded()) {
      return;
    }
    const refreshCache = this.refreshRequested;
    this.refreshRequested = false;
    this.hasErrors(false);
    if (this.isFlink && this.closed) {
      // The user has left the table before its details were loaded
      this.onRequest(true);
      this.loaded(true);
      return;
    }
    this.onRequest(false);
    this.loading(true);
    this.cancel();
    const samplePromise = this.metastoreTable.catalogEntry.getSample({
      refreshCache,
      cancellable: this.isFlink
    });
    this.samplePromise = samplePromise;
    samplePromise
      .then(sample => {
        this.rows(sample.data);
        this.headers(sample.meta.map(meta => meta.name));
        this.preview.rows(this.rows().slice(0, 3));
        this.preview.headers(this.headers());
      })
      .catch(message => {
        if (message === SAMPLE_ON_REQUEST) {
          this.onRequest(true);
        } else {
          this.errorMessage(message);
          this.hasErrors(true);
        }
      })
      .finally(() => {
        if (this.samplePromise === samplePromise) {
          this.loading(false);
          this.loaded(true);
        }
      });
  }

  /**
   * Stops fetching the sample. Only for Flink, where the job behind the sample might never end.
   */
  cancel() {
    if (this.isFlink && this.samplePromise) {
      this.samplePromise.cancel();
    }
  }

  /**
   * To be called when the table is opened, or closed by going to another table, database, app etc.
   */
  setOpen(open) {
    this.closed = !open;
    if (!open) {
      this.cancel();
    }
  }

  /**
   * Fetches the sample, also when it's only loaded on request (Flink).
   */
  refresh() {
    this.loaded(false);
    this.refreshRequested = true;
    this.load();
  }
}

export default MetastoreTableSamples;
