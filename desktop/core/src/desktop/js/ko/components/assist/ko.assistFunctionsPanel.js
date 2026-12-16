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
import { escape, escapeRegExp } from 'lodash';

import { CONFIG_REFRESHED_TOPIC } from 'config/events';
import { filterEditorConnectors } from 'config/hueConfig';
import componentUtils from 'ko/components/componentUtils';
import { HUE_DROP_DOWN_COMPONENT } from 'ko/components/ko.dropDown';
import sqlReferenceRepository from 'sql/reference/sqlReferenceRepository';
import {
  canDescribeAllUdfs,
  CLEAR_UDF_CACHE_EVENT,
  DESCRIBE_UDF_EVENT,
  describeAllUdfs,
  getUdfCategories,
  UDF_DESCRIBED_EVENT
} from 'sql/reference/sqlUdfRepository';
import {
  ACTIVE_UDF_SCOPE_CHANGED_EVENT,
  getActiveUdfScope,
  getUdfScopeKey
} from 'sql/reference/udfScope';
import { formatSignature, getShortSignature } from 'sql/reference/udfSignature';
import huePubSub from 'utils/huePubSub';
import I18n from 'utils/i18n';
import { getFromLocalStorage, setInLocalStorage } from 'utils/storageUtils';

export const NAME = 'assist-functions-panel';
// prettier-ignore
const TEMPLATE = `
  <div class="assist-inner-panel">
    <div class="assist-flex-panel">
      <div class="assist-flex-header">
        <div class="assist-inner-header">
          <div class="function-dialect-dropdown" style="display: inline-block" data-bind="
              component: {
                name: '${ HUE_DROP_DOWN_COMPONENT }',
                params: {
                  fixedPosition: true,
                  value: activeConnectorUdfs,
                  entries: availableConnectorUdfs,
                  linkTitle: '${I18n('Selected type')}'
                 }
              }
            "></div>
            <div class="pull-right" style="margin-right: 15px;" data-bind="with: activeConnectorUdfs">
               <!-- ko ifnot: loading() || describing() -->
                 <a class="inactive-action" href="javascript:void(0)" data-bind="click: refresh" title="${I18n('Refresh')}">
                   <i class="pointer fa fa-refresh"></i>
                 </a>
               <!-- /ko -->
               <!-- ko if: loading() || describing() -->
                 <i class="fa fa-refresh fa-spin blue"></i>
               <!-- /ko -->
            </div>
        </div>
      </div>
      <!-- ko with: activeConnectorUdfs -->
        <!-- ko hueSpinner: { spin: loading, center: true, size: 'large' } --><!-- /ko -->
        <!-- ko ifnot: loading -->
          <div class="assist-flex-search">
            <div class="assist-filter">
              <form autocomplete="off">
                <input class="clearable" data-testid="assist-udfs--filter--input" type="text" ${ window.PREVENT_AUTOFILL_INPUT_ATTRS } placeholder="Filter..." data-bind="clearable: query, value: query, valueUpdate: 'afterkeydown'">
              </form>
            </div>
          </div>
          <div data-bind="css: { 'assist-flex-fill': !selectedFunction(), 'assist-flex-half': selectedFunction() }">
            <!-- ko ifnot: query -->
              <ul class="assist-function-categories" data-bind="foreach: categories">
                <li>
                  <a class="black-link" href="javascript: void(0);" data-bind="toggle: open"><i class="fa fa-fw" data-bind="css: { 'fa-chevron-right': !open(), 'fa-chevron-down': open }"></i> <span data-bind="text: name"></span></a>
                  <ul class="assist-functions" data-bind="slideVisible: open, foreach: functions">
                    <li data-bind="tooltip: { title: description, placement: 'left', delay: 1000 }">
                      <a class="assist-field-link" href="javascript: void(0);" data-bind="draggableText: { text: draggable, meta: { type: 'function' } }, css: { 'blue': $parents[1].selectedFunction() === $data }, multiClick: { click: function () { $parents[1].selectedFunction($data); }, dblClick: function () { huePubSub.publish('editor.insert.at.cursor', { text: draggable }); } }, text: shortSignature"></a>
                    </li>
                  </ul>
                </li>
              </ul>
            <!-- /ko -->
            <!-- ko if: query -->
              <!-- ko if: filteredFunctions().length > 0 -->
              <ul class="assist-functions" data-bind="foreach: filteredFunctions">
                <li data-bind="tooltip: { title: description, placement: 'left', delay: 1000 }">
                  <a class="assist-field-link" href="javascript: void(0);" data-bind="draggableText: { text: draggable, meta: { type: 'function' } }, css: { 'blue': $parent.selectedFunction() === $data }, multiClick: { click: function () { $parent.selectedFunction($data); }, dblClick: function () { huePubSub.publish('editor.insert.at.cursor', { text: draggable }); } }, html: signatureMatch"></a>
                </li>
              </ul>
              <!-- /ko -->
              <!-- ko if: filteredFunctions().length === 0 -->
              <ul class="assist-functions">
                <li class="assist-no-entries">${I18n('No results found.')}</li>
              </ul>
              <!-- /ko -->
            <!-- /ko -->
          </div>
          <!-- ko if: selectedFunction -->
            <div class="assist-flex-half assist-function-details" data-bind="with: selectedFunction">
              <!-- ko hueSpinner: { spin: !loaded(), center: true, size: 'large' } --><!-- /ko -->
              <!-- ko if: loaded -->
              <div class="assist-panel-close"><button class="close" data-bind="click: function() { $parent.selectedFunction(null); }">&times;</button></div>
              <div class="assist-function-signature blue" data-bind="draggableText: { text: draggable, meta: { type: 'function' } }, text: formattedSignature, event: { 'dblclick': function () { huePubSub.publish('editor.insert.at.cursor', { text: draggable }); } }"></div>
              <!-- ko if: description -->
              <div data-bind="html: descriptionMatch"></div>
              <!-- /ko -->
              <!-- /ko -->
            </div>
          <!-- /ko -->
        <!-- /ko -->
      <!-- /ko -->
    </div>
  </div>
`;

// The signatures are shown as HTML when filtering and can contain types like <STRING>
const highlightSignature = (signature, lowerCaseQuery) => {
  const index = lowerCaseQuery ? signature.toLowerCase().indexOf(lowerCaseQuery) : -1;
  if (index === -1) {
    return escape(signature);
  }
  const end = index + lowerCaseQuery.length;
  return `${escape(signature.slice(0, index))}<b>${escape(signature.slice(index, end))}</b>${escape(
    signature.slice(end)
  )}`;
};

class ConnectorUdfCategories {
  constructor(connector) {
    this.connector = connector;
    this.loading = ko.observable(true);
    this.describing = ko.observable(false);
    this.initialized = false;
    this.scope = undefined;

    this.label = this.connector.displayName;

    this.categories = ko.observableArray([]);

    this.query = ko.observable().extend({ rateLimit: 400 });

    this.selectedFunction = ko.observable();

    this.selectedFunction.subscribe(selectedUdf => {
      if (selectedUdf) {
        if (!selectedUdf.category.open()) {
          selectedUdf.category.open(true);
        }
        if (!selectedUdf.loaded()) {
          huePubSub.publish(DESCRIBE_UDF_EVENT, {
            connector: this.connector,
            sqlReferenceProvider: sqlReferenceRepository,
            udfName: selectedUdf.name,
            scope: this.scope
          });
        }
      }
    });

    huePubSub.subscribe(UDF_DESCRIBED_EVENT, details => {
      // TODO: Show UDFs from databases in the assist functions panel
      if (
        !details.database &&
        details.connector.id === this.connector.id &&
        getUdfScopeKey(details.scope) === getUdfScopeKey(this.scope)
      ) {
        this.categories().some(category =>
          category.functions.some(udf => {
            if (udf.name === details.udf.name) {
              udf.loaded(details.udf.described);
              udf.signature(details.udf.signature);
              udf.description(details.udf.description);
              udf.descriptionMatch(details.udf.description);
              udf.loaded(details.udf.described);
              return true;
            }
          })
        );
      }
    });

    let scopeTimeout = -1;
    huePubSub.subscribe(ACTIVE_UDF_SCOPE_CHANGED_EVENT, connector => {
      if (this.initialized && connector.id === this.connector.id) {
        // The catalog and database are often set right after each other
        window.clearTimeout(scopeTimeout);
        scopeTimeout = window.setTimeout(() => {
          if (getActiveUdfScope(this.connector) !== this.scope) {
            this.selectedFunction(undefined);
            this.getUdfs();
          }
        }, 100);
      }
    });

    this.filteredFunctions = ko.pureComputed(() => {
      const result = [];
      if (this.loading()) {
        return result;
      }
      const lowerCaseQuery = this.query().toLowerCase();
      const replaceRegexp = new RegExp('(' + escapeRegExp(lowerCaseQuery) + ')', 'i');
      this.categories().forEach(category => {
        category.functions.forEach(fn => {
          if (fn.signature().toLowerCase().indexOf(lowerCaseQuery) === 0) {
            fn.weight = 2;
            fn.descriptionMatch(fn.description());
            result.push(fn);
          } else if (fn.signature().toLowerCase().indexOf(lowerCaseQuery) !== -1) {
            fn.weight = 1;
            fn.descriptionMatch(fn.description());
            result.push(fn);
          } else if (
            fn.description() &&
            fn.description().toLowerCase().indexOf(lowerCaseQuery) !== -1
          ) {
            fn.descriptionMatch(fn.description().replace(replaceRegexp, '<b>$1</b>'));
            fn.weight = 0;
            result.push(fn);
          } else if (fn.descriptionMatch() !== fn.description()) {
            fn.descriptionMatch(fn.description());
          }
        });
      });
      result.sort((a, b) => {
        if (a.weight !== b.weight) {
          return b.weight - a.weight;
        }
        return a.signature().localeCompare(b.signature());
      });
      return result;
    });
  }

  async init() {
    if (this.initialized) {
      return;
    }
    this.initialized = true;
    await this.getUdfs();
  }

  async refresh() {
    this.loading(true);
    huePubSub.publish(CLEAR_UDF_CACHE_EVENT, {
      connector: this.connector,
      callback: async () => {
        await this.getUdfs();
        await this.describeAll();
      }
    });
  }

  async describeAll() {
    if (!canDescribeAllUdfs(this.connector) || this.describing()) {
      return;
    }
    this.describing(true);
    const scope = this.scope;
    try {
      const described = new Map();
      (await describeAllUdfs(sqlReferenceRepository, this.connector, scope)).forEach(category => {
        Object.values(category.functions).forEach(udf => {
          if (udf.described) {
            described.set(udf.name, udf);
          }
        });
      });
      if (scope !== this.scope) {
        return; // The functions of another catalog or database are shown by now
      }
      this.categories().forEach(category => {
        category.functions.forEach(fn => {
          const udf = described.get(fn.name);
          if (udf && !fn.loaded()) {
            fn.signature(udf.signature);
            fn.description(udf.description);
            fn.descriptionMatch(udf.description);
            fn.loaded(true);
          }
        });
      });
    } finally {
      this.describing(false);
    }
  }

  async getUdfs() {
    this.loading(true);
    const scope = getActiveUdfScope(this.connector);
    this.scope = scope;
    const categories = [];
    const functions = await getUdfCategories(
      sqlReferenceRepository,
      this.connector,
      undefined,
      scope
    );
    if (scope !== this.scope) {
      return; // The catalog or database has changed in the meantime
    }
    const openCategories = new Set(
      this.categories()
        .filter(category => category.open())
        .map(category => category.name)
    );
    functions.forEach(category => {
      const koCategory = {
        name: category.name,
        open: ko.observable(openCategories.has(category.name)),
        functions: Object.keys(category.functions).map(key => {
          const fn = category.functions[key];
          const signature = ko.observable(fn.signature);
          const shortSignature = ko.pureComputed(() => getShortSignature(signature()));
          return {
            name: fn.name,
            draggable: fn.draggable,
            signature,
            shortSignature,
            formattedSignature: ko.pureComputed(() => formatSignature(signature())),
            signatureMatch: ko.pureComputed(() =>
              highlightSignature(shortSignature(), (this.query() || '').toLowerCase())
            ),
            description: ko.observable(fn.description),
            descriptionMatch: ko.observable(fn.description),
            loaded: ko.observable(fn.described)
          };
        })
      };
      koCategory.functions.forEach(fn => {
        fn.category = koCategory;
      });
      categories.push(koCategory);
    });
    this.categories(categories);
    this.loading(false);
  }
}

class AssistFunctionsPanel {
  constructor(params) {
    this.categories = {};

    this.activeConnector = params.activeConnector;

    this.availableConnectorUdfs = ko.observableArray();
    this.activeConnectorUdfs = ko.observable();

    this.activeConnectorUdfs.subscribe(async activeConnectorUdfs => {
      await activeConnectorUdfs.init();
      setInLocalStorage(
        'assist.function.panel.active.connector.type',
        activeConnectorUdfs.connector.type
      );
    });

    const setCategoriesFromConnector = connector => {
      this.availableConnectorUdfs().some(availableConnectorUdfs => {
        if (availableConnectorUdfs.connector.type === connector.type) {
          this.activeConnectorUdfs(availableConnectorUdfs);
          return true;
        }
      });
    };

    this.activeConnector.subscribe(connector => {
      if (connector) {
        setCategoriesFromConnector(connector);
      }
    });

    const configUpdated = () => {
      const lastActiveConnectorType =
        (this.activeConnector() && this.activeConnector().type) ||
        getFromLocalStorage('assist.function.panel.active.connector.type');

      const availableConnectorUdfs = filterEditorConnectors(
        connector => connector.dialect && sqlReferenceRepository.hasUdfCategories(connector.dialect)
      ).map(connector => new ConnectorUdfCategories(connector));

      availableConnectorUdfs.sort((a, b) =>
        a.connector.displayName.localeCompare(b.connector.displayName)
      );

      this.availableConnectorUdfs(availableConnectorUdfs);

      let activeConnectorUdfs;

      if (lastActiveConnectorType) {
        activeConnectorUdfs = this.availableConnectorUdfs().find(
          connectorUdf => connectorUdf.connector.type === lastActiveConnectorType
        );
      }

      if (!activeConnectorUdfs && this.availableConnectorUdfs().length) {
        activeConnectorUdfs = this.availableConnectorUdfs()[0];
      }

      this.activeConnectorUdfs(activeConnectorUdfs);

      setCategoriesFromConnector(this.activeConnector());
    };

    configUpdated();
    huePubSub.subscribe(CONFIG_REFRESHED_TOPIC, configUpdated);
  }
}

componentUtils.registerStaticComponent(NAME, AssistFunctionsPanel, TEMPLATE);

export default AssistFunctionsPanel;
