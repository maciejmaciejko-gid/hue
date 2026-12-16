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

import { koSetup } from 'jest/koTestUtils';
import { CONTEXT_SELECTOR_COMPONENT } from './ko.contextSelector';

describe('ko.contextSelector.js', () => {
  const setup = koSetup();

  it('should render component', async () => {
    const element = await setup.renderComponent(CONTEXT_SELECTOR_COMPONENT, {
      connector: { id: 'foo' }
    });

    expect(element.innerHTML).toMatchSnapshot();
  });

  it('should show the active catalog only when the namespace is a catalog', async () => {
    const namespace = ko.observable({ id: 'default', name: 'default' });
    const element = await setup.renderComponent(CONTEXT_SELECTOR_COMPONENT, {
      connector: { id: 'foo' },
      namespace
    });
    const getCatalog = () => element.querySelector('[data-testid="editor--active-catalog"]');
    expect(getCatalog()).toBeNull();

    namespace({ id: 'a', name: 'a', catalog: 'a' });
    expect(getCatalog().textContent).toEqual('a');

    namespace({ id: 'b', name: 'b', catalog: 'b' });
    expect(getCatalog().textContent).toEqual('b');
  });
});
