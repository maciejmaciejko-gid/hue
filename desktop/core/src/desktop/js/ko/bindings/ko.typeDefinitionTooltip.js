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

import { registerBinding } from './bindingUtils';
import { formatTypeDefinition } from 'catalog/formatTypeDefinition';

export const NAME = 'typeDefinitionTooltip';

const SHOW_DELAY = 300;
const HIDE_DELAY = 200;
const MARGIN = 8;

/**
 * Shows a formatted type definition, with one line per field, when hovering the element. A native tooltip is cut off for
 * long definitions, this one can be scrolled.
 */
registerBinding(NAME, {
  init: (element, valueAccessor) => {
    let tooltip;
    let timeout = -1;

    const hide = () => {
      window.clearTimeout(timeout);
      if (tooltip) {
        tooltip.remove();
        tooltip = undefined;
        document.removeEventListener('scroll', onScroll, true);
      }
    };

    const onScroll = event => {
      if (event.target !== tooltip) {
        hide();
      }
    };

    const hideLater = () => {
      window.clearTimeout(timeout);
      timeout = window.setTimeout(hide, HIDE_DELAY);
    };

    const show = () => {
      tooltip = document.createElement('pre');
      tooltip.className = 'type-definition-tooltip';
      tooltip.textContent = formatTypeDefinition(ko.unwrap(valueAccessor()) || '');
      tooltip.addEventListener('mouseenter', () => window.clearTimeout(timeout));
      tooltip.addEventListener('mouseleave', hideLater);

      // Inside the popover, if any, as that one closes when the mouse leaves it
      (element.closest('.hue-popover') || document.body).appendChild(tooltip);

      const target = element.getBoundingClientRect();
      const { width, height } = tooltip.getBoundingClientRect();
      const fitsBelow = target.bottom + height + MARGIN <= window.innerHeight;
      const top = fitsBelow ? target.bottom : target.top - height;
      const left = Math.min(target.left, window.innerWidth - width - MARGIN);
      tooltip.style.top = `${Math.max(MARGIN, top)}px`;
      tooltip.style.left = `${Math.max(MARGIN, left)}px`;
      document.addEventListener('scroll', onScroll, true);
    };

    const onEnter = () => {
      window.clearTimeout(timeout);
      if (!tooltip) {
        timeout = window.setTimeout(show, SHOW_DELAY);
      }
    };

    element.addEventListener('mouseenter', onEnter);
    element.addEventListener('mouseleave', hideLater);

    ko.utils.domNodeDisposal.addDisposeCallback(element, () => {
      hide();
      element.removeEventListener('mouseenter', onEnter);
      element.removeEventListener('mouseleave', hideLater);
    });
  }
});
