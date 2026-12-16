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

export interface FlinkCatalogChange {
  type: 'use' | 'ddl';
  catalog?: string;
  database?: string;
}

// The block comment pattern can't match past its end, otherwise many leading comments cause exponential backtracking
const COMMENTS = '(?:\\s|--[^\\n]*(?:\\n|$)|/\\*[^*]*\\*+(?:[^/*][^*]*\\*+)*/)*';
const IDENTIFIER = '(`(?:[^`]|``)+`|[^\\s`.;]+)';

const USE_CATALOG_REGEX = new RegExp(`^${COMMENTS}USE\\s+CATALOG\\s+${IDENTIFIER}\\s*;?\\s*$`, 'i');
const USE_DATABASE_REGEX = new RegExp(
  `^${COMMENTS}USE\\s+(?:${IDENTIFIER}\\s*\\.\\s*)?${IDENTIFIER}\\s*;?\\s*$`,
  'i'
);
const CATALOG_DDL_REGEX = new RegExp(`^${COMMENTS}(?:CREATE|DROP)\\s+CATALOG\\s`, 'i');

const unquote = (identifier: string): string =>
  identifier.startsWith('`') ? identifier.slice(1, -1).replace(/``/g, '`') : identifier;

/**
 * Returns how the given Flink statement affects the current catalog or the catalogs, undefined if it doesn't. "use" is for the statements that
 * change the current catalog or database (USE CATALOG a, USE a.b, USE b) and "ddl" for the ones that create or drop a
 * catalog.
 */
export const getFlinkCatalogChange = (statement: string): FlinkCatalogChange | undefined => {
  let match = statement.match(USE_CATALOG_REGEX);
  if (match) {
    return { type: 'use', catalog: unquote(match[1]) };
  }
  match = statement.match(USE_DATABASE_REGEX);
  if (match) {
    return {
      type: 'use',
      ...(match[1] ? { catalog: unquote(match[1]) } : undefined),
      database: unquote(match[2])
    };
  }
  if (CATALOG_DDL_REGEX.test(statement)) {
    return { type: 'ddl' };
  }
};
