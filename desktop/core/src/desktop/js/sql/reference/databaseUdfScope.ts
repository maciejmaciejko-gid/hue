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

import { AutocompleteParseResult, IdentifierChainEntry } from 'parse/types';
import { UdfScope } from './udfScope';

/**
 * Returns the database to suggest functions from when the cursor is after a database, e.g. "SELECT db.|" or
 * "SELECT catalog.db.|". The same position can also be a field of a nested column, so only existing databases of the
 * selected catalog are considered.
 */
export const getDatabaseUdfScope = (
  parseResult: Pick<AutocompleteParseResult, 'suggestColumns' | 'suggestDatabaseFunctions'>,
  databaseNames: string[],
  catalog?: string
): UdfScope | undefined => {
  const chain: IdentifierChainEntry[] =
    (parseResult.suggestDatabaseFunctions || parseResult.suggestColumns)?.identifierChain || [];
  const names = chain.map(entry => ('name' in entry ? entry.name : undefined));
  const database = names.pop();
  const inSelectedCatalog = !names.length || (names.length === 1 && names[0] === catalog);
  return catalog && database && inSelectedCatalog && databaseNames.includes(database)
    ? { catalog, database }
    : undefined;
};
