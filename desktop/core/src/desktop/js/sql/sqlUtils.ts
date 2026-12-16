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

import { Cancellable, CancellablePromise } from 'api/cancellablePromise';
import { applyCancellable } from 'catalog/catalogUtils';
import DataCatalogEntry from 'catalog/DataCatalogEntry';

import dataCatalog from 'catalog/dataCatalog';
import { IdentifierChainEntry, ParsedLocation, ParsedTable } from 'parse/types';
import sqlReferenceRepository from 'sql/reference/sqlReferenceRepository';
import {
  CommentDetails,
  Suggestion
} from 'apps/editor/components/aceEditor/autocomplete/AutocompleteResults';
import { Compute, Connector, Namespace } from 'config/types';
import { SqlReferenceProvider } from './reference/types';
import { findUnclosedBacktickStart } from './unclosedBacktick';

const identifierEquals = (a?: string, b?: string): boolean =>
  !!a &&
  !!b &&
  a.replace(/^\s*`/, '').replace(/`\s*$/, '').toLowerCase() ===
    b.replace(/^\s*`/, '').replace(/`\s*$/, '').toLowerCase();

const autocompleteFilter = (filter: string, entries: Suggestion[]): Suggestion[] => {
  const lowerCaseFilter = filter.toLowerCase();
  return entries.filter(suggestion => {
    // TODO: Extend with fuzzy matches
    let foundIndex = suggestion.value.toLowerCase().indexOf(lowerCaseFilter);
    if (foundIndex !== -1) {
      if (
        foundIndex === 0 ||
        (suggestion.filterValue && suggestion.filterValue.toLowerCase().startsWith(lowerCaseFilter))
      ) {
        suggestion.filterWeight = 3;
      } else {
        suggestion.filterWeight = 2;
      }
    } else if (
      suggestion.details &&
      (<CommentDetails>suggestion.details).comment &&
      !lowerCaseFilter.includes(' ')
    ) {
      foundIndex = (<CommentDetails>suggestion.details).comment
        .toLowerCase()
        .indexOf(lowerCaseFilter);
      if (foundIndex !== -1) {
        suggestion.filterWeight = 1;
        suggestion.matchComment = true;
      }
    }
    if (foundIndex !== -1) {
      suggestion.matchIndex = foundIndex;
      suggestion.matchLength = filter.length;
      return true;
    }
    return false;
  });
};

export interface SortOverride {
  partitionColumnsFirst?: boolean;
}

const sortSuggestions = (
  suggestions: Suggestion[],
  filter: string,
  sortOverride?: SortOverride | null
): void => {
  suggestions.sort((a, b) => {
    if (filter) {
      if (
        typeof a.filterWeight !== 'undefined' &&
        typeof b.filterWeight !== 'undefined' &&
        b.filterWeight !== a.filterWeight
      ) {
        return b.filterWeight - a.filterWeight;
      }
      if (typeof a.filterWeight !== 'undefined' && typeof b.filterWeight === 'undefined') {
        return -1;
      }
      if (typeof a.filterWeight === 'undefined' && typeof b.filterWeight !== 'undefined') {
        return 1;
      }
    }
    if (sortOverride && sortOverride.partitionColumnsFirst) {
      if (a.partitionKey && !b.partitionKey) {
        return -1;
      }
      if (b.partitionKey && !a.partitionKey) {
        return 1;
      }
    }
    const aWeight = (a.category.weight || 0) + (a.weightAdjust || 0);
    const bWeight = (b.category.weight || 0) + (b.weightAdjust || 0);
    if (typeof aWeight !== 'undefined' && typeof bWeight !== 'undefined' && bWeight !== aWeight) {
      return bWeight - aWeight;
    }
    if (typeof aWeight !== 'undefined' && typeof bWeight === 'undefined') {
      return -1;
    }
    if (typeof aWeight === 'undefined' && typeof bWeight !== 'undefined') {
      return 1;
    }
    return a.value.localeCompare(b.value);
  });
};

const identifierChainToPath = (identifierChain: IdentifierChainEntry[]): string[] =>
  identifierChain.map(identifier => identifier.name);

export const resolveCatalogEntry = (options: {
  connector: Connector;
  namespace: Namespace;
  compute: Compute;
  temporaryOnly?: boolean;
  cachedOnly?: boolean;
  cancellable?: boolean;
  identifierChain?: IdentifierChainEntry[];
  tables?: ParsedTable[];
}): CancellablePromise<DataCatalogEntry> => {
  const promise = new CancellablePromise<DataCatalogEntry>((resolve, reject, onCancel) => {
    const cancellablePromises: Cancellable[] = [];

    onCancel(() => {
      cancellablePromises.forEach(cancellable => cancellable.cancel());
    });
    if (!options.identifierChain) {
      reject();
      return;
    }

    const findInTree = (currentEntry: DataCatalogEntry, fieldsToGo: string[]): void => {
      if (fieldsToGo.length === 0) {
        reject();
        return;
      }

      let nextField: string;
      if (currentEntry.getType() === 'map') {
        nextField = 'value';
      } else if (currentEntry.getType() === 'array') {
        nextField = 'item';
      } else {
        nextField = fieldsToGo.shift() || '';
      }

      const childPromise = currentEntry.getChildren({
        cancellable: !!options.cancellable,
        cachedOnly: !!options.cachedOnly,
        silenceErrors: true
      });

      cancellablePromises.push(childPromise);

      childPromise
        .then(childEntries => {
          let foundEntry = undefined;
          childEntries.some((childEntry: { name: string }) => {
            if (identifierEquals(childEntry.name, nextField)) {
              foundEntry = childEntry;
              return true;
            }
          });
          if (foundEntry && fieldsToGo.length) {
            findInTree(foundEntry, fieldsToGo);
          } else if (foundEntry) {
            resolve(foundEntry);
          } else {
            reject();
          }
        })
        .catch(reject);
    };

    const findTable = (tablesToGo: ParsedTable[]): void => {
      if (tablesToGo.length === 0) {
        reject();
        return;
      }

      const nextTable = tablesToGo.pop();
      if (nextTable && typeof nextTable.subQuery !== 'undefined') {
        findTable(tablesToGo);
        return;
      }

      const childPromise = dataCatalog.getChildren({
        connector: options.connector,
        namespace: options.namespace,
        compute: options.compute,
        path: identifierChainToPath((nextTable && nextTable.identifierChain) || []),
        cachedOnly: !!options.cachedOnly,
        cancellable: !!options.cancellable,
        temporaryOnly: !!options.temporaryOnly,
        silenceErrors: true
      });

      cancellablePromises.push(childPromise);

      childPromise
        .then(childEntries => {
          let foundEntry = undefined;
          childEntries.some((childEntry: { name: string }) => {
            if (
              options.identifierChain &&
              options.identifierChain.length &&
              identifierEquals(childEntry.name, options.identifierChain[0].name)
            ) {
              foundEntry = childEntry;
              return true;
            }
          });

          if (foundEntry && options.identifierChain && options.identifierChain.length > 1) {
            findInTree(foundEntry, identifierChainToPath(options.identifierChain.slice(1)));
          } else if (foundEntry) {
            resolve(foundEntry);
          } else {
            findTable(tablesToGo);
          }
        })
        .catch(reject);
    };

    if (options.tables) {
      findTable(options.tables.concat());
    } else {
      dataCatalog
        .getEntry({
          namespace: options.namespace,
          compute: options.compute,
          connector: options.connector,
          path: [],
          cachedOnly: !!options.cachedOnly,
          temporaryOnly: !!options.temporaryOnly
        })
        .then(entry => {
          if (options.identifierChain) {
            findInTree(entry, identifierChainToPath(options.identifierChain));
          }
        });
    }
  });

  return applyCancellable(promise, options);
};

// Same characters as the default identifier regex of the Ace autocompleter
const IDENTIFIER_CHAR_REGEX = /[a-zA-Z_0-9$\-\u00A2-\uFFFF]/;

/**
 * Returns the identifier that precedes the cursor and that will be replaced by an autocomplete suggestion. When the
 * cursor is inside an unclosed backticked identifier without whitespace the whole quoted text is returned, as it
 * can contain dots, i.e. for "SELECT `col.a|" it returns "col.a" and not just "a". Backticks in string literals and
 * comments are ignored.
 */
const retrievePrecedingIdentifier = (line: string, column: number): string => {
  const textBeforeCursor = line.substring(0, column);
  const backtickStart = findUnclosedBacktickStart(textBeforeCursor);
  if (backtickStart !== -1) {
    const quotedPartial = textBeforeCursor.substring(backtickStart + 1);
    if (!/\s/.test(quotedPartial)) {
      return quotedPartial;
    }
  }
  let start = textBeforeCursor.length;
  while (start > 0 && IDENTIFIER_CHAR_REGEX.test(textBeforeCursor[start - 1])) {
    start--;
  }
  return textBeforeCursor.substring(start);
};

export default {
  autocompleteFilter: autocompleteFilter,
  /**
   * Quotes the identifier if needed. By default a dotted identifier is considered as multi-part (e.g. catalog.schema)
   * and each part is quoted separately, set singleIdentifier for names that are a single identifier, like columns or
   * fields of nested types, e.g. the column "a.b" is quoted as `a.b` and not as `a`.`b`.
   *
   * For Flink the names of databases, tables and columns are always single identifiers, a dot is part of the name,
   * e.g. the Elasticsearch index `events.auth.int1`.
   */
  backTickIfNeeded: async (
    connector: Connector,
    identifier: string,
    sqlReferenceProvider?: SqlReferenceProvider,
    forceAppendBacktick?: boolean,
    singleIdentifier?: boolean
  ): Promise<string> => {
    // Determine the quote character based on the connector dialect
    let quoteChar =
      (connector.dialect_properties && connector.dialect_properties.sql_identifier_quote) || '`';

    // Use double quotes for Trino
    if (connector.dialect === 'trino') {
      quoteChar = '"';
    }

    if (forceAppendBacktick) {
      return identifier + quoteChar;
    }

    // Check if identifier is already quoted
    if (identifier.startsWith(quoteChar) && identifier.endsWith(quoteChar)) {
      return identifier;
    }
    // Check for multi-part identifiers (e.g., catalog.schema)
    if (!singleIdentifier && connector.dialect !== 'flink' && identifier.includes('.')) {
      // Split the identifier into parts and quote each part separately
      return identifier
        .split('.')
        .map(part => {
          // Quote each part if it is not already quoted
          if (part.startsWith(quoteChar) && part.endsWith(quoteChar)) {
            return part;
          } else {
            return `${quoteChar}${part}${quoteChar}`;
          }
        })
        .join('.');
    }

    const reservedKeywords = await (
      sqlReferenceProvider || sqlReferenceRepository
    ).getReservedKeywords(connector.dialect || 'generic');

    // Quote the identifier if it is a reserved keyword or not a valid SQL identifier
    if (
      reservedKeywords.has(identifier.toUpperCase()) ||
      !/^[A-Za-z][A-Za-z0-9_]*$/.test(identifier)
    ) {
      return quoteChar + identifier.split(quoteChar).join(quoteChar + quoteChar) + quoteChar;
    }

    return identifier;
  },
  locationEquals: (a?: ParsedLocation, b?: ParsedLocation): boolean =>
    !!a &&
    !!b &&
    a.first_line === b.first_line &&
    a.first_column === b.first_column &&
    a.last_line === b.last_line &&
    a.last_column === b.last_column,
  identifierEquals: identifierEquals,
  sortSuggestions: sortSuggestions,
  identifierChainToPath: identifierChainToPath,
  retrievePrecedingIdentifier: retrievePrecedingIdentifier
};
