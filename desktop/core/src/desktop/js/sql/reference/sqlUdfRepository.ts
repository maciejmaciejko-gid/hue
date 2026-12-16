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

import {
  SqlReferenceProvider,
  UdfArgument,
  UdfCategory,
  UdfCategoryFunctions,
  UdfDetails
} from 'sql/reference/types';
import { Connector } from 'config/types';
import { matchesType } from './typeUtils';
import I18n from 'utils/i18n';
import huePubSub from 'utils/huePubSub';
import { clearUdfCache, getCachedUdfCategories, setCachedUdfCategories } from './apiCache';
import { ApiUdf, fetchDescribe, fetchDescribedUdfs, fetchUdfs } from './apiUtils';

export const CLEAR_UDF_CACHE_EVENT = 'hue.clear.udf.cache';
export const DESCRIBE_UDF_EVENT = 'hue.describe.udf';
export const UDF_DESCRIBED_EVENT = 'hue.udf.described';

const IGNORED_UDF_REGEX = /^[!=$%&*+-/<>^|~]+$/;

const mergedUdfPromises: { [attr: string]: Promise<UdfCategory[]> } = {};

const getMergedUdfKey = (connector: Connector, database?: string): string => {
  let key = connector.id;
  if (database) {
    key += '_' + database;
  }
  return key;
};

const findUdfsToAdd = (
  apiUdfs: UdfDetails[],
  existingCategories: UdfCategory[]
): UdfCategoryFunctions => {
  const existingUdfNames = new Set();
  existingCategories.forEach(category => {
    Object.keys(category.functions).forEach(udfName => {
      existingUdfNames.add(udfName.toUpperCase());
    });
  });

  const result: UdfCategoryFunctions = {};

  apiUdfs.forEach(apiUdf => {
    if (
      !result[apiUdf.name] &&
      !existingUdfNames.has(apiUdf.name.toUpperCase()) &&
      !IGNORED_UDF_REGEX.test(apiUdf.name)
    ) {
      result[apiUdf.name] = apiUdf;
    }
  });

  return result;
};

const applyDescription = (udf: UdfDetails, apiUdf: Partial<ApiUdf>): void => {
  if (apiUdf.description) {
    udf.description = apiUdf.description;
  }
  if (apiUdf.signature) {
    udf.signature = apiUdf.signature;
  }
  udf.described = true;
};

const mergeWithApiUdfs = async (
  categories: UdfCategory[],
  connector: Connector,
  database?: string,
  cachedCategories?: UdfCategory[]
) => {
  const apiUdfs = await fetchUdfs(connector, database);

  if (apiUdfs.length) {
    const additionalUdfs = findUdfsToAdd(apiUdfs, categories);
    if (Object.keys(additionalUdfs).length) {
      // Keep what has been described earlier, the list from the API only contains the names
      cachedCategories?.forEach(category => {
        Object.values(category.functions).forEach(cachedUdf => {
          const udf = additionalUdfs[cachedUdf.name];
          if (udf && cachedUdf.described) {
            applyDescription(udf, cachedUdf);
          }
        });
      });
      const generalCategory = {
        name: I18n('General'),
        functions: additionalUdfs
      };
      categories.unshift(generalCategory);
    }
  }
};

export const getUdfCategories = async (
  sqlReferenceProvider: SqlReferenceProvider,
  connector: Connector,
  database?: string
): Promise<UdfCategory[]> => {
  const promiseKey = getMergedUdfKey(connector, database);
  if (!mergedUdfPromises[promiseKey]) {
    mergedUdfPromises[promiseKey] = new Promise(async resolve => {
      const cachedCategories = await getCachedUdfCategories(connector, database);
      if (cachedCategories) {
        resolve(cachedCategories);
      }
      let categories: UdfCategory[] = [];
      if (connector.dialect && sqlReferenceProvider.hasUdfCategories(connector.dialect)) {
        // Copied as the reference is shared and the UDFs from the API are added to the categories below
        categories = (await sqlReferenceProvider.getUdfCategories(connector.dialect)).map(
          category => {
            const functions: UdfCategoryFunctions = {};
            Object.keys(category.functions).forEach(key => {
              functions[key] = { ...category.functions[key], described: true };
            });
            return { ...category, functions };
          }
        );
      }
      await mergeWithApiUdfs(categories, connector, database, cachedCategories);
      await setCachedUdfCategories(connector, database, categories);
      resolve(categories);
    });
  }

  return await mergedUdfPromises[promiseKey];
};

export const canDescribeAllUdfs = (connector: Connector): boolean => connector.dialect === 'flink';

/**
 * Fetches the signatures of all the UDFs that haven't been described yet and returns the updated categories.
 */
export const describeAllUdfs = async (
  sqlReferenceProvider: SqlReferenceProvider,
  connector: Connector
): Promise<UdfCategory[]> => {
  const [categories, apiUdfs] = await Promise.all([
    getUdfCategories(sqlReferenceProvider, connector),
    fetchDescribedUdfs(connector)
  ]);
  if (apiUdfs.length) {
    const apiUdfIndex = new Map(apiUdfs.map(apiUdf => [apiUdf.name, apiUdf]));
    categories.forEach(category => {
      Object.values(category.functions).forEach(udf => {
        const apiUdf = apiUdfIndex.get(udf.name);
        if (apiUdf && !udf.described) {
          applyDescription(udf, apiUdf);
        }
      });
    });
    await setCachedUdfCategories(connector, undefined, categories);
  }
  return categories;
};

export const findUdf = async (
  sqlReferenceProvider: SqlReferenceProvider,
  connector: Connector,
  functionName: string
): Promise<UdfDetails[]> => {
  const categories = await getUdfCategories(sqlReferenceProvider, connector);
  const found: UdfDetails[] = [];
  categories.forEach(category => {
    if (category.functions[functionName]) {
      found.push(category.functions[functionName]);
    }
  });
  return found;
};

export const getReturnTypesForUdf = async (
  sqlReferenceProvider: SqlReferenceProvider,
  connector: Connector,
  functionName: string
): Promise<string[]> => {
  if (!functionName) {
    return ['T'];
  }
  const udfs = await findUdf(sqlReferenceProvider, connector, functionName);
  if (!udfs.length) {
    let returnTypesPresent = false;
    const returnTypes = new Set<string>();
    udfs.forEach(udf => {
      if (udf.returnTypes) {
        returnTypesPresent = true;
        udf.returnTypes.forEach(type => returnTypes.add(type));
      }
    });
    if (returnTypesPresent) {
      return [...returnTypes];
    }
  }

  return ['T'];
};

export const getUdfsWithReturnTypes = async (
  sqlReferenceProvider: SqlReferenceProvider,
  connector: Connector,
  returnTypes: string[],
  includeAggregate?: boolean,
  includeAnalytic?: boolean
): Promise<UdfDetails[]> => {
  const categories = await getUdfCategories(sqlReferenceProvider, connector);
  const result: UdfDetails[] = [];
  categories.forEach(category => {
    if (
      (!category.isAnalytic && !category.isAggregate) ||
      (includeAggregate && category.isAggregate) ||
      (includeAnalytic && category.isAnalytic)
    ) {
      Object.keys(category.functions).forEach(udfName => {
        const udf = category.functions[udfName];
        if (
          !returnTypes ||
          (connector.dialect && matchesType(connector.dialect, returnTypes, udf.returnTypes))
        ) {
          result.push(udf);
        }
      });
    }
  });
  result.sort((a, b) => a.name.localeCompare(b.name));
  return result;
};

export const getArgumentDetailsForUdf = async (
  sqlReferenceProvider: SqlReferenceProvider,
  connector: Connector,
  functionName: string,
  argumentPosition: number
): Promise<UdfArgument[]> => {
  const foundFunctions = await findUdf(sqlReferenceProvider, connector, functionName);
  if (!foundFunctions.length) {
    return [{ type: 'T' }];
  }

  const possibleArguments: UdfArgument[] = [];
  foundFunctions.forEach(foundFunction => {
    const args = foundFunction.arguments;
    if (argumentPosition > args.length) {
      possibleArguments.push(...args[args.length - 1].filter(type => type.multiple));
    } else {
      possibleArguments.push(...args[argumentPosition - 1]);
    }
  });
  return possibleArguments;
};

const findUdfInCategories = (
  categories: UdfCategory[],
  udfName: string
): UdfDetails | undefined => {
  let foundUdf = undefined;
  categories.some(category =>
    Object.values(category.functions).some(udf => {
      if (udf.name === udfName) {
        foundUdf = udf;
        return true;
      }
    })
  );
  return foundUdf;
};

huePubSub.subscribe(
  DESCRIBE_UDF_EVENT,
  async (details: {
    sqlReferenceProvider: SqlReferenceProvider;
    connector: Connector;
    udfName: string;
    database?: string;
  }): Promise<void> => {
    const categories = await getUdfCategories(
      details.sqlReferenceProvider,
      details.connector,
      details.database
    );
    const foundUdf = findUdfInCategories(categories, details.udfName);
    if (foundUdf && !foundUdf.described) {
      const apiUdf = await fetchDescribe(details.connector, foundUdf, details.database);
      if (apiUdf) {
        applyDescription(foundUdf, apiUdf);
        await setCachedUdfCategories(details.connector, details.database, categories);
        huePubSub.publish(UDF_DESCRIBED_EVENT, {
          connector: details.connector,
          database: details.database,
          udf: foundUdf
        });
      }
    }
  }
);

huePubSub.subscribe(
  CLEAR_UDF_CACHE_EVENT,
  async (details: { connector: Connector; callback: () => void }) => {
    await clearUdfCache(details.connector);
    Object.keys(mergedUdfPromises).forEach(key => {
      if (key === details.connector.id || key.startsWith(details.connector.id + '_')) {
        delete mergedUdfPromises[key];
      }
    });
    if (details.callback) {
      details.callback();
    }
  }
);
