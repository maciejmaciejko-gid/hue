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

import type { Connector } from 'config/types';
import type { SqlReferenceProvider } from './reference/types';
import sqlUtils from './sqlUtils';

describe('sqlUtils.ts', () => {
  describe('backTickIfNeeded', () => {
    const trinoConnector = { dialect: 'trino', dialect_properties: {} } as unknown as Connector;
    const sqlReferenceProvider = {
      getReservedKeywords: jest.fn().mockResolvedValue(new Set(['SELECT', 'TABLE']))
    } as unknown as SqlReferenceProvider;

    const quote = (identifier: string, forceAppendBacktick?: boolean) =>
      sqlUtils.backTickIfNeeded(
        trinoConnector,
        identifier,
        sqlReferenceProvider,
        forceAppendBacktick
      );

    it('should use double quotes for Trino when no identifier quote is configured', async () => {
      expect(await quote('my-table')).toEqual('"my-table"');
    });

    it('should quote each part of a catalog.schema identifier', async () => {
      expect(await quote('hive.default')).toEqual('"hive"."default"');
    });

    it('should not quote an identifier that is already quoted', async () => {
      expect(await quote('"hive"')).toEqual('"hive"');
      expect(await quote('"hive"."default"')).toEqual('"hive"."default"');
    });

    it('should quote reserved keywords and identifiers that start with a digit', async () => {
      expect(await quote('table')).toEqual('"table"');
      expect(await quote('1table')).toEqual('"1table"');
    });

    it('should not quote a plain identifier', async () => {
      expect(await quote('orders')).toEqual('orders');
    });

    it('should only append the closing quote when forced', async () => {
      expect(await quote('hive', true)).toEqual('hive"');
    });

    it('should quote a single identifier with dots as a whole', async () => {
      const flinkConnector = { dialect: 'flink', dialect_properties: {} } as unknown as Connector;
      const quoteSingle = (identifier: string) =>
        sqlUtils.backTickIfNeeded(flinkConnector, identifier, sqlReferenceProvider, false, true);

      expect(await quoteSingle('column.a.b.c')).toEqual('`column.a.b.c`');
      expect(await quoteSingle('column')).toEqual('column');
      expect(await quoteSingle('a`b')).toEqual('`a``b`');
      expect(
        await sqlUtils.backTickIfNeeded(flinkConnector, 'a.b', sqlReferenceProvider, true, true)
      ).toEqual('a.b`');
    });
  });

  describe('backTickIfNeeded for Flink', () => {
    it('should quote dotted database and table names as a single identifier', async () => {
      const connector = { dialect: 'flink', dialect_properties: {} } as unknown as Connector;
      const provider = {
        getReservedKeywords: jest.fn().mockResolvedValue(new Set(['TABLE']))
      } as unknown as SqlReferenceProvider;

      expect(
        await sqlUtils.backTickIfNeeded(
          connector,
          'events-aggregated.authentications-rta.int1',
          provider
        )
      ).toEqual('`events-aggregated.authentications-rta.int1`');
    });
  });

  describe('retrievePrecedingIdentifier', () => {
    it('should return the identifier before the cursor', () => {
      expect(sqlUtils.retrievePrecedingIdentifier('SELECT col', 10)).toEqual('col');
      expect(sqlUtils.retrievePrecedingIdentifier('SELECT col.ab', 13)).toEqual('ab');
      expect(sqlUtils.retrievePrecedingIdentifier('SELECT col.', 11)).toEqual('');
      expect(sqlUtils.retrievePrecedingIdentifier('SELECT `col`.ab', 15)).toEqual('ab');
    });

    it('should return the whole text of an unclosed backticked identifier', () => {
      expect(sqlUtils.retrievePrecedingIdentifier('SELECT `col.a', 13)).toEqual('col.a');
      expect(sqlUtils.retrievePrecedingIdentifier('SELECT `col.a` FROM', 13)).toEqual('col.a');
      expect(sqlUtils.retrievePrecedingIdentifier('SELECT `col`.`a.b', 17)).toEqual('a.b');
      expect(sqlUtils.retrievePrecedingIdentifier('SELECT `my col', 14)).toEqual('col');
    });

    it('should ignore backticks in string literals and comments', () => {
      expect(sqlUtils.retrievePrecedingIdentifier("SELECT '`',col", 14)).toEqual('col');
      expect(sqlUtils.retrievePrecedingIdentifier('SELECT "`", col', 15)).toEqual('col');
      expect(sqlUtils.retrievePrecedingIdentifier("SELECT 'it\\'s `', col", 21)).toEqual('col');
      expect(sqlUtils.retrievePrecedingIdentifier("SELECT '`', `col.a", 18)).toEqual('col.a');
      expect(sqlUtils.retrievePrecedingIdentifier('SELECT /* ` */ col', 18)).toEqual('col');
    });
  });
});
