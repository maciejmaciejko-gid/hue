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

import { formatTypeDefinition } from './formatTypeDefinition';

describe('formatTypeDefinition.ts', () => {
  it('should put each field on its own line and indent the nested ones', () => {
    expect(
      formatTypeDefinition(
        'ROW<`id` DECIMAL(10, 2) NOT NULL, `geo` ROW<`city` STRING, `pos` MAP<STRING, INT>>, `alts` ARRAY<ROW<`x` INT, `y` ARRAY<STRING>>>>'
      )
    ).toEqual(
      [
        'ROW<',
        '  `id` DECIMAL(10, 2) NOT NULL,',
        '  `geo` ROW<',
        '    `city` STRING,',
        '    `pos` MAP<STRING, INT>',
        '  >,',
        '  `alts` ARRAY<ROW<',
        '    `x` INT,',
        '    `y` ARRAY<STRING>',
        '  >>',
        '>'
      ].join('\n')
    );
  });

  it('should ignore special characters in field names and comments', () => {
    expect(formatTypeDefinition("ROW<`a,<b``c>` INT 'x, >', `d` INT>")).toEqual(
      "ROW<\n  `a,<b``c>` INT 'x, >',\n  `d` INT\n>"
    );
  });

  it.each(['STRING', '', 'ARRAY<INT>', 'ROW<>', 'ROW<`a', 'DECIMAL(1'])(
    'should handle "%s"',
    type => {
      expect(formatTypeDefinition(type).replace(/\s/g, '')).toEqual(type);
    }
  );
});
