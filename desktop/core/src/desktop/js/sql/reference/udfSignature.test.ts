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

import { formatSignature, getShortSignature } from './udfSignature';

describe('udfSignature.ts', () => {
  it.each([
    ['UPPER(<CHARACTER_STRING>)', 'UPPER(<CHARACTER_STRING>)'],
    ['f()', 'f()'],
    ['a = b', 'a = b'],
    ['concat(<STRING>...)\nconcat(<BYTES>...)', 'concat(<STRING>...)'],
    ['f(DECIMAL(1, 2), x) => INT', 'f(DECIMAL(1, 2), x)'],
    [`f(${'x'.repeat(30)})`, `f(${'x'.repeat(30)})`],
    [`f(${'x'.repeat(31)})`, `f(${'x'.repeat(30)}…)`]
  ])('should shorten "%s"', (signature, expected) => {
    expect(getShortSignature(signature)).toEqual(expected);
  });

  it('should put the arguments and the fields of rows on their own lines', () => {
    expect(
      formatSignature(
        'c.udf.fn(arg0 STRING)\nc.udf.fn(arg0 ROW<`id,(` BIGINT, `amount` DECIMAL(10, 2), `geo` ROW<`pos` MAP<STRING, INT>>>, arg1 STRING)'
      )
    ).toEqual(
      [
        'c.udf.fn(arg0 STRING)',
        'c.udf.fn(',
        '  arg0 ROW<',
        '    `id,(` BIGINT,',
        '    `amount` DECIMAL(10, 2),',
        '    `geo` ROW<',
        '      `pos` MAP<STRING, INT>',
        '    >',
        '  >,',
        '  arg1 STRING',
        ')'
      ].join('\n')
    );
  });

  it('should format named arguments', () => {
    expect(formatSignature('fn(r => ROW<`a` INT>, mode => STRING)')).toEqual(
      'fn(\n  r => ROW<\n    `a` INT\n  >,\n  mode => STRING\n)'
    );
  });

  it.each(['f()', 'a = b', 'f(<STRING>...)\nf(DECIMAL(1, 2), MAP<STRING, INT>)', 'f(ROW<'])(
    'should not change "%s"',
    signature => {
      expect(formatSignature(signature)).toEqual(signature);
    }
  );
});
