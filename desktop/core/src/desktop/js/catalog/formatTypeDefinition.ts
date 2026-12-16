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

const INDENT = '  ';

/**
 * Formats a type definition with one line per field, nested fields are indented:
 *
 *   ROW<
 *     `id` BIGINT,
 *     `tags` ARRAY<ROW<
 *       `name` STRING
 *     >>
 *   >
 */
export const formatTypeDefinition = (type: string): string => {
  // The open brackets, true for the ones of a row
  const brackets: boolean[] = [];
  const newLine = () => '\n' + INDENT.repeat(brackets.filter(Boolean).length);
  let result = '';

  for (let i = 0; i < type.length; i++) {
    const char = type[i];
    if (char === '`' || char === "'") {
      // Quoted field names and comments can contain any character, a doubled quote is an escaped one and is handled as
      // two quoted parts
      const end = type.indexOf(char, i + 1);
      result += end === -1 ? type.slice(i) : type.slice(i, end + 1);
      i = end === -1 ? type.length : end;
    } else if (char === '<') {
      const isRow = /\b(?:ROW|STRUCT)\s*$/i.test(result) && type[i + 1] !== '>';
      brackets.push(isRow);
      result += isRow ? char + newLine() : char;
    } else if (char === '>') {
      result = brackets.pop() ? result.trimEnd() + newLine() + char : result + char;
    } else if (char === '(') {
      // E.g. DECIMAL(10, 2)
      const end = type.indexOf(')', i);
      result += end === -1 ? type.slice(i) : type.slice(i, end + 1);
      i = end === -1 ? type.length : end;
    } else if (char === ',' && brackets[brackets.length - 1]) {
      result += char + newLine();
      while (type[i + 1] === ' ') {
        i++;
      }
    } else {
      result += char;
    }
  }
  return result;
};
