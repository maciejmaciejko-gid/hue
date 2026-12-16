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

import { formatTypeDefinition } from 'catalog/formatTypeDefinition';

const MAX_ARGUMENTS_LENGTH = 30;
const INDENT = '  ';
const ROW_REGEX = /\b(?:ROW|STRUCT)\s*</i;

/**
 * Returns the first variant of a UDF signature, which has one variant per line when the UDF is overloaded, with the
 * arguments limited to the given length, e.g. "JSON_VALUE(<CHARACTER_STRING>, <CHARACTER…)"
 */
export const getShortSignature = (signature: string, maxLength = MAX_ARGUMENTS_LENGTH): string => {
  const variant = signature.trim().split('\n')[0].trim();
  const start = variant.indexOf('(');
  if (start === -1) {
    return variant;
  }
  let depth = 0;
  let end = variant.length;
  for (let i = start; i < variant.length; i++) {
    if (variant[i] === '(') {
      depth++;
    } else if (variant[i] === ')' && --depth === 0) {
      end = i;
      break;
    }
  }
  const args = variant.slice(start + 1, end);
  return `${variant.slice(0, start)}(${
    args.length > maxLength ? args.slice(0, maxLength).trimEnd() + '…' : args
  })`;
};

// Splits "a ROW<`x` INT, `y` INT>, b DECIMAL(10, 2)" into the two arguments
const splitArguments = (args: string): string[] => {
  const result: string[] = [];
  let depth = 0;
  let start = 0;
  for (let i = 0; i < args.length; i++) {
    const char = args[i];
    if (char === '`' || char === "'") {
      const end = args.indexOf(char, i + 1);
      i = end === -1 ? args.length : end;
    } else if (char === '<' || char === '(') {
      depth++;
    } else if (char === ')' || (char === '>' && args[i - 1] !== '=')) {
      // The ">" of a named argument, "name => TYPE", isn't a bracket
      depth--;
    } else if (char === ',' && depth === 0) {
      result.push(args.slice(start, i));
      start = i + 1;
    }
  }
  result.push(args.slice(start));
  return result.map(arg => arg.trim());
};

/**
 * Formats the variants of a UDF signature that have rows as arguments with one line per argument and field, e.g.
 *
 *   fn(
 *     arg0 ROW<
 *       `id` BIGINT,
 *       `name` STRING
 *     >,
 *     arg1 STRING
 *   )
 */
export const formatSignature = (signature: string): string =>
  signature
    .split('\n')
    .map(variant => {
      const start = variant.indexOf('(');
      const end = variant.lastIndexOf(')');
      const args = variant.slice(start + 1, end);
      if (start === -1 || end < start || !ROW_REGEX.test(args)) {
        return variant;
      }
      const formattedArgs = splitArguments(args)
        .map(arg => INDENT + formatTypeDefinition(arg).replace(/\n/g, '\n' + INDENT))
        .join(',\n');
      return `${variant.slice(0, start)}(\n${formattedArgs}\n${variant.slice(end)}`;
    })
    .join('\n');
