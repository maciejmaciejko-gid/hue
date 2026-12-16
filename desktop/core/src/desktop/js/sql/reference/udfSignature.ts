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

const MAX_ARGUMENTS_LENGTH = 30;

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
