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

/**
 * Returns the index of the backtick that opens the identifier the end of the given line is in, or -1 when the end
 * of the line is not inside a backticked identifier. Backticks inside string literals and comments are ignored, i.e.
 * for "SELECT '`', `col.a" it returns 12 and for "SELECT '`', col" it returns -1.
 */
export const findUnclosedBacktickStart = (line: string): number => {
  let quote: string | undefined; // the character that opened the current string or identifier
  let quoteStart = -1;
  let i = 0;
  while (i < line.length) {
    const char = line[i];
    if (quote) {
      if (char === '\\' && quote !== '`') {
        i += 2;
        continue;
      }
      if (char === quote) {
        quote = undefined;
      }
    } else if (char === '-' && line[i + 1] === '-') {
      return -1; // The rest of the line is a comment
    } else if (char === '/' && line[i + 1] === '*') {
      const commentEnd = line.indexOf('*/', i + 2);
      if (commentEnd === -1) {
        return -1;
      }
      i = commentEnd + 2;
      continue;
    } else if (char === '`' || char === "'" || char === '"') {
      quote = char;
      quoteStart = i;
    }
    i++;
  }
  return quote === '`' ? quoteStart : -1;
};
