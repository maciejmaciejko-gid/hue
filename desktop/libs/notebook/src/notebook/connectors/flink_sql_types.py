#!/usr/bin/env python
# Licensed to Cloudera, Inc. under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  Cloudera, Inc. licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
Parser of Flink SQL data type strings, as returned by DESCRIBE <table>, e.g.:

  ROW<`id` BIGINT NOT NULL, `address` ROW<`city` STRING, `tags` ARRAY<STRING>> 'Postal address'>
  MAP<STRING, ARRAY<ROW<`a` INT, `b` DECIMAL(10, 2)>>>
  MULTISET<STRING>

It returns the same tree as the Hive metastore parser (metastore.parser) so that the assist panel and the editor
autocomplete can browse nested types:

  ROW      -> {'type': 'row', 'fields': [{'name': ..., 'type': ..., ...}, ...]}
  ARRAY    -> {'type': 'array', 'item': {...}}
  MULTISET -> {'type': 'multiset', 'item': {...}}
  MAP      -> {'type': 'map', 'key': {...}, 'value': {...}}
  other    -> {'type': '<the type in lower case, e.g. "decimal(10, 2) not null">'}

Nested types are parsed recursively, e.g. a ROW can contain a ROW, an ARRAY of ROWs, a MAP of ARRAYs, etc.
"""

class FlinkTypeParseError(Exception):
  pass


def parse_column(name, type_string, comment=None):
  """
  Returns a dictionary of a Flink column's type metadata and any complex or nested type info.
  """
  column = {
    'name': name,
    'comment': comment or '',
  }
  column.update(parse_type(type_string))
  return column


def parse_type(type_string):
  """
  Returns the type tree of a Flink type string. A type that can't be parsed is returned as a scalar type.
  """
  try:
    parser = _FlinkTypeParser(type_string)
    parsed = parser.parse_type()
    parser.skip_whitespace()
    if not parser.at_end():
      raise FlinkTypeParseError('Unexpected text at position %d' % parser.pos)
    return parsed
  except FlinkTypeParseError:
    return {'type': ' '.join(type_string.split()).lower()}


def extract_nested_type(parse_tree, nested_path):
  """
  Returns the sub-tree of the parse tree for a nested path like 'address/tags/item' or 'attributes/value/city'.
  """
  subtree = parse_tree

  for token in [token for token in nested_path.strip('/').split('/') if token]:
    if token in ('item', 'key', 'value') and token in subtree:
      subtree = dict(subtree[token], name=token)
    elif 'fields' in subtree:
      field = next((f for f in subtree['fields'] if f['name'] == token), None)
      if field is None:
        field = next((f for f in subtree['fields'] if f['name'].lower() == token.lower()), None)
      if field is None:
        raise FlinkTypeParseError('Invalid nested type path: %s' % nested_path)
      subtree = field
    elif subtree.get('type') in ('array', 'multiset') and 'item' in subtree:
      # Path given without the explicit 'item', e.g. 'tags/city' for tags ARRAY<ROW<city STRING>>
      subtree = _find_field(subtree['item'], token, nested_path)
    elif subtree.get('type') == 'map' and 'value' in subtree:
      subtree = _find_field(subtree['value'], token, nested_path)
    else:
      raise FlinkTypeParseError('Invalid nested type path: %s' % nested_path)

  return subtree


def _find_field(subtree, token, nested_path):
  for field in subtree.get('fields', []):
    if field['name'] == token:
      return field
  raise FlinkTypeParseError('Invalid nested type path: %s' % nested_path)


class _FlinkTypeParser(object):
  _BRACKETS = {'<': '>', '(': ')'}

  def __init__(self, type_string):
    self.s = type_string or ''
    self.pos = 0

  def at_end(self):
    return self.pos >= len(self.s)

  def peek(self):
    return self.s[self.pos] if self.pos < len(self.s) else ''

  def skip_whitespace(self):
    while not self.at_end() and self.s[self.pos].isspace():
      self.pos += 1

  def expect(self, char):
    self.skip_whitespace()
    if self.peek() != char:
      raise FlinkTypeParseError('Expected "%s" at position %d in "%s"' % (char, self.pos, self.s))
    self.pos += 1

  def read_word(self):
    self.skip_whitespace()
    start = self.pos
    while not self.at_end() and (self.s[self.pos].isalnum() or self.s[self.pos] == '_'):
      self.pos += 1
    if start == self.pos:
      raise FlinkTypeParseError('Expected a type name at position %d in "%s"' % (self.pos, self.s))
    return self.s[start:self.pos]

  def read_quoted(self, quote):
    # Reads a quoted string where the quote is escaped by doubling it, e.g. `a``b` or 'it''s'
    self.expect(quote)
    result = []
    while True:
      if self.at_end():
        raise FlinkTypeParseError('Unterminated %s in "%s"' % (quote, self.s))
      char = self.s[self.pos]
      self.pos += 1
      if char == quote:
        if self.peek() == quote:
          result.append(quote)
          self.pos += 1
        else:
          return ''.join(result)
      else:
        result.append(char)

  def read_field_name(self):
    self.skip_whitespace()
    if self.peek() == '`':
      return self.read_quoted('`')
    if self.peek() == '"':
      return self.read_quoted('"')
    return self.read_word()

  def read_type_tail(self, stop_at_quote):
    """
    Consumes the rest of a type up to the next ',', '>' or ')' at the current nesting level: precision, scale,
    'NOT NULL', 'WITH LOCAL TIME ZONE', '*ROWTIME*', RAW('class', 'snapshot') arguments, etc.
    """
    start = self.pos
    depth = 0
    while not self.at_end():
      char = self.s[self.pos]
      if char in ("'", '`', '"'):
        if depth == 0 and char == "'" and stop_at_quote:
          break  # Description of a ROW field
        self.read_quoted(char)
        continue
      if char in self._BRACKETS:
        depth += 1
      elif char in self._BRACKETS.values() or char == ',':
        if depth == 0:
          break
        if char != ',':
          depth -= 1
      self.pos += 1
    return self.s[start:self.pos]

  def parse_type(self, in_row=False):
    self.skip_whitespace()
    start = self.pos
    name = self.read_word()
    lower_name = name.lower()
    self.skip_whitespace()

    if lower_name in ('array', 'multiset') and self.peek() == '<':
      self.pos += 1
      result = {'type': lower_name, 'item': self.parse_type()}
      self.expect('>')
    elif lower_name == 'map' and self.peek() == '<':
      self.pos += 1
      key = self.parse_type()
      self.expect(',')
      value = self.parse_type()
      self.expect('>')
      result = {'type': 'map', 'key': key, 'value': value}
    elif lower_name == 'row' and self.peek() in ('<', '('):
      closing = self._BRACKETS[self.peek()]
      self.pos += 1
      result = {'type': 'row', 'fields': self.parse_row_fields(closing)}
    else:
      self.pos = start
      tail = self.read_type_tail(stop_at_quote=in_row)
      return {'type': ' '.join(tail.split()).lower()}

    # Constraints after a complex type, e.g. ROW<...> NOT NULL
    self.read_type_tail(stop_at_quote=in_row)
    return result

  def parse_row_fields(self, closing):
    fields = []
    self.skip_whitespace()
    if self.peek() == closing:
      self.pos += 1
      return fields

    while True:
      field = {'name': self.read_field_name()}
      field.update(self.parse_type(in_row=True))
      self.skip_whitespace()
      if self.peek() == "'":
        field['comment'] = self.read_quoted("'")
        self.skip_whitespace()
      fields.append(field)

      if self.peek() == ',':
        self.pos += 1
      elif self.peek() == closing:
        self.pos += 1
        return fields
      else:
        raise FlinkTypeParseError('Expected "," or "%s" at position %d in "%s"' % (closing, self.pos, self.s))
