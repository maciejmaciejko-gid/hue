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

import pytest

from notebook.connectors.flink_sql_types import (
  extract_nested_type,
  FlinkTypeParseError,
  parse_column,
  parse_type,
)


class TestFlinkSqlTypes(object):

  def test_scalar_types(self):
    assert parse_type('INT') == {'type': 'int'}
    assert parse_type('STRING NOT NULL') == {'type': 'string not null'}
    assert parse_type('DECIMAL(10, 2)') == {'type': 'decimal(10, 2)'}
    assert parse_type('TIMESTAMP(3) *ROWTIME*') == {'type': 'timestamp(3) *rowtime*'}
    assert parse_type('TIMESTAMP_LTZ(3) NOT NULL *PROCTIME*') == {'type': 'timestamp_ltz(3) not null *proctime*'}
    assert parse_type('TIMESTAMP(6) WITH LOCAL TIME ZONE') == {'type': 'timestamp(6) with local time zone'}
    assert parse_type("RAW('java.lang.Object', 'AEZvcmcu')") == {'type': "raw('java.lang.object', 'aezvcmcu')"}

  def test_row(self):
    assert parse_type('ROW<`a` INT, `b` STRING NOT NULL>') == {
      'type': 'row',
      'fields': [
        {'name': 'a', 'type': 'int'},
        {'name': 'b', 'type': 'string not null'},
      ]
    }

  def test_row_with_parentheses_and_unquoted_names(self):
    assert parse_type('ROW(a INT, b DECIMAL(10, 2))') == {
      'type': 'row',
      'fields': [
        {'name': 'a', 'type': 'int'},
        {'name': 'b', 'type': 'decimal(10, 2)'},
      ]
    }

  def test_row_with_descriptions_and_escaped_names(self):
    assert parse_type("ROW<`a``b` INT 'it''s a, description', `with space` STRING> NOT NULL") == {
      'type': 'row',
      'fields': [
        {'name': 'a`b', 'type': 'int', 'comment': "it's a, description"},
        {'name': 'with space', 'type': 'string'},
      ]
    }

  def test_row_in_row(self):
    assert parse_type('ROW<`id` BIGINT, `address` ROW<`city` STRING, `geo` ROW<`lat` DOUBLE, `lon` DOUBLE>>>') == {
      'type': 'row',
      'fields': [
        {'name': 'id', 'type': 'bigint'},
        {'name': 'address', 'type': 'row', 'fields': [
          {'name': 'city', 'type': 'string'},
          {'name': 'geo', 'type': 'row', 'fields': [
            {'name': 'lat', 'type': 'double'},
            {'name': 'lon', 'type': 'double'},
          ]},
        ]},
      ]
    }

  def test_array_map_multiset(self):
    assert parse_type('ARRAY<STRING>') == {'type': 'array', 'item': {'type': 'string'}}
    assert parse_type('MULTISET<INT NOT NULL>') == {'type': 'multiset', 'item': {'type': 'int not null'}}
    assert parse_type('MAP<STRING, DECIMAL(10, 2)> NOT NULL') == {
      'type': 'map', 'key': {'type': 'string'}, 'value': {'type': 'decimal(10, 2)'}
    }

  def test_nested_collections(self):
    assert parse_type('MAP<STRING, ARRAY<ROW<`a` INT, `b` MAP<INT, ROW<`c` STRING>>>>>') == {
      'type': 'map',
      'key': {'type': 'string'},
      'value': {'type': 'array', 'item': {'type': 'row', 'fields': [
        {'name': 'a', 'type': 'int'},
        {'name': 'b', 'type': 'map', 'key': {'type': 'int'}, 'value': {'type': 'row', 'fields': [
          {'name': 'c', 'type': 'string'},
        ]}},
      ]}}
    }

  def test_unparsable_type_is_returned_as_scalar(self):
    assert parse_type('ROW<`a` INT') == {'type': 'row<`a` int'}

  def test_parse_column(self):
    assert parse_column('tags', 'ARRAY<STRING>') == {
      'name': 'tags', 'comment': '', 'type': 'array', 'item': {'type': 'string'}
    }

  def test_extract_nested_type(self):
    tree = parse_column(
      'col', 'ROW<`address` ROW<`city` STRING>, `tags` ARRAY<ROW<`name` STRING>>, `attrs` MAP<STRING, ROW<`v` INT>>>'
    )

    assert extract_nested_type(tree, 'address') == {
      'name': 'address', 'type': 'row', 'fields': [{'name': 'city', 'type': 'string'}]
    }
    assert extract_nested_type(tree, 'address/city') == {'name': 'city', 'type': 'string'}
    assert extract_nested_type(tree, 'ADDRESS/City') == {'name': 'city', 'type': 'string'}
    assert extract_nested_type(tree, 'tags/item') == {
      'name': 'item', 'type': 'row', 'fields': [{'name': 'name', 'type': 'string'}]
    }
    assert extract_nested_type(tree, 'tags/item/name') == {'name': 'name', 'type': 'string'}
    assert extract_nested_type(tree, 'tags/name') == {'name': 'name', 'type': 'string'}
    assert extract_nested_type(tree, 'attrs/key') == {'name': 'key', 'type': 'string'}
    assert extract_nested_type(tree, 'attrs/value/v') == {'name': 'v', 'type': 'int'}
    assert extract_nested_type(tree, 'attrs/v') == {'name': 'v', 'type': 'int'}

    with pytest.raises(FlinkTypeParseError):
      extract_nested_type(tree, 'address/unknown')
