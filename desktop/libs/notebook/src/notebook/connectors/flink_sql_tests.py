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
import time
from unittest.mock import MagicMock, patch

import pytest
from django.test import TestCase

from desktop.lib.django_test_util import make_logged_in_client
from notebook.connectors.base import QueryError
from notebook.connectors.flink_sql import CATALOG_STATEMENT_REGEX, FlinkSqlApi
from notebook.connectors.flink_sql_types import FlinkTypeParseError, parse_column
from useradmin.models import User


class TestFlinkApi(TestCase):
  TEST_SESSION_HANDLE = '657c12d4-5509-477f-a460-ea6af927906d'
  TEST_OPERATION_HANDLE = '1f6922e4-ec0c-4307-947b-7502757edf1a'

  def setup_method(self, test_method):
    self.client = make_logged_in_client(username='hue_test', groupname='default', recreate=True, is_superuser=False)
    self.user = User.objects.get(username='hue_test')
    self.interpreter = {
      'options': {
        'url': 'https://example.com:8081',
      },
      'name': 'flink',
    }

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_create_session(self, client_mock):
    # given: mock interactions
    mock_client_instance = MagicMock()
    client_mock.return_value = mock_client_instance
    mock_client_instance.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    mock_client_instance.info.return_value = {'version': '2.0.0'}

    # and: FlinkSqlApi instance
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)

    # when
    created_session = flink_api.create_session(lang='flink', properties=None)

    # then
    assert created_session == {'id': self.TEST_SESSION_HANDLE, 'type': 'flink'}
    assert mock_client_instance.session_heartbeat.call_count == 1

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_create_session_with_default_catalog_and_database(self, client_mock):
    # given: mock interactions
    mock_client_instance = MagicMock()
    client_mock.return_value = mock_client_instance
    mock_client_instance.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    mock_client_instance.info.return_value = {'version': '2.0.0'}

    # and: FlinkSqlApi instance with configuration
    self.interpreter['options']['default_catalog'] = 'default_catalog'
    self.interpreter['options']['default_database'] = 'default_database'
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)

    # when
    created_session = flink_api.create_session(lang='flink', properties=None)

    # then
    assert created_session == {'id': self.TEST_SESSION_HANDLE, 'type': 'flink'}
    mock_client_instance.configure_session.assert_called_once_with(
      self.TEST_SESSION_HANDLE, 'USE `default_catalog`.`default_database`'
    )
    assert mock_client_instance.session_heartbeat.call_count == 1

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_autocomplete_tables_and_views(self, client_mock):
    assert self._autocomplete_tables(client_mock, views=['v1']) == [
      {'name': 't1', 'type': 'Table', 'comment': ''},
      {'name': 'v1', 'type': 'View', 'comment': ''},
    ]

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_autocomplete_tables_when_show_views_fails(self, client_mock):
    assert self._autocomplete_tables(client_mock, views=None) == [
      {'name': 't1', 'type': 'Table', 'comment': ''},
      {'name': 'v1', 'type': 'Table', 'comment': ''},
    ]

  def _api_with_results(self, client_mock, results):
    client = client_mock.return_value
    client.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    client.info.return_value = {'version': '2.0.0'}
    client.execute_statement.side_effect = lambda session_handle, statement: {'operationHandle': statement}
    client.fetch_results.side_effect = lambda session_handle, operation_handle, token=0: {
      'resultType': 'PAYLOAD',
      'results': {'data': [{'fields': fields} for fields in results.get(operation_handle, [])]}
    }
    return FlinkSqlApi(self.user, interpreter=self.interpreter), client

  def _statements(self, client):
    return [call.kwargs.get('statement') or call.args[1] for call in client.execute_statement.call_args_list]

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_get_catalogs_default_first(self, client_mock):
    flink_api, _ = self._api_with_results(client_mock, {
      'SHOW CATALOGS': [['b'], ['a'], ['main']], 'SHOW CURRENT CATALOG': [['main']]
    })

    assert flink_api.get_catalogs() == ['main', 'a', 'b']

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_autocomplete_in_catalog(self, client_mock):
    flink_api, client = self._api_with_results(client_mock, {
      'SHOW DATABASES IN `cat`': [['db']],
      'SHOW TABLES IN `cat`.`db`': [['a.b'], ['v']],
      'SHOW VIEWS IN `cat`.`db`': [['v']],
      'DESCRIBE `cat`.`db`.`a.b`': [['id', 'INT']],
    })
    snippet = {'type': 'flink', 'catalog': 'cat'}

    assert flink_api.autocomplete(snippet)['databases'] == ['db']
    assert [t['type'] for t in flink_api.autocomplete(snippet, 'db')['tables_meta']] == ['Table', 'View']
    assert flink_api.autocomplete(snippet, 'db', 'a.b')['columns'] == ['id']
    assert flink_api.autocomplete(snippet, 'db', 'a.b', 'id')['type'] == 'int'
    # Browsing doesn't change the catalog of the session
    client.configure_session.assert_not_called()

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_execute_switches_to_the_selected_catalog(self, client_mock):
    flink_api, client = self._api_with_results(client_mock, {'SHOW CURRENT CATALOG': [['default_catalog']]})

    def execute(statement, catalog):
      flink_api.execute({}, {'statement': statement, 'catalog': catalog})

    execute('SELECT 1', 'default_catalog')
    client.configure_session.assert_not_called()

    execute('SELECT 2', 'cat')
    client.configure_session.assert_called_once_with(self.TEST_SESSION_HANDLE, 'USE CATALOG `cat`')

    # Nothing is selected
    execute('SELECT 3', None)
    assert client.configure_session.call_count == 1

    # Another editor may have changed the catalog
    execute('SELECT 4', 'cat')
    assert client.configure_session.call_count == 2

    # Statements on catalogs work also when the selected one is missing
    execute("/* new */ CREATE CATALOG x WITH ('type'='generic_in_memory')", 'missing')
    assert client.configure_session.call_count == 2
    assert self._statements(client).count('SHOW CURRENT CATALOG') == 3

  def _autocomplete_tables(self, client_mock, views):
    def mock_execute_statement(session_handle, statement):
      if statement == 'SHOW VIEWS IN `db`' and views is None:
        raise Exception('SQL parse failed')
      return {'operationHandle': statement}

    def mock_fetch_results(session_handle, operation_handle, token=0):
      names = {'SHOW TABLES IN `db`': ['t1', 'v1'], 'SHOW VIEWS IN `db`': views}[operation_handle]
      return {'resultType': 'PAYLOAD', 'results': {'data': [{'fields': [name]} for name in names]}}

    mock_client_instance = client_mock.return_value
    mock_client_instance.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    mock_client_instance.info.return_value = {'version': '2.0.0'}
    mock_client_instance.execute_statement.side_effect = mock_execute_statement
    mock_client_instance.fetch_results.side_effect = mock_fetch_results

    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)
    return flink_api.autocomplete(snippet='dummy', database='db')['tables_meta']

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_autocomplete_operation_functions(self, client_mock):
    # given: mock interactions
    mock_client_instance = MagicMock()
    client_mock.return_value = mock_client_instance
    mock_client_instance.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    mock_client_instance.info.return_value = {'version': '2.0.0'}
    mock_client_instance.execute_statement.return_value = {'operationHandle': self.TEST_OPERATION_HANDLE}
    mock_client_instance.fetch_results.return_value = self._list_function_payload(['lower', 'upper'])

    # and: FlinkSqlApi instance with configuration
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)

    # and: session is created
    flink_api.create_session(lang='flink', properties=None)

    # when
    autocomplete_result = flink_api.autocomplete(snippet='dummy', database=None, table=None, column=None, nested=None,
                                                 operation='functions')

    # then
    mock_client_instance.execute_statement.assert_called_once_with(self.TEST_SESSION_HANDLE, 'SHOW FUNCTIONS')
    self._assert_autocomplete_functions(autocomplete_result, ['lower', 'upper'])

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_autocomplete_operation_functions_list_all(self, client_mock):
    # given: mock interactions
    def mock_execute_statement(session_handle, statement):
      responses = {
        'SHOW CATALOGS': {'operationHandle': 'show-catalogs'},
        'SHOW DATABASES IN `test_catalog`': {'operationHandle': 'show-databases'},
        'SHOW FUNCTIONS IN `test_catalog`.`db_a`': {'operationHandle': 'show-fns-dba'},
        'SHOW USER FUNCTIONS IN `test_catalog`.`db_a`': {'operationHandle': 'show-user-fns-dba'},
        'SHOW USER FUNCTIONS IN `test_catalog`.`db_b`': {'operationHandle': 'show-user-fns-dbb'},
      }
      return responses.get(statement)

    def mock_fetch_results(session_handle, operation_handle, token):
      responses = {
        'show-catalogs': self._list_function_payload(['test_catalog']),
        'show-databases': self._list_function_payload(['db_a', 'db_b']),
        'show-fns-dba': self._list_function_payload(['test_fun_a', 'lower', 'upper']),
        'show-user-fns-dba': self._list_function_payload(['test_fun_a']),
        'show-user-fns-dbb': self._list_function_payload(['test_fun_b']),
      }
      return responses.get(operation_handle)

    mock_client_instance = MagicMock()
    client_mock.return_value = mock_client_instance
    mock_client_instance.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    mock_client_instance.info.return_value = {'version': '2.0.0'}
    mock_client_instance.execute_statement.side_effect = mock_execute_statement
    mock_client_instance.fetch_results.side_effect = mock_fetch_results

    # and: FlinkSqlApi instance with configuration
    self.interpreter['options']['list_all_functions'] = True
    self.interpreter['options']['default_catalog'] = 'test_catalog'
    self.interpreter['options']['default_database'] = 'db_a'
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)

    # and: session is created
    flink_api.create_session(lang='flink', properties=None)

    # when
    autocomplete_result = flink_api.autocomplete(snippet='dummy', database=None, table=None, column=None,
                                                 nested=None, operation='functions')

    # then
    self._assert_autocomplete_functions(autocomplete_result, ['lower', 'upper', 'test_catalog.db_a.test_fun_a', 'test_catalog.db_b.test_fun_b'])

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_autocomplete_operation_function_flink_1_x(self, client_mock):
    # given: mock interactions
    mock_client_instance = MagicMock()
    client_mock.return_value = mock_client_instance
    mock_client_instance.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    mock_client_instance.info.return_value = {'version': '1.20.0'}

    # and: FlinkSqlApi instance with configuration
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)

    # and: session is created
    flink_api.create_session(lang='flink', properties=None)

    # when
    autocomplete_result = flink_api.autocomplete(snippet='dummy', database='test_function', table=None, column=None,
                                                 nested=None, operation='function')

    # then
    assert autocomplete_result == {'function': {'name': 'test_function'}}

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_autocomplete_operation_function_flink_2_x(self, client_mock):
    # given: mock interactions
    mock_client_instance = MagicMock()
    client_mock.return_value = mock_client_instance
    mock_client_instance.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    mock_client_instance.info.return_value = {'version': '2.0.0'}
    mock_client_instance.execute_statement.return_value = {'operationHandle': self.TEST_OPERATION_HANDLE}
    mock_client_instance.fetch_results.return_value = {
      'resultType': 'PAYLOAD',
      'resultKind': 'SUCCESS_WITH_CONTENT',
      'results': {
        'columns': [
          {'name': 'info name', 'logicalType': {'type': 'VARCHAR', 'nullable': True, 'length': 2147483647}},
          {'name': 'info value', 'logicalType': {'type': 'VARCHAR', 'nullable': True, 'length': 2147483647}}
        ],
        'rowFormat': 'JSON',
        'data': [
          {'kind': 'INSERT', 'fields': ['is system function', 'false']},
          {'kind': 'INSERT', 'fields': ['is temporary', 'false']},
          {'kind': 'INSERT', 'fields': ['class name', 'com.example.flink.udf.TestFunction']},
          {'kind': 'INSERT', 'fields': ['function language', 'JAVA']},
          {'kind': 'INSERT', 'fields': ['resource uris', '[]']},
          {'kind': 'INSERT', 'fields': ['kind', 'SCALAR']},
          {'kind': 'INSERT', 'fields': ['requirements', '[]']},
          {'kind': 'INSERT', 'fields': ['is deterministic', 'true']},
          {'kind': 'INSERT', 'fields': ['supports constant folding', 'true']},
          {'kind': 'INSERT', 'fields': ['signature', 'default_catalog.default_db.test_function(values <ANY>...)']},
        ]
      },
      'nextResultUri': f'/v3/sessions/{self.TEST_SESSION_HANDLE}/operations/{self.TEST_OPERATION_HANDLE}/result/1?rowFormat=JSON'
    }

    # and: FlinkSqlApi instance with configuration
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)

    # and: session is created
    flink_api.create_session(lang='flink', properties=None)

    # when
    autocomplete_result = flink_api.autocomplete(snippet='dummy', database='test_function', table=None, column=None,
                                                 nested=None, operation='function')

    # then
    mock_client_instance.execute_statement.assert_called_once_with(
      session_handle=self.TEST_SESSION_HANDLE,
      statement='DESCRIBE FUNCTION EXTENDED `test_function`'
    )
    assert autocomplete_result == {
      'function': {'name': 'test_function', 'signature': 'default_catalog.default_db.test_function(values <ANY>...)'}
    }

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_autocomplete_operation_describe_functions(self, client_mock):
    client = client_mock.return_value
    client.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    client.info.return_value = {'version': '2.0.0'}
    client.execute_statement.side_effect = lambda session_handle, statement: {'operationHandle': statement}
    results = {
      'SHOW FUNCTIONS': [['COALESCE'], ['concat'], ['broken']],
      'DESCRIBE FUNCTION EXTENDED `COALESCE`': [['kind', 'SCALAR'], ['signature', 'COALESCE(<COMMON>...)']],
      'DESCRIBE FUNCTION EXTENDED `concat`': [['signature', 'concat(<STRING>...)\nconcat(<BYTES>...)']],
    }
    client.fetch_results.side_effect = lambda session, operation, token: {
      'resultType': 'PAYLOAD', 'results': {'data': [{'fields': fields} for fields in results[operation]]}
    }

    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)
    flink_api.create_session(lang='flink', properties=None)

    # The function that can't be described is skipped and all the signatures of an overloaded function are kept
    assert flink_api.autocomplete(snippet={}, operation='describe_functions') == {
      'functions': [
        {'name': 'COALESCE', 'signature': 'COALESCE(<COMMON>...)'},
        {'name': 'concat', 'signature': 'concat(<STRING>...)\nconcat(<BYTES>...)'},
      ]
    }
    assert client.close_statement.call_count == 3

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_functions_of_selected_catalog(self, client_mock):
    client = client_mock.return_value
    client.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    client.info.return_value = {'version': '2.0.0'}
    client.execute_statement.side_effect = lambda session_handle, statement: {'operationHandle': statement}
    results = {
      'SHOW FUNCTIONS': [['upper'], ['temp_fn'], ['fn_a']],
      'SHOW USER FUNCTIONS': [['temp_fn'], ['fn_a']],
      'SHOW FUNCTIONS IN `b`.`default`': [['upper'], ['temp_fn'], ['fn_b']],
      'SHOW USER FUNCTIONS IN `b`.`default`': [['temp_fn'], ['fn_b']],
      'DESCRIBE FUNCTION EXTENDED `upper`': [['signature', 'upper(x)']],
      'DESCRIBE FUNCTION EXTENDED `temp_fn`': [['signature', 'temp_fn(x)']],
      'DESCRIBE FUNCTION EXTENDED `b`.`default`.`fn_b`': [['signature', 'b.default.fn_b(x)']],
    }
    client.fetch_results.side_effect = lambda session, operation, token: {
      'resultType': 'PAYLOAD', 'results': {'data': [{'fields': fields} for fields in results[operation]]}
    }
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)
    flink_api.create_session(lang='flink', properties=None)

    snippet = {'catalog': 'b', 'database': 'default'}
    names = ['upper', 'temp_fn', '`b`.`default`.`fn_b`']
    assert flink_api.autocomplete(snippet=snippet, operation='functions') == {'functions': [{'name': name} for name in names]}
    described = flink_api.autocomplete(snippet=snippet, operation='describe_functions')['functions']
    assert [function['name'] for function in described] == names
    assert all(function['signature'] for function in described)

    # Only the functions of the given database, called with e.g. "default.fn_b()"
    assert flink_api.autocomplete(snippet={'catalog': 'b'}, database='default', operation='user_functions') == {
      'functions': [{'name': 'temp_fn'}, {'name': 'fn_b'}]
    }
    assert flink_api.autocomplete(snippet={'catalog': 'b'}, database='default', operation='describe_user_functions') == {
      'functions': [{'name': 'fn_b', 'signature': 'b.default.fn_b(x)'}]
    }

    # The database doesn't exist (anymore)
    assert flink_api.autocomplete(snippet={'catalog': 'b', 'database': 'gone'}, operation='functions') == {
      'functions': [{'name': 'upper'}, {'name': 'temp_fn'}, {'name': 'fn_a'}]
    }

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_statements_run_in_the_catalog_of_their_editor(self, client_mock):
    client = client_mock.return_value
    client.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    client.info.return_value = {'version': '2.0.0'}
    current = ['a']
    executed = []

    def configure_session(session_handle, statement):
      current[0] = statement.replace('USE CATALOG ', '').strip('`')

    def execute_statement(session_handle, statement):
      if statement.lstrip('-x \n').startswith('USE CATALOG'):
        current[0] = statement.split()[-1]
      elif statement != 'SHOW CURRENT CATALOG':
        executed.append((statement, current[0]))
      return {'operationHandle': statement}

    client.configure_session.side_effect = configure_session
    client.execute_statement.side_effect = execute_statement
    client.fetch_results.side_effect = lambda session, operation, token: {
      'resultType': 'PAYLOAD', 'results': {'data': [{'fields': [current[0]]}]}
    }

    def run(statement, catalog):
      FlinkSqlApi(self.user, interpreter=self.interpreter).execute({}, {'statement': statement, 'catalog': catalog})

    run('SELECT 1', 'a')
    run('-- x\nUSE CATALOG b', 'a')
    run('DROP TABLE t', 'a')  # another editor, where a is still selected
    run('SELECT 2', 'b')  # the first editor has followed the USE statement
    run('USE other_db', 'b')
    client.configure_session.reset_mock()
    run('SELECT 3', 'b')

    assert executed == [('SELECT 1', 'a'), ('DROP TABLE t', 'a'), ('SELECT 2', 'b'), ('USE other_db', 'b'), ('SELECT 3', 'b')]
    client.configure_session.assert_not_called()  # would reset the database

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_statements_run_in_the_selected_database(self, client_mock):
    client = client_mock.return_value
    client.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    client.info.return_value = {'version': '2.0.0'}
    client.execute_statement.side_effect = lambda session_handle, statement: {'operationHandle': statement}
    client.fetch_results.return_value = {'resultType': 'PAYLOAD', 'results': {'data': [{'fields': ['a']}]}}

    def configure_session(session_handle, statement):
      if 'gone' in statement:
        raise Exception('A database with name [gone] does not exist')

    client.configure_session.side_effect = configure_session
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)
    flink_api.create_session()

    def run(statement, database):
      client.configure_session.reset_mock()
      flink_api.execute({}, {'statement': statement, 'catalog': 'a', 'database': database})
      return [call[0][1] for call in client.configure_session.call_args_list]

    assert run('SELECT 1', 'x') == ['USE `a`.`x`']
    # Another editor might have changed the database in the meantime
    assert run('SELECT 1', 'x') == ['USE `a`.`x`']
    assert run('SELECT 1', 'y.z') == ['USE `a`.`y.z`']
    assert run('USE x', 'y.z') == ['USE `a`.`y.z`']
    assert run('SHOW CATALOGS', 'x') == []

    # The statement must not run in another database
    client.execute_statement.reset_mock()
    with pytest.raises(QueryError, match='`a`.`gone`.*does not exist'):
      run('INSERT INTO t SELECT 1', 'gone')
    client.execute_statement.assert_not_called()

    for statement in ('CREATE DATABASE gone', '-- x\nSHOW DATABASES', 'SHOW CREATE DATABASE x', 'USE x'):
      assert run(statement, 'gone') == ['USE `a`.`gone`']
      assert self._statements(client)[-1] == statement

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_error_of_the_selected_database(self, client_mock):
    flink_api, client = self._api_with_results(client_mock, {})
    flink_api.create_session()
    client.configure_session.side_effect = Exception(
      '500 Server Error for url: http://gateway\n{"errors":["Internal server error.",'
      '"<Exception on server side:\\nSqlGatewayException: Failed\\n\\tat A\\nCaused by: No database x\\n\\tat B"]} (error 500)')

    with pytest.raises(QueryError) as error:
      flink_api.execute({}, {'statement': 'SELECT 1', 'catalog': 'a', 'database': 'x'})
    assert error.value.message == (
      'The statement was not executed, could not use the selected database `a`.`x`: Caused by: No database x')

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_async_sample_data(self, client_mock):
    columns = [{'name': 'c', 'logicalType': {'type': 'INT'}, 'comment': None}]
    flink_api, client = self._api_with_results(client_mock, {})
    flink_api.create_session()

    def get_sample(token=None):
      snippet = {'type': 'flink'}
      if token is not None:
        snippet['result'] = {'handle': {'guid': 'op1', 'token': token}}
      return flink_api.get_sample_data(snippet, 'db', 't', is_async=True)

    # Started without waiting for the rows
    client.execute_statement.side_effect = None
    client.execute_statement.return_value = {'operationHandle': 'op1'}
    client.fetch_results.reset_mock()
    sample = get_sample()
    assert sample['result']['handle'] == {'guid': 'op1', 'token': 0, 'sample': True}
    assert 'rows' not in sample
    client.fetch_results.assert_not_called()
    client.execute_statement.reset_mock()

    client.fetch_results.side_effect = [
      {'resultType': 'NOT_READY'},
      {'resultType': 'PAYLOAD', 'results': {'columns': columns, 'data': []}},
      {'resultType': 'PAYLOAD', 'results': {'columns': columns, 'data': [{'fields': [1]}]}},
      {'resultType': 'EOS', 'results': {'columns': columns, 'data': []}},
    ]
    assert get_sample(0) == {'status': 0, 'result': {'handle': {'guid': 'op1', 'token': 0, 'sample': True}}}
    assert get_sample(0) == {'status': 0, 'result': {'handle': {'guid': 'op1', 'token': 1, 'sample': True}}}
    client.close_statement.assert_not_called()

    sample = get_sample(1)
    assert sample['rows'] == [[1]]
    assert sample['full_headers'] == [{'name': 'c', 'type': 'INT', 'comment': None}]
    client.close_statement.assert_called_once_with(self.TEST_SESSION_HANDLE, 'op1')

    assert get_sample(1)['rows'] == []
    client.execute_statement.assert_not_called()

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_close_sample_waits_until_the_job_is_submitted(self, client_mock):
    flink_api, client = self._api_with_results(client_mock, {})
    flink_api.create_session()
    client.fetch_status.side_effect = [{'status': 'PENDING'}, {'status': 'RUNNING'}, {'status': 'FINISHED'}]
    client.close_statement.reset_mock()

    def close(handle):
      client.fetch_status.reset_mock()
      assert flink_api.close_statement({}, {'result': {'handle': handle}}) == {'status': 0}
      client.close_statement.assert_called_with(session_handle=self.TEST_SESSION_HANDLE, operation_handle='op1')
      return client.fetch_status.call_count

    assert close({'guid': 'op1', 'token': 0, 'sample': True}) == 3
    assert close({'guid': 'op1'}) == 0

    # Closed also when the status is not available
    client.fetch_status.side_effect = Exception('timeout')
    assert close({'guid': 'op1', 'token': 0, 'sample': True}) == 1

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_execute_waits_until_the_statement_is_started(self, client_mock):
    flink_api, client = self._api_with_results(client_mock, {})
    client.fetch_status.side_effect = [{'status': 'PENDING'}, {'status': 'PENDING'}, {'status': 'RUNNING'}]

    flink_api.execute({}, {'statement': 'SELECT 1'})
    assert client.fetch_status.call_count == 3

    client.fetch_status.side_effect = Exception('timeout')
    assert flink_api.execute({}, {'statement': 'SELECT 2'})['guid'] == 'SELECT 2'

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_concurrent_requests_keep_the_changes_of_each_other(self, client_mock):
    flink_api, _ = self._api_with_results(client_mock, {})
    flink_api.create_session()

    # The profile is loaded before the other request changes it
    other_api = FlinkSqlApi(User.objects.get(username='hue_test'), interpreter=self.interpreter)
    other_api.create_session()
    flink_api.execute({}, {'statement': 'SELECT 1'})
    other_api.execute({}, {'statement': 'SELECT 2'})
    flink_api.cancel({}, {'result': {'handle': {'guid': 'SELECT 1'}}})
    other_api.create_session()

    assert self._saved_operations() == {'SELECT 2': {'token': 0}}

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_operation_info_is_removed(self, client_mock):
    flink_api, client = self._api_with_results(client_mock, {})
    snippet = {'result': {'handle': {'guid': 'SELECT 1'}}}

    def execute():
      flink_api.execute({}, {'statement': 'SELECT 1'})
      assert self._saved_operations() == {'SELECT 1': {'token': 0}}

    execute()
    flink_api.cancel({}, snippet)
    assert self._saved_operations() == {}

    execute()
    client.close_statement.side_effect = Exception('Can not find the submitted operation in the OperationManager')
    assert flink_api.close_statement({}, snippet) == {'status': -1}
    assert self._saved_operations() == {}

    # The operation might still be running
    execute()
    client.close_statement.side_effect = Exception('Connection refused')
    flink_api.cancel({}, snippet)
    assert self._saved_operations() == {'SELECT 1': {'token': 0}}

    # The session has expired
    client.session_heartbeat.side_effect = Exception("Session '%s' does not exist" % self.TEST_SESSION_HANDLE)
    client.create_session.return_value = {'sessionHandle': 'new'}
    flink_api.create_session()
    assert self._saved_operations() == {}

  def _saved_operations(self):
    return User.objects.get(username='hue_test').userprofile.data.get('hue_test-flink-operation-token', {})

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_close_statement_without_operation_info(self, client_mock):
    client = client_mock.return_value
    client.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    client.info.return_value = {'version': '2.0.0'}
    client.execute_statement.return_value = {'operationHandle': 'open'}
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)
    flink_api.execute({}, {'statement': 'SELECT 1'})

    # e.g. a failed statement or a table preview
    assert flink_api.close_statement({}, {'result': {'handle': {'guid': 'unknown'}}}) == {'status': 0}
    assert flink_api._get_operation_info_from_user('open') == {'token': 0}

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_log_without_cluster_url(self, client_mock):
    snippet = {'result': {'handle': {'guid': 'op'}}}
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)
    flink_api._set_operation_info_to_user('op', {'token': 0, 'job_id': 'job1'})
    assert flink_api.get_log({}, snippet) == 'Flink UI: undefined (session_cluster_url is not configured)'

    flink_api.session_cluster_url = 'http://flink:8081'
    assert flink_api.get_log({}, snippet) == 'Flink UI: http://flink:8081/#/job/running/job1/overview'

  def test_catalog_statement_regex_with_many_comments(self):
    comments = '/* a */ /** b **/ -- c\n' * 2000
    start = time.time()
    assert not CATALOG_STATEMENT_REGEX.match(comments + 'SELECT 1')
    assert CATALOG_STATEMENT_REGEX.match(comments + 'USE CATALOG b')
    assert time.time() - start < 1

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_quote_function_name(self, client_mock):
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)
    flink_api.list_all_functions = False
    assert flink_api._quote_function_name('LIKE') == '`LIKE`'
    flink_api.list_all_functions = True
    assert flink_api._quote_function_name('LIKE') == '`LIKE`'
    assert flink_api._quote_function_name('cat.my.db.fn') == '`cat`.`my.db`.`fn`'

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_autocomplete_nested_types(self, client_mock):
    # given: mock interactions
    mock_client_instance = MagicMock()
    client_mock.return_value = mock_client_instance
    mock_client_instance.create_session.return_value = {'sessionHandle': self.TEST_SESSION_HANDLE}
    mock_client_instance.info.return_value = {'version': '2.0.0'}
    mock_client_instance.execute_statement.return_value = {'operationHandle': self.TEST_OPERATION_HANDLE}
    mock_client_instance.fetch_results.return_value = {
      'resultType': 'PAYLOAD',
      'resultKind': 'SUCCESS_WITH_CONTENT',
      'results': {
        'columns': [],
        'rowFormat': 'JSON',
        'data': [
          {'kind': 'INSERT', 'fields': ['id', 'BIGINT', False, None, None, None]},
          {'kind': 'INSERT', 'fields': [
            'customer', 'ROW<`name` STRING, `address` ROW<`city` STRING, `zip` STRING>> NOT NULL', False, None, None, None
          ]},
          {'kind': 'INSERT', 'fields': ['items', 'ARRAY<ROW<`sku` STRING, `qty` INT>>', True, None, None, None]},
          {'kind': 'INSERT', 'fields': ['attributes', 'MAP<STRING, ROW<`v` INT>>', True, None, None, None]},
        ]
      },
    }

    # and: FlinkSqlApi instance with a session
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)
    flink_api.create_session(lang='flink', properties=None)

    # when: table columns
    table = flink_api.autocomplete(snippet='dummy', database='db', table='orders')

    # then: complex types are returned as is
    assert table['columns'] == ['id', 'customer', 'items', 'attributes']
    assert table['extended_columns'][1]['type'] == 'ROW<`name` STRING, `address` ROW<`city` STRING, `zip` STRING>> NOT NULL'

    # when/then: ROW column
    assert flink_api.autocomplete(snippet='dummy', database='db', table='orders', column='customer') == {
      'name': 'customer',
      'comment': '',
      'type': 'row',
      'fields': [
        {'name': 'name', 'type': 'string'},
        {'name': 'address', 'type': 'row', 'fields': [{'name': 'city', 'type': 'string'}, {'name': 'zip', 'type': 'string'}]},
      ]
    }

    # when/then: ROW in ROW
    assert flink_api.autocomplete(snippet='dummy', database='db', table='orders', column='customer', nested='address') == {
      'name': 'address', 'type': 'row', 'fields': [{'name': 'city', 'type': 'string'}, {'name': 'zip', 'type': 'string'}]
    }
    assert flink_api.autocomplete(snippet='dummy', database='db', table='orders', column='customer',
                                  nested='address/city') == {'name': 'city', 'type': 'string'}

    # when/then: ARRAY of ROW
    assert flink_api.autocomplete(snippet='dummy', database='db', table='orders', column='items', nested='item') == {
      'name': 'item', 'type': 'row', 'fields': [{'name': 'sku', 'type': 'string'}, {'name': 'qty', 'type': 'int'}]
    }

    # when/then: MAP of ROW
    attributes = flink_api.autocomplete(snippet='dummy', database='db', table='orders', column='attributes')
    assert attributes['type'] == 'map'
    assert attributes['key'] == {'type': 'string'}
    assert flink_api.autocomplete(snippet='dummy', database='db', table='orders', column='attributes',
                                  nested='value/v') == {'name': 'v', 'type': 'int'}

    # when/then: scalar column
    assert flink_api.autocomplete(snippet='dummy', database='db', table='orders', column='id') == {
      'name': 'id', 'comment': '', 'type': 'bigint'
    }

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_sample_select_clause_of_nested_types(self, client_mock):
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)

    customer = parse_column('customer', 'ROW<`address` ROW<`city` STRING>>')
    items = parse_column('items', 'ARRAY<ROW<`sku` STRING>>')
    attributes = parse_column('attributes', 'MAP<STRING, ROW<`v` INT>>')
    tags = parse_column('tags', 'MULTISET<STRING>')

    assert flink_api._get_sample_select_clause() == '*'
    assert flink_api._get_sample_select_clause('customer') == '`t`.`customer`'
    assert flink_api._get_sample_select_clause('customer', 'address/city', customer) == \
      '`t`.`customer`.`address`.`city`'
    assert flink_api._get_sample_select_clause('items', 'item', items) == '`t`.`items`[1]'
    assert flink_api._get_sample_select_clause('items', 'item/sku', items) == '`t`.`items`[1].`sku`'
    assert flink_api._get_sample_select_clause('items', 'sku', items) == '`t`.`items`[1].`sku`'
    assert flink_api._get_sample_select_clause('attributes', 'value/v', attributes) is None
    assert flink_api._get_sample_select_clause('attributes', 'key', attributes) is None
    assert flink_api._get_sample_select_clause('tags', 'item', tags) is None

  @patch('notebook.connectors.flink_sql.FlinkSqlClient')
  def test_sample_select_clause_of_row_fields_named_like_collection_parts(self, client_mock):
    flink_api = FlinkSqlApi(self.user, interpreter=self.interpreter)

    # ROW fields named 'key', 'value' or 'item' are fields, not MAP or ARRAY access, e.g. a Kafka key/value schema
    kv = parse_column('kv', 'ROW<`key` STRING, `value` ROW<`item` INT>>')

    assert flink_api._get_sample_select_clause('kv', 'key', kv) == '`t`.`kv`.`key`'
    assert flink_api._get_sample_select_clause('kv', 'value/item', kv) == '`t`.`kv`.`value`.`item`'

    with pytest.raises(FlinkTypeParseError):
      flink_api._get_sample_select_clause('kv', 'missing', kv)

  def _list_function_payload(self, expected_functions, session_handle=None, operation_handle=None, token=0):
    session_handle = session_handle if session_handle else self.TEST_SESSION_HANDLE
    operation_handle = operation_handle if operation_handle else self.TEST_OPERATION_HANDLE

    return {
      'resultType': 'PAYLOAD',
      'resultKind': 'SUCCESS_WITH_CONTENT',
      'results': {
        'columns': [
          {'name': 'function name', 'logicalType': {'type': 'VARCHAR', 'nullable': True, 'length': 1000}}],
        'rowFormat': 'JSON',
        'data': [
          {'kind': 'INSERT', 'fields': [fname]} for fname in expected_functions
        ]},
      'nextResultUri': f'/v3/sessions/{session_handle}/operations/{operation_handle}/result/1?rowFormat=JSON'
    }

  def _assert_autocomplete_functions(self, autocomplete_result, expected_fun_names):
    actual_fun_names = set([f['name'] for f in autocomplete_result['functions']])
    assert set(expected_fun_names) == actual_fun_names
