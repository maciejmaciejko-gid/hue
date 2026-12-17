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

import json
import logging
import posixpath
import re
import threading
import time
from collections import defaultdict
from contextlib import contextmanager

from django.db import transaction

from desktop.auth.backend import rewrite_user
from desktop.lib.i18n import force_unicode
from desktop.lib.rest.http_client import HttpClient, RestException
from desktop.lib.rest.resource import Resource
from notebook.connectors.base import Api, QueryError
from notebook.connectors.flink_sql_types import extract_nested_type, FlinkTypeParseError, parse_column
from useradmin.models import UserProfile

LOG = logging.getLogger()

_JSON_CONTENT_TYPE = 'application/json'
_API_VERSION = 'v3'
SESSION_KEY = '%(username)s-%(connector_name)s'
OPERATION_TOKEN = '%(username)s-%(connector_name)s' + '-operation-token'
SESSION_CLUSTER_URL_PARAM = "session_cluster_url"
DEFAULT_CATALOG_PARAM = "default_catalog"
DEFAULT_DATABASE_PARAM = "default_database"
LIST_ALL_FUNCTIONS_PARAM = "list_all_functions"
# The block comment pattern can't match past its end, otherwise many leading comments cause exponential backtracking
LEADING_COMMENTS = r'^(?:\s|--[^\n]*\n|/\*[^*]*\*+(?:[^/*][^*]*\*+)*/)*'
# Statements that have to work also when the catalog selected in the UI doesn't exist (anymore)
CATALOG_STATEMENT_REGEX = re.compile(
  LEADING_COMMENTS + r'(?:(?:CREATE|DROP|ALTER|USE|SHOW|DESCRIBE|DESC)\s+(?:CREATE\s+)?CATALOGS?|SET|RESET)\b',
  re.IGNORECASE)
# Statements that don't depend on the current database, they have to work also when the selected one doesn't exist (anymore)
DATABASE_STATEMENT_REGEX = re.compile(
  LEADING_COMMENTS + r'(?:(?:CREATE|DROP|ALTER|SHOW|DESCRIBE|DESC)\s+(?:CREATE\s+)?DATABASES?|USE)\b', re.IGNORECASE)
# How long to wait for the Gateway to start a submitted statement
STATEMENT_START_TIMEOUT_SEC = 60
# One lock per Gateway session, for the databases without row locks (SQLite)
SESSION_LOCKS = defaultdict(threading.Lock)


def query_error_handler(func):
  def decorator(*args, **kwargs):
    try:
      return func(*args, **kwargs)
    except RestException as e:
      try:
        message = force_unicode(json.loads(e.message)['errors'])
      except Exception:
        message = e.message
      message = force_unicode(message)
      raise QueryError(parse_error(message))
    except Exception as e:
      message = force_unicode(str(e))
      raise QueryError(message)

  return decorator


def parse_error(error):
  lines = re.split(r'\\n', error)
  caused_by = [line for line in lines if 'Caused by:' in line]

  if len(caused_by) == 0:
    return error
  elif len(caused_by) >= 1:
    return caused_by[-1]


def quote_path(*names):
  # Quotes and joins the given names and skips the empty ones, e.g. `catalog`.`database`.`table`
  return '.'.join('`%s`' % name.replace('`', '``') for name in names if name)


def get_catalog(snippet):
  # The catalog selected in the UI, None means the current catalog of the session
  return snippet.get('catalog') if isinstance(snippet, dict) else None


class FlinkSqlApi(Api):

  def __init__(self, user, interpreter=None):
    Api.__init__(self, user, interpreter=interpreter)

    self.options = interpreter['options']
    api_url = self.options['url']
    self.session_cluster_url = self.options.get(SESSION_CLUSTER_URL_PARAM)
    self.default_catalog = self.options.get(DEFAULT_CATALOG_PARAM)
    self.default_database = self.options.get(DEFAULT_DATABASE_PARAM)
    self.list_all_functions = self.options.get(LIST_ALL_FUNCTIONS_PARAM)

    self.db = FlinkSqlClient(user=user, api_url=api_url)

  @query_error_handler
  def create_session(self, lang=None, properties=None):
    LOG.info("Creating session for %s.", lang)
    session = self._get_session()

    response = {
      'type': lang,
      'id': session['id']
    }
    return response

  def _get_session_key(self):
    return SESSION_KEY % {
      'username': self.user.username if hasattr(self.user, 'username') else self.user,
      'connector_name': self.interpreter['name']
    }

  def _get_session_info_from_user(self):
    self.user = rewrite_user(self.user)
    session_key = self._get_session_key()

    if self.user.profile.data.get(session_key):
      return self.user.profile.data[session_key]

  def _update_profile_data(self, update):
    # The profile of the request might be outdated, saving it would undo the changes of the concurrent requests. That's why
    # only the data changed by the given function is written, on top of the current content of the database.
    self.user = rewrite_user(self.user)

    with transaction.atomic():
      profile = UserProfile.objects.select_for_update().get(pk=self.user.profile.pk)
      data = profile.data
      update(data)
      profile.json_data = json.dumps(data)
      profile.save(update_fields=['json_data'])

    self.user.profile.json_data = profile.json_data

  def _set_session_info_to_user(self, session_info):
    session_key = self._get_session_key()
    operation_token_key = self._get_operation_token_key()

    def update(data):
      data[session_key] = session_info
      # The operations belong to the previous session
      data.pop(operation_token_key, None)

    self._update_profile_data(update)

  def _remove_session_info_from_user(self):
    session_key = self._get_session_key()
    operation_token_key = self._get_operation_token_key()

    def update(data):
      data.pop(session_key, None)
      data.pop(operation_token_key, None)

    self._update_profile_data(update)

  def _get_operation_token_key(self):
    return OPERATION_TOKEN % {
      'username': self.user.username if hasattr(self.user, 'username') else self.user,
      'connector_name': self.interpreter['name']
    }

  def _get_operation_info_from_user(self, operation_handle):
    self.user = rewrite_user(self.user)
    operation_token_key = self._get_operation_token_key()

    if self.user.profile.data.get(operation_token_key):
      return self.user.profile.data[operation_token_key][operation_handle]

  def _set_operation_info_to_user(self, operation_handle, user_data):
    operation_token_key = self._get_operation_token_key()

    self._update_profile_data(
      lambda data: data.setdefault(operation_token_key, {}).setdefault(operation_handle, {}).update(user_data))

  def _remove_operation_info_from_user(self, operation_handle):
    self.user = rewrite_user(self.user)
    operation_token_key = self._get_operation_token_key()

    # Already removed for a failed or cancelled statement and never added for the sample data
    if operation_handle in self.user.profile.data.get(operation_token_key, {}):
      self._update_profile_data(lambda data: data.get(operation_token_key, {}).pop(operation_handle, None))

  def _get_session(self):
    session = saved_session = self._get_session_info_from_user()

    if not session:
      session = self._create_session()
    try:
      self.db.session_heartbeat(session_handle=session['id'])
    except Exception as e:
      if "Session '%(sessionHandle)s' does not exist" % session in str(e):
        LOG.warning('Session %(sessionHandle)s does not exist, opening a new one' % session)
        session = self._create_session()
      else:
        raise e

    if session is not saved_session:
      self._set_session_info_to_user(session)

    return session

  @contextmanager
  def _session_lock(self):
    # The session is shared by all the editors of the user, so no other statement can be started between the USE and the
    # statement that depends on it. The row lock works across the Hue processes and is kept until the end of the request,
    # it has to be taken first, as the request might already have it.
    self.user = rewrite_user(self.user)
    with transaction.atomic():
      UserProfile.objects.select_for_update().get(pk=self.user.profile.pk)
      with SESSION_LOCKS[self._get_session_key()]:
        yield

  def _create_session(self):
    session = self.db.create_session()
    session['id'] = session['sessionHandle']
    session['flink_version'] = self.db.info().get('version')

    if self.default_database:
      self._use_database(session, self.default_catalog, self.default_database)
    elif self.default_catalog:
      self._use_catalog(session, self.default_catalog)
    return session

  @query_error_handler
  def execute(self, notebook, snippet):
    session = self._get_session()
    session_handle = session['id']

    statement = snippet['statement'].strip().rstrip(';')

    with self._session_lock():
      if not CATALOG_STATEMENT_REGEX.match(statement):
        self._use_selected_database(session, get_catalog(snippet), snippet.get('database'), statement)

      # TODO: Operations such as add, alter, create, drop, use, load, unload can be executed using simple path via
      # /sessions/:session_handle/configure-session
      operation_handle = self.db.execute_statement(session_handle=session_handle, statement=statement)
      self._wait_for_start(session_handle, operation_handle['operationHandle'])

    self._set_operation_info_to_user(operation_handle['operationHandle'], {'token': 0})

    return {
      'has_result_set': True,
      'guid': operation_handle['operationHandle'],
    }

  def _use_selected_database(self, session, catalog, database, statement):
    # Switches the session to the catalog and database selected in the UI. It's done for every statement, because the
    # session is shared and its current database could have been changed by another editor.
    if not catalog:
      return

    if database:
      try:
        self._use_database(session, catalog, database)
        return
      except Exception as e:
        if not DATABASE_STATEMENT_REGEX.match(statement):
          # The statement would run in another database
          LOG.warning('Could not use the database %s: %s' % (quote_path(catalog, database), e))
          raise QueryError('The statement was not executed, could not use the selected database %s: %s' % (
            quote_path(catalog, database), self._get_error_message(e)))

    if self._show_current_catalog(session) != catalog:
      self._use_catalog(session, catalog)

  def _get_error_message(self, error):
    # A RestException has the JSON response in the middle of its message
    message = force_unicode(str(error))
    try:
      errors = json.JSONDecoder().raw_decode(message, message.index('{"errors"'))[0]['errors']
      causes = [line for line in errors[-1].splitlines() if line.startswith('Caused by:')]
      return causes[-1] if causes else errors[-1]
    except (ValueError, LookupError):
      return message

  def _wait_for_start(self, session_handle, operation_handle, pending=('INITIALIZED', 'PENDING')):
    # The Gateway queues the submitted statements. Once started, a statement isn't affected by the next USE.
    deadline = time.time() + STATEMENT_START_TIMEOUT_SEC
    try:
      while self.db.fetch_status(session_handle, operation_handle).get('status') in pending:
        if time.time() > deadline:
          LOG.warning('Operation %s has not been started in %s s' % (operation_handle, STATEMENT_START_TIMEOUT_SEC))
          return
        time.sleep(0.02)
    except Exception as e:
      # The statement is already submitted, its errors are handled by check_status
      LOG.warning('Could not check if the operation %s has been started: %s' % (operation_handle, e))

  def _show_current_catalog(self, session):
    operation_handle = self.db.execute_statement(session_handle=session['id'], statement='SHOW CURRENT CATALOG')
    result = self._check_status_and_fetch_result(session['id'], operation_handle['operationHandle'])
    return result[0][0] if result else None

  @query_error_handler
  def get_catalogs(self):
    """
    Returns the names of all the catalogs, the default one is first.
    """
    catalogs = self._show_catalogs()
    default_catalog = self.default_catalog or self._show_current_catalog(self._get_session())
    return sorted(catalogs, key=lambda name: (name != default_catalog, name.lower()))

  def _is_sync_statement(self, statement):
    return bool(re.match(r'^(add|alter|create|drop|load|unload|use)\b', statement, re.IGNORECASE))

  @query_error_handler
  def check_status(self, notebook, snippet):
    response = {}
    session = self._get_session()

    status = 'expired'

    if snippet.get('result'):
      statement_id = snippet['result']['handle']['guid']
      if session:
        if not statement_id:  # Sync result
          status = 'available'
        else:
          try:
            resp = self.db.fetch_status(session['id'], statement_id)
            if resp.get('status') == 'RUNNING':
              status = 'running'
            elif resp.get('status') == 'FINISHED':
              status = 'available'
            elif resp.get('status') == 'CANCELED':
              status = 'expired'
            elif resp.get('status') == 'CLOSED':
              status = 'closed'
            elif resp.get('status') == 'ERROR':
              status = 'error'
              self._remove_operation_info_from_user(statement_id)
              result_resp = self.db.fetch_results(session['id'], statement_id, 0)
              raise QueryError(parse_error(result_resp['errors'][-1]))

          except Exception as e:
            if 'Can not find the submitted operation in the OperationManager with the %s' % statement_id in str(e):
              LOG.warning('Operation Handle: %s does not exist' % statement_id)
            else:
              raise e

    response['status'] = status
    return response

  @query_error_handler
  def fetch_result(self, notebook, snippet, rows, start_over):
    session = self._get_session()
    statement_id = snippet['result']['handle']['guid']

    info = self._get_operation_info_from_user(statement_id)

    # Is race condition between cancel and fetch possible?
    resp = self.db.fetch_results(session['id'], operation_handle=statement_id, token=info['token'])
    job_id = resp.get('jobID')

    if resp['resultType'] == 'EOS':
      next_result = None
    else:
      next_result = resp.get('nextResultUri') if resp else None

    if next_result:
      # nextResultUri format:
      #   /sessions/:session_handle/operations/:operation_handle/result/:token?rowFormat=JSON
      # Step 1: Drop URL query part ("?rowFormat=JSON")
      url_path = next_result.rsplit('?', 1)[0]
      # Step 2: Extract "token" from URL path
      n = int(url_path.rsplit('/', 1)[-1])
      self._set_operation_info_to_user(statement_id, {'token': n, 'job_id': job_id})

    data = [db['fields'] for db in resp['results']['data'] if resp and resp['results'] and resp['results']['data']]

    return {
      'has_more': bool(next_result),
      'data': data,  # No escaping...
      'meta': [{
        'name': column['name'],
        'type': column['logicalType']['type'],
        'comment': column['comment']
      }
        for column in resp['results']['columns'] if resp
      ],
      'type': 'table'
    }

  @query_error_handler
  def autocomplete(self, snippet, database=None, table=None, column=None, nested=None, operation=None):
    response = {}
    catalog = get_catalog(snippet)
    # Set together with the catalog for the function operations, the database selected in the UI
    function_database = snippet.get('database') if catalog else None

    if operation == 'functions':
      response['functions'] = self._show_functions(database, catalog, function_database)
    elif operation == 'function':
      # When function signature is requested the following call is executed:
      # autocomplete(db=<function_name>, table=None, col=None, nested=None, op=function)
      response['function'] = self._show_function(database)
    elif operation == 'describe_functions':
      response['functions'] = self._describe_functions(database, catalog, function_database)
    elif operation == 'user_functions':
      response['functions'] = self._list_user_functions(catalog, database)
    elif operation == 'describe_user_functions':
      response['functions'] = self._describe_user_functions(catalog, database)
    elif database is None:
      response['databases'] = self._show_databases(catalog)
    elif table is None:
      response['tables_meta'] = self._show_tables(database, catalog)
    elif column is None:
      columns = self._get_columns(database, table, catalog)
      response['columns'] = [col['name'] for col in columns]
      response['extended_columns'] = [{
        'comment': col.get('comment'),
        'name': col.get('name'),
        'type': col['type']
      }
        for col in columns
      ]
    else:
      response = self._get_column(database, table, column, nested, catalog)

    return response

  @query_error_handler
  def get_sample_data(self, snippet, database=None, table=None, column=None, nested=None, is_async=False,
                      operation=None):
    handle = (snippet.get('result') or {}).get('handle') or {}
    if is_async and handle.get('guid'):
      return self._fetch_sample_data(handle['guid'], handle.get('token') or 0)

    if operation == 'hello':
      snippet['statement'] = "SELECT 'Hello World!'"
    else:
      catalog = get_catalog(snippet)
      column_tree = self._get_column(database, table, column, catalog=catalog) if column and nested else None
      select_clause = self._get_sample_select_clause(column, nested, column_tree)
      if select_clause is None:
        # MAP keys and values can't be selected without knowing a key, MULTISET elements can't be accessed
        return {'status': 0, 'result': {}, 'rows': [], 'full_headers': []}

      snippet['statement'] = "SELECT %(select)s FROM %(table)s AS `t` LIMIT 25;" % {
        'select': select_clause,
        'table': quote_path(catalog, database, table)
      }

    session = self._get_session()
    session_id = session['id']
    operation_handle = self.db.execute_statement(session_handle=session_id, statement=snippet['statement'])
    statement_id = operation_handle['operationHandle']

    if is_async:
      # A streaming source might never return a row. With the handle the browser can poll for the rows and close the
      # statement when they aren't needed anymore.
      return {'status': 0, 'result': {'handle': {'guid': statement_id, 'token': 0, 'sample': True}}}

    resp = self.db.fetch_results(session_id, statement_id, 0)
    while resp['resultType'] == 'NOT_READY':
      time.sleep(0.1)
      resp = self.db.fetch_results(session_id, statement_id, 0)

    sample = [db['fields'] for db in resp['results']['data'] if resp and resp['results'] and resp['results']['data']]
    n = 0

    while resp['resultType'] != 'EOS':
      resp = self.db.fetch_results(session_id, statement_id, n)
      if resp['resultType'] == 'PAYLOAD':
        n = n + 1
      sample += [db['fields'] for db in resp['results']['data'] if resp and resp['results'] and resp['results']['data']]
      time.sleep(1)
      if len(sample) > 0:
        break

    return {
      'status': 0,
      'result': {
        'handle': {
          'guid': statement_id
        }
      },
      'rows': sample,
      'full_headers': [
        {
          'name': column['name'],
          'type': column['logicalType']['type'],
          'comment': column['comment']
        }
        for column in resp['results']['columns'] if resp
      ]
    }

  def _fetch_sample_data(self, statement_id, token):
    """
    Returns the rows of a sample started earlier, or just its handle when there are none yet.
    """
    session_id = self._get_session()['id']
    resp = self.db.fetch_results(session_id, statement_id, token)
    result_type = resp['resultType']
    results = resp.get('results') or {}
    rows = [row['fields'] for row in results.get('data') or []]

    if not rows and result_type != 'EOS':
      next_token = token + 1 if result_type == 'PAYLOAD' else token
      return {'status': 0, 'result': {'handle': {'guid': statement_id, 'token': next_token, 'sample': True}}}

    try:
      self.db.close_statement(session_id, statement_id)  # Otherwise the job would keep running
    except Exception as e:
      LOG.warning('Could not close the sample %s: %s' % (statement_id, e))

    return {
      'status': 0,
      'result': {},
      'rows': rows,
      'full_headers': [
        {'name': column['name'], 'type': column['logicalType']['type'], 'comment': column['comment']}
        for column in results.get('columns') or []
      ]
    }

  def _get_sample_select_clause(self, column=None, nested=None, column_tree=None):
    # Nested fields are selected with the ROW field access (t.col.field) and the ARRAY element access (col[1]).
    # The column's type tree tells which path tokens are ROW fields, a ROW field can be named 'item', 'key' or 'value'.
    # Returns None when the nested path can't be selected, i.e. a MAP key or value or a MULTISET element.
    if not column:
      return '*'

    select_clause = '`t`.`%s`' % column.replace('`', '``')
    tokens = [token for token in (nested or '').strip('/').split('/') if token]
    if not tokens:
      return select_clause

    if column_tree is None:
      raise FlinkTypeParseError('The type of column %s is needed to select %s' % (column, nested))

    node = column_tree
    for token in tokens:
      if node.get('type') == 'array':
        select_clause += '[1]'
        node = node['item']
        if token == 'item':
          continue
      elif node.get('type') in ('map', 'multiset'):
        return None
      field = next((field for field in node.get('fields', []) if field['name'] == token), None)
      if field is None:
        field = next((field for field in node.get('fields', []) if field['name'].lower() == token.lower()), None)
      if field is None:
        raise FlinkTypeParseError('Invalid nested type path: %s' % nested)
      select_clause += '.`%s`' % field['name'].replace('`', '``')
      node = field

    return select_clause

  def get_log(self, notebook, snippet, startFrom=0, size=None):
    guid = snippet['result']['handle']['guid'] if snippet.get('result') and snippet['result'].get('handle') and \
      snippet['result']['handle'].get('guid') else None

    try:
      info = self._get_operation_info_from_user(guid)
    except KeyError:
      # Query has finished, was cancelled or it failed.
      return "-"

    if not info or not info.get('job_id'):
      return "-"
    else:
      if not self.session_cluster_url:
        return "Flink UI: undefined (session_cluster_url is not configured)"
      flink_ui_line = f"Flink UI: {self.session_cluster_url}/#/job/running/{info.get('job_id')}/overview"
      return flink_ui_line

  @query_error_handler
  def cancel(self, notebook, snippet):
    session = self._get_session()
    operation_handle = snippet['result']['handle']['guid']

    try:
      self.db.close_statement(session['id'], operation_handle)
      self._remove_operation_info_from_user(operation_handle)
    except Exception as e:
      message = force_unicode(str(e)).lower()
      LOG.debug(message)
      if self._is_missing_operation(e):
        self._remove_operation_info_from_user(operation_handle)

    return {'status': 0}

  @query_error_handler
  def close_statement(self, notebook, snippet):
    session = self._get_session()
    statement_id = snippet['result']['handle']['guid']

    try:
      if session and statement_id:
        if snippet['result']['handle'].get('sample'):
          # The job would be left running if the statement was closed while the Gateway is still submitting it
          self._wait_for_start(session['id'], statement_id, pending=('INITIALIZED', 'PENDING', 'RUNNING'))
        self.db.close_statement(session_handle=session['id'], operation_handle=statement_id)
        self._remove_operation_info_from_user(statement_id)
      else:
        return {'status': -1}  # missing operation ids
    except Exception as e:
      if self._is_missing_operation(e):
        self._remove_operation_info_from_user(statement_id)
        return {'status': -1}  # skipped
      else:
        raise e

    return {'status': 0}

  def _is_missing_operation(self, error):
    message = str(error)
    return 'does not exist in current session:' in message or 'Can not find the submitted operation' in message

  def close_session(self, session):
    if self._get_session_info_from_user():
      self._remove_session_info_from_user()
      self.db.close_session(session['id'])

    return {
      'status': 0,
      'session': session['id']
    }

  def _check_status_and_fetch_result(self, session_handle, operation_handle):
    resp = self.db.fetch_results(session_handle, operation_handle, 0)

    while resp['resultType'] == 'NOT_READY':
      resp = self.db.fetch_results(session_handle, operation_handle, 0)

    data = [i['fields'] for i in resp['results']['data'] if resp and resp['results'] and resp['results']['data']]
    return data

  def _show_catalogs(self):
    session = self._get_session()
    operation_handle = self.db.execute_statement(session_handle=session['id'], statement='SHOW CATALOGS')
    catalog_list = self._check_status_and_fetch_result(session['id'], operation_handle['operationHandle'])

    return [catalog[0] for catalog in catalog_list]

  def _show_databases(self, catalog=None):
    session = self._get_session()
    statement = 'SHOW DATABASES IN %s' % quote_path(catalog) if catalog else 'SHOW DATABASES'
    operation_handle = self.db.execute_statement(session_handle=session['id'], statement=statement)
    db_list = self._check_status_and_fetch_result(session['id'], operation_handle['operationHandle'])

    return [db[0] for db in db_list]

  def _show_tables(self, database, catalog=None):
    session = self._get_session()
    session_handle = session['id']

    operation_handle = self.db.execute_statement(session_handle=session_handle,
                                                 statement='SHOW TABLES IN %s' % quote_path(catalog, database))
    table_list = self._check_status_and_fetch_result(session_handle, operation_handle['operationHandle'])
    views = self._show_views(session_handle, database, catalog)

    return [{
      'name': table[0],
      'type': 'View' if table[0] in views else 'Table',
      'comment': '',
    }
      for table in table_list
    ]

  def _show_views(self, session_handle, database, catalog=None):
    # SHOW TABLES lists both the tables and the views without telling them apart.
    try:
      operation_handle = self.db.execute_statement(session_handle=session_handle,
                                                   statement='SHOW VIEWS IN %s' % quote_path(catalog, database))
      view_list = self._check_status_and_fetch_result(session_handle, operation_handle['operationHandle'])
    except Exception as e:
      # Older Flink versions don't support the IN clause, the views are then listed as tables.
      LOG.warning('Could not list the views of %s: %s' % (database, e))
      return set()

    return {view[0] for view in view_list}

  def _get_columns(self, database, table, catalog=None):
    session = self._get_session()
    session_handle = session['id']

    operation_handle = self.db.execute_statement(
      session_handle=session_handle,
      statement='DESCRIBE %s' % quote_path(catalog, database, table))
    column_list = self._check_status_and_fetch_result(session_handle, operation_handle['operationHandle'])

    return [{
      'name': col[0],
      'type': col[1],  # Types to unify
      'comment': '',
    }
      for col in column_list
    ]

  def _get_column(self, database, table, column, nested=None, catalog=None):
    # Complex types (ROW, ARRAY, MAP, MULTISET) are returned as a tree, possibly nested, e.g.:
    # {'name': 'address', 'type': 'row', 'fields': [{'name': 'city', 'type': 'string'}, ...]}
    col = next((col for col in self._get_columns(database, table, catalog) if col['name'] == column), None)
    if col is None:
      raise Exception('Could not find column `%s`.`%s`.`%s`' % (database, table, column))

    parse_tree = parse_column(col['name'], col['type'], col.get('comment'))
    if nested:
      parse_tree = extract_nested_type(parse_tree, nested)

    return parse_tree

  def _show_functions(self, database, catalog=None, catalog_database=None):
    if self.list_all_functions:
      return self._show_all_functions()
    if catalog and catalog_database:
      try:
        return self._show_functions_in_catalog(catalog, catalog_database)
      except Exception as e:
        # The selected database might not exist anymore
        LOG.warning('Could not list the functions of %s: %s' % (quote_path(catalog, catalog_database), e))
    return self._show_functions_in_current_db(database)

  def _show_functions_in_catalog(self, catalog, database):
    # The functions are resolved from the current database of the session, which isn't necessarily the one selected in
    # the UI. The user functions that can't be called with just their name are returned fully qualified.
    functions = self._list_functions(catalog, database, user_scope=False)
    names = {function['name'] for function in self._list_functions(catalog, database, user_scope=True)}
    if names:
      names -= {function['name'] for function in self._list_functions(None, None, user_scope=True)}
    return [
      {'name': quote_path(catalog, database, function['name'])} if function['name'] in names else function
      for function in functions
    ]

  def _show_functions_in_current_db(self, database):
    session = self._get_session()
    statement = 'SHOW FUNCTIONS IN `%(database)s`' % {'database': database} if database else 'SHOW FUNCTIONS'
    operation_handle = self.db.execute_statement(session['id'], statement)
    function_list = self._check_status_and_fetch_result(session['id'], operation_handle['operationHandle'])
    return [{'name': function[0]} for function in function_list]

  def _show_all_functions(self):
    # Flink UDFs can be registered in any catalog in any database. This function iterates through all catalogs
    # and databases to lists all defined functions. The results are then extended with Flink system functions.
    # Returned user functions names are fully qualified (<catalog_name>.<database_name>.<function_name>).
    result = []

    for catalog in self._show_catalogs():
      for database in self._show_databases(catalog):
        user_functions = self._list_user_functions(catalog, database)
        result.extend([{'name': f'{catalog}.{database}.{function["name"]}'} for function in user_functions])

    result.extend(self._list_system_functions())
    return result

  def _list_system_functions(self):
    # Flink allows to either list all functions or only user functions.
    all_functions = self._list_functions(catalog=self.default_catalog, database=self.default_database, user_scope=False)
    user_functions = self._list_user_functions(catalog=self.default_catalog, database=self.default_database)
    system_functions = [f for f in all_functions if f not in user_functions]
    return system_functions

  def _list_user_functions(self, catalog, database):
    return self._list_functions(catalog, database, user_scope=True)

  def _list_functions(self, catalog, database, user_scope):
    session = self._get_session()
    statement = 'SHOW USER FUNCTIONS' if user_scope else 'SHOW FUNCTIONS'
    if database:
      statement = statement + ' IN ' + quote_path(catalog, database)
    operation_handle = self.db.execute_statement(session['id'], statement)
    function_list = self._check_status_and_fetch_result(session['id'], operation_handle['operationHandle'])
    return [{'name': function[0]} for function in function_list]

  def _show_function(self, function_name):
    return self._describe_function(self._get_session(), function_name)

  def _describe_functions(self, database, catalog=None, catalog_database=None):
    functions = self._show_functions(database, catalog, catalog_database)
    return self._describe_all([function['name'] for function in functions])

  def _describe_user_functions(self, catalog, database):
    names = {quote_path(catalog, database, f['name']): f['name'] for f in self._list_user_functions(catalog, database)}
    return [{**function, 'name': names[function['name']]} for function in self._describe_all(names)]

  def _describe_all(self, function_names):
    session = self._get_session()
    result = []
    for name in function_names:
      try:
        result.append(self._describe_function(session, name, close=True))
      except Exception as e:
        # One broken function, e.g. with a missing jar, should not hide the signatures of the others
        LOG.warning('Could not describe the function %s: %s' % (name, e))
    return result

  def _describe_function(self, session, function_name, close=False):
    # Describe function is available as of Flink 2.0.
    if not (session.get('flink_version') and session['flink_version'].startswith('2.')):
      return {'name': function_name}

    # The name has to be quoted as many functions are named like a keyword, e.g. COALESCE, LIKE or substring
    operation_handle = self.db.execute_statement(
      session_handle=session['id'],
      statement='DESCRIBE FUNCTION EXTENDED %s' % self._quote_function_name(function_name))
    try:
      properties = dict(self._check_status_and_fetch_result(session['id'], operation_handle['operationHandle']))
    finally:
      if close:
        try:
          self.db.close_statement(session['id'], operation_handle['operationHandle'])
        except Exception as e:
          LOG.debug('Could not close the describe operation of %s: %s' % (function_name, e))

    function = {'name': function_name}
    if properties.get('signature'):
      # An overloaded function has one signature per line
      function['signature'] = properties['signature']
    return function

  def _quote_function_name(self, function_name):
    if '`' in function_name:
      return function_name  # Already quoted, see _show_functions_in_catalog
    if self.list_all_functions:
      # User functions are listed as <catalog_name>.<database_name>.<function_name>, see _show_all_functions
      parts = function_name.split('.')
      if len(parts) >= 3:
        return quote_path(parts[0], '.'.join(parts[1:-1]), parts[-1])
    return quote_path(function_name)

  def _use_catalog(self, session, catalog):
    self.db.configure_session(session['id'], "USE CATALOG %s" % quote_path(catalog))

  def _use_database(self, session, catalog, database):
    self.db.configure_session(session['id'], 'USE %s' % quote_path(catalog, database))


class FlinkSqlClient:
  """
  Implements https://nightlies.apache.org/flink/flink-docs-master/docs/dev/table/sql-gateway/rest/.
  Could be a pip module or sqlalchemy dialect in the future.
  """

  def __init__(self, user, api_url):
    self.user = user
    self._url = posixpath.join(api_url.rstrip('/') + '/' + _API_VERSION + '/')
    self._client = HttpClient(self._url, logger=LOG)
    self._root = Resource(self._client)

  def __str__(self):
    return "FlinkClient at %s" % (self._url,)

  def info(self):
    return self._root.get('info')

  def create_session(self, **properties):
    data = {
      "sessionName": self.user.username + "-flink-sql",
    }
    data.update(properties)
    return self._root.post('sessions', data=json.dumps(data), contenttype=_JSON_CONTENT_TYPE)

  def close_session(self, session_handle):
    return self._root.delete('sessions/%(session_handle)s' % {'session_handle': session_handle})

  def get_session_conf(self, session_handle):
    return self._root.get('sessions/%(session_handle)s' % {'session_handle': session_handle})

  def session_heartbeat(self, session_handle):
    return self._root.post('sessions/%(session_handle)s/heartbeat' % {'session_handle': session_handle})

  def configure_session(self, session_handle, statement):
    data = {
      "statement": statement,
    }
    json_data = json.dumps(data)

    path = 'sessions/%(session_handle)s/configure-session' % {'session_handle': session_handle}
    self._root.post(path, data=json_data, contenttype=_JSON_CONTENT_TYPE)

  def execute_statement(self, session_handle, statement):
    data = {
      "statement": statement,
    }
    json_data = json.dumps(data)

    path = 'sessions/%(session_handle)s/statements' % {'session_handle': session_handle}
    return self._root.post(path, data=json_data, contenttype=_JSON_CONTENT_TYPE)

  def fetch_status(self, session_handle, operation_handle):
    return self._root.get(
      'sessions/%(session_handle)s/operations/%(operation_handle)s/status' % {
        'session_handle': session_handle,
        'operation_handle': operation_handle,
      }
    )

  def fetch_results(self, session_handle, operation_handle, token=0):
    return self._root.get(
      'sessions/%(session_handle)s/operations/%(operation_handle)s/result/%(token)s' % {
        'session_handle': session_handle,
        'operation_handle': operation_handle,
        'token': token
      })

  def close_statement(self, session_handle, operation_handle):
    return self._root.delete(
      'sessions/%(session_handle)s/operations/%(operation_handle)s/close' % {
        'session_handle': session_handle,
        'operation_handle': operation_handle,
      }
    )

  def cancel(self, session_handle, operation_handle):
    return self._root.post(
      'sessions/%(session_handle)s/operations/%(operation_handle)s/cancel' % {
        'session_handle': session_handle,
        'operation_handle': operation_handle
      }
    )
