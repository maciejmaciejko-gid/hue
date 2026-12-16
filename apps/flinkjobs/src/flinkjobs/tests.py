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
from unittest.mock import MagicMock, patch

import pytest
from django.test import TestCase

from desktop.lib.django_test_util import make_logged_in_client
from desktop.lib.rest.http_client import RestException
from desktop.models import ClusterConfig
from flinkjobs.client import FlinkJobsClient
from useradmin.models import User

JOB_ID = 'c26260fa3f82e55e977ed2299bf9e2f8'
FLINK = {'interface': 'flink', 'options': {'url': 'http://gateway:8083', 'session_cluster_url': 'http://flink:8081/'}}


def _page(rows, result_type='PAYLOAD', next_uri='/next'):
  return {
    'resultType': result_type,
    'nextResultUri': next_uri,
    'results': {
      'columns': [{'name': name} for name in ('job id', 'job name', 'status', 'start time')],
      'data': [{'kind': 'INSERT', 'fields': row} for row in rows],
    },
  }


class TestFlinkJobs(TestCase):

  def setup_method(self, test_method):
    self.hue_client = make_logged_in_client(username='flinkjobs_test', groupname='default', recreate=True, is_superuser=True)
    self.user = User.objects.get(username='flinkjobs_test')

    self.gateway = MagicMock()
    self.gateway.create_session.return_value = {'sessionHandle': 's1'}
    self.gateway.execute_statement.return_value = {'operationHandle': 'o1'}
    self.patches = [
      patch('flinkjobs.client.FlinkSqlClient', return_value=self.gateway),
      patch('flinkjobs.client.get_ordered_interpreters', return_value=[{'interface': 'hiveserver2'}, FLINK]),
      patch('flinkjobs.client.RESULT_POLL_SECONDS', 0),
    ]
    for p in self.patches:
      p.start()

  def teardown_method(self, test_method):
    for p in self.patches:
      p.stop()

  def test_list_jobs_reads_all_the_pages(self):
    self.gateway.fetch_results.side_effect = [
      {'resultType': 'NOT_READY'},
      _page([[JOB_ID, 'orders', 'RUNNING', '2026-12-16T13:44:11.527Z']]),
      _page([['b' * 32, 'report', 'FAILED', '2026-12-16T13:00:00Z']]),
      _page([], result_type='EOS', next_uri=None),
    ]

    response = self.hue_client.get('/flinkjobs/api/jobs')

    assert response.status_code == 200
    assert json.loads(response.content)['jobs'] == [
      {
        'id': JOB_ID, 'name': 'orders', 'status': 'RUNNING', 'start_time': '2026-12-16T13:44:11.527Z', 'active': True,
        'dashboard_url': 'http://flink:8081/#/job/running/%s/overview' % JOB_ID
      },
      {
        'id': 'b' * 32, 'name': 'report', 'status': 'FAILED', 'start_time': '2026-12-16T13:00:00Z', 'active': False,
        'dashboard_url': 'http://flink:8081/#/job/completed/%s/overview' % ('b' * 32)
      },
    ]
    assert [call.args[2] for call in self.gateway.fetch_results.call_args_list] == [0, 0, 1, 2]
    self.gateway.create_session.assert_called_once_with(properties={'table.local-time-zone': 'UTC'})
    self.gateway.close_session.assert_called_once_with('s1')

  def test_no_dashboard_link_without_the_cluster_url(self):
    self.gateway.fetch_results.return_value = _page([[JOB_ID, 'orders', 'RUNNING', '2026-12-16T13:44:11Z']], next_uri=None)

    assert FlinkJobsClient(self.user, {'url': 'http://gateway:8083'}).list_jobs()[0]['dashboard_url'] is None

  def test_fetching_times_out(self):
    self.gateway.fetch_results.return_value = {'resultType': 'NOT_READY'}

    with patch('flinkjobs.client.RESULT_TIMEOUT_SECONDS', 0):
      with pytest.raises(TimeoutError):
        FlinkJobsClient(self.user, FLINK['options']).list_jobs()
    self.gateway.close_session.assert_called_once_with('s1')

  def test_stop_job(self):
    self.gateway.fetch_results.return_value = _page([], next_uri=None)

    response = self.hue_client.post('/flinkjobs/api/jobs/stop', {'job_id': JOB_ID})

    assert response.status_code == 200
    self.gateway.execute_statement.assert_called_once_with('s1', "STOP JOB '%s'" % JOB_ID)

  def test_stop_job_rejects_invalid_ids(self):
    for job_id in ('', "x' WITH SAVEPOINT", JOB_ID + '\n', JOB_ID + "'"):
      assert self.hue_client.post('/flinkjobs/api/jobs/stop', {'job_id': job_id}).status_code == 400
    assert self.hue_client.get('/flinkjobs/api/jobs/stop').status_code == 405
    self.gateway.create_session.assert_not_called()

  def test_errors_contain_the_root_cause(self):
    error = Exception('500 Server Error')
    error.response = MagicMock(status_code=500, headers={}, text=json.dumps({
      'errors': ['Internal server error.', '<Exception on server side:\nA\n\tat x\nCaused by: B\n\tat y\nCaused by: C: no job\n\tat z\n>']
    }))
    self.gateway.fetch_results.side_effect = RestException(error)

    response = self.hue_client.get('/flinkjobs/api/jobs')

    assert response.status_code == 500
    assert json.loads(response.content) == {'message': 'C: no job'}
    self.gateway.close_session.assert_called_once_with('s1')

  def test_without_flink(self):
    with patch('flinkjobs.client.get_ordered_interpreters', return_value=[]):
      assert self.hue_client.get('/flinkjobs/api/jobs').status_code == 404

  def test_access_requires_the_permission(self):
    client = make_logged_in_client(username='flinkjobs_denied', groupname='flinkjobs_denied', recreate=True, is_superuser=False)

    assert client.get('/flinkjobs/api/jobs', HTTP_X_REQUESTED_WITH='XMLHttpRequest').status_code == 401
    self.gateway.create_session.assert_not_called()

  def test_sidebar_entry(self):
    def has_entry(interface, apps):
      interpreter = {'name': 'x', 'type': 'x', 'dialect': 'x', 'interface': interface, 'is_sql': True, 'options': {}}
      with patch('desktop.models.get_ordered_interpreters', return_value=[interpreter]):
        browser = ClusterConfig(self.user, apps=apps)._get_browser()
      return 'flinkjobs' in (browser or {}).get('interpreter_names', [])

    assert has_entry('flink', {'flinkjobs': MagicMock()})
    assert not has_entry('trino', {'flinkjobs': MagicMock()})
    assert not has_entry('flink', {})
