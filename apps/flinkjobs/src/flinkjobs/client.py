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

import logging
import time

from notebook.conf import get_ordered_interpreters
from notebook.connectors.flink_sql import FlinkSqlClient, SESSION_CLUSTER_URL_PARAM

LOG = logging.getLogger()

# States a job never leaves. Any other state, also one added by a future Flink version, means an active job.
TERMINAL_STATES = ('FINISHED', 'CANCELED', 'FAILED')
RESULT_TIMEOUT_SECONDS = 30
RESULT_POLL_SECONDS = 0.1


def get_flink_interpreter(user):
  return next((i for i in get_ordered_interpreters(user) if i['interface'] == 'flink'), None)


class FlinkJobsClient:
  """
  Lists and stops Flink jobs with SQL statements sent to the SQL Gateway.

  Every call uses its own short-lived session, so it doesn't depend on (or change) the session of the editor.
  """

  def __init__(self, user, options):
    self.dashboard_url = (options.get(SESSION_CLUSTER_URL_PARAM) or '').rstrip('/')
    self.gateway = FlinkSqlClient(user=user, api_url=options['url'])

  def list_jobs(self):
    return [
      {
        'id': row['job id'],
        'name': row['job name'],
        'status': row['status'],
        'start_time': row['start time'],
        'active': row['status'] not in TERMINAL_STATES,
        'dashboard_url': self._get_dashboard_url(row['job id'], row['status']),
      }
      for row in self._execute('SHOW JOBS')
    ]

  def stop_job(self, job_id):
    # Without a savepoint Flink cancels the job
    self._execute("STOP JOB '%s'" % job_id)

  def _get_dashboard_url(self, job_id, status):
    if not self.dashboard_url:
      return None
    return '%s/#/job/%s/%s/overview' % (self.dashboard_url, 'completed' if status in TERMINAL_STATES else 'running', job_id)

  def _execute(self, statement):
    # Flink returns the timestamps in the time zone of the session, but always marks them as UTC
    session = self.gateway.create_session(properties={'table.local-time-zone': 'UTC'})['sessionHandle']
    try:
      operation = self.gateway.execute_statement(session, statement)['operationHandle']
      return self._fetch_rows(session, operation)
    finally:
      try:
        self.gateway.close_session(session)
      except Exception:
        LOG.warning('Could not close the Flink session %s' % session, exc_info=True)

  def _fetch_rows(self, session, operation):
    rows = []
    token = 0
    deadline = time.monotonic() + RESULT_TIMEOUT_SECONDS

    while True:
      response = self.gateway.fetch_results(session, operation, token)

      if response['resultType'] == 'NOT_READY':
        if time.monotonic() > deadline:
          raise TimeoutError('Flink SQL Gateway did not respond within %s seconds.' % RESULT_TIMEOUT_SECONDS)
        time.sleep(RESULT_POLL_SECONDS)
        continue

      columns = [column['name'] for column in response['results']['columns']]
      rows.extend(dict(zip(columns, row['fields'])) for row in response['results']['data'])

      if response['resultType'] == 'EOS' or not response.get('nextResultUri'):
        return rows
      token += 1
