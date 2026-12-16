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
import re
from functools import wraps

from django.views.decorators.http import require_GET, require_POST

from desktop.lib.django_util import JsonResponse
from desktop.lib.rest.http_client import RestException
from flinkjobs.client import FlinkJobsClient, get_flink_interpreter

LOG = logging.getLogger()

JOB_ID_REGEX = re.compile(r'[0-9a-f]{32}')


def _get_error_message(error):
  """Returns the root cause from the stack trace sent by the SQL Gateway."""
  if isinstance(error, RestException):
    try:
      lines = json.loads(error.get_parent_ex().response.text)['errors'][-1].strip('<>').splitlines()
      causes = [line for line in lines if line.startswith('Caused by: ')]
      return causes[-1][len('Caused by: '):] if causes else lines[0]
    except Exception:
      LOG.debug('Not an error of the Flink SQL Gateway: %s' % error)
  return str(error)


def _flink_api(view):
  """Passes the client of the configured Flink to the view and returns the errors as JSON."""
  @wraps(view)
  def decorator(request):
    interpreter = get_flink_interpreter(request.user)
    if not interpreter:
      return JsonResponse({'message': 'No Flink interpreter is configured.'}, status=404)
    try:
      return view(request, FlinkJobsClient(request.user, interpreter['options']))
    except Exception as e:
      LOG.exception('Flink jobs request failed')
      return JsonResponse({'message': _get_error_message(e)}, status=500)

  return decorator


@require_GET
@_flink_api
def list_jobs(request, client):
  return JsonResponse({'jobs': client.list_jobs()})


@require_POST
@_flink_api
def stop_job(request, client):
  job_id = request.POST.get('job_id', '')
  # The id becomes a part of the statement
  if not JOB_ID_REGEX.fullmatch(job_id):
    return JsonResponse({'message': 'Invalid job id.'}, status=400)

  LOG.info('User %s stops the Flink job %s' % (request.user.username, job_id))
  client.stop_job(job_id)
  return JsonResponse({'job_id': job_id})
