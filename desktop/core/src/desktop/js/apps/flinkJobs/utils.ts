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

import { FlinkJob } from './types';

export const JOBS_API_URL = '/flinkjobs/api/jobs';
export const STOP_JOB_API_URL = '/flinkjobs/api/jobs/stop';

export const AUTO_REFRESH_SECONDS = [3, 5, 10, 30];

// Active jobs come first regardless of their exact status
const FINAL_STATUS_ORDER = ['FAILED', 'CANCELED', 'FINISHED'];

/**
 * The common statuses are always available, the other ones (e.g. RESTARTING) only when a job has it.
 */
export const getStatusOptions = (jobs: FlinkJob[], selectedStatus: string): string[] => [
  ...new Set(
    ['RUNNING', ...FINAL_STATUS_ORDER, ...jobs.map(({ status }) => status), selectedStatus].filter(
      Boolean
    )
  )
];

const getStatusRank = ({ active, status }: FlinkJob): number =>
  active ? -1 : FINAL_STATUS_ORDER.indexOf(status);

export const compareByName = (a: FlinkJob, b: FlinkJob): number => a.name.localeCompare(b.name);

export const compareByStatus = (a: FlinkJob, b: FlinkJob): number =>
  getStatusRank(a) - getStatusRank(b);

export const compareByStartTime = (a: FlinkJob, b: FlinkJob): number =>
  Date.parse(a.startTime) - Date.parse(b.startTime);

/**
 * Filters the jobs by name or id and by status, an empty status means all. The newest jobs are first, which is also the order within equal
 * values when the table gets sorted, because the sorting is stable.
 */
export const getVisibleJobs = (jobs: FlinkJob[], searchTerm: string, status = ''): FlinkJob[] => {
  const term = searchTerm.trim().toLowerCase();
  return jobs
    .filter(job => !status || job.status === status)
    .filter(({ id, name }) => id.includes(term) || name.toLowerCase().includes(term))
    .sort((a, b) => compareByStartTime(b, a));
};

export const formatStartTime = (startTime: string): string => {
  const date = new Date(startTime);
  const pad = (value: number) => String(value).padStart(2, '0');
  const day = [date.getFullYear(), pad(date.getMonth() + 1), pad(date.getDate())].join('-');
  const time = [date.getHours(), date.getMinutes(), date.getSeconds()].map(pad).join(':');
  return `${day} ${time}`;
};
