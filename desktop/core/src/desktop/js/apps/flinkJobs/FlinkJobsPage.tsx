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

import React, { useEffect, useMemo, useState } from 'react';
import { Input } from 'antd';
import Alert from 'cuix/dist/components/Alert';
import Button from 'cuix/dist/components/Button';
import Select from 'cuix/dist/components/Select/Select';
import JobsIcon from '@cloudera/cuix-core/icons/react/JobsIcon';

import CommonHeader from '../../reactComponents/CommonHeader/CommonHeader';
import PaginatedTable, { ColumnProps } from '../../reactComponents/PaginatedTable/PaginatedTable';
import useCurrentApp from '../../utils/hooks/useCurrentApp/useCurrentApp';
import useLoadData from '../../utils/hooks/useLoadData/useLoadData';
import { i18nReact } from '../../utils/i18nReact';
import StopJobModal from './StopJobModal';
import { FlinkJob, FlinkJobsResponse } from './types';
import {
  AUTO_REFRESH_SECONDS,
  compareByName,
  compareByStartTime,
  compareByStatus,
  formatStartTime,
  getStatusOptions,
  getVisibleJobs,
  JOBS_API_URL
} from './utils';

import './FlinkJobsPage.scss';

const FlinkJobsPage = (): JSX.Element => {
  const { t } = i18nReact.useTranslation();
  const { isApp } = useCurrentApp();
  // The page stays mounted after switching to another app, the jobs are only loaded when it's visible
  const isVisible = isApp('flinkjobs');

  const [searchTerm, setSearchTerm] = useState('');
  const [statusFilter, setStatusFilter] = useState('');
  const [autoRefreshSeconds, setAutoRefreshSeconds] = useState(0);
  const [updatedAt, setUpdatedAt] = useState<Date>();
  const [jobToStop, setJobToStop] = useState<FlinkJob>();

  const { data, loading, error, reloadData } = useLoadData<FlinkJobsResponse>(JOBS_API_URL, {
    skip: !isVisible,
    onSuccess: () => setUpdatedAt(new Date())
  });

  useEffect(() => {
    // Waits for the previous response, so the requests don't pile up when Flink is slow
    if (!isVisible || !autoRefreshSeconds || loading) {
      return;
    }
    const timeout = setTimeout(reloadData, autoRefreshSeconds * 1000);
    return () => clearTimeout(timeout);
  }, [isVisible, autoRefreshSeconds, loading]);

  const jobs = useMemo(
    () => getVisibleJobs(data?.jobs ?? [], searchTerm, statusFilter),
    [data, searchTerm, statusFilter]
  );

  const columns: ColumnProps<FlinkJob>[] = [
    {
      title: t('Name'),
      dataIndex: 'name',
      sorter: compareByName,
      render: (name: string, job) => (
        <>
          <div className="hue-flink-jobs__name">{name}</div>
          <div className="hue-flink-jobs__id">{job.id}</div>
        </>
      )
    },
    {
      title: t('Status'),
      dataIndex: 'status',
      width: 150,
      sorter: compareByStatus,
      render: (status: string, job) => (
        <span
          className={`hue-flink-jobs__status hue-flink-jobs__status--${
            job.active && status !== 'RUNNING' ? 'transitional' : status.toLowerCase()
          }`}
        >
          {status}
        </span>
      )
    },
    {
      title: t('Started'),
      dataIndex: 'startTime',
      width: 190,
      sorter: compareByStartTime,
      render: formatStartTime
    },
    {
      title: t('Actions'),
      key: 'actions',
      width: 240,
      render: (_, job) => (
        <div className="hue-flink-jobs__actions">
          {job.dashboardUrl && (
            <a href={job.dashboardUrl} target="_blank" rel="noopener noreferrer">
              {t('Flink Dashboard')}
            </a>
          )}
          {job.active && (
            <Button danger disabled={job.status === 'CANCELLING'} onClick={() => setJobToStop(job)}>
              {t('Stop')}
            </Button>
          )}
        </div>
      )
    }
  ];

  return (
    <div className="hue-flink-jobs cuix antd">
      <CommonHeader title={t('Flink jobs')} icon={<JobsIcon />} />
      <div className="hue-flink-jobs__container">
        <div className="hue-flink-jobs__toolbar">
          <Input
            className="hue-flink-jobs__search"
            placeholder={t('Search by name or ID')}
            aria-label={t('Search by name or ID')}
            value={searchTerm}
            onChange={event => setSearchTerm(event.target.value)}
            allowClear
          />
          <label className="hue-flink-jobs__filter">
            {t('Status')}
            <Select
              className="hue-flink-jobs__status-select"
              value={statusFilter}
              onChange={setStatusFilter}
              getPopupContainer={triggerNode => triggerNode.parentElement}
              options={[
                { value: '', label: t('All') },
                ...getStatusOptions(data?.jobs ?? [], statusFilter).map(status => ({
                  value: status,
                  label: status
                }))
              ]}
            />
          </label>
          <span className="hue-flink-jobs__updated">
            {updatedAt && `${t('Updated')} ${updatedAt.toLocaleTimeString()}`}
          </span>
          <label className="hue-flink-jobs__filter hue-flink-jobs__auto-refresh">
            {t('Auto-refresh')}
            <Select
              value={autoRefreshSeconds}
              onChange={setAutoRefreshSeconds}
              getPopupContainer={triggerNode => triggerNode.parentElement}
              options={[
                { value: 0, label: t('Off') },
                ...AUTO_REFRESH_SECONDS.map(seconds => ({ value: seconds, label: `${seconds} s` }))
              ]}
            />
          </label>
          <Button onClick={reloadData} disabled={loading}>
            {t('Refresh')}
          </Button>
        </div>
        {error && <Alert type="error" message={error} />}
        <PaginatedTable<FlinkJob>
          data={jobs}
          columns={columns}
          rowKey="id"
          sortByColumn="status"
          sortOrder="ascend"
          loading={loading && !data}
          locale={{ emptyText: searchTerm || statusFilter ? t('No matching jobs') : t('No jobs') }}
          testId="flink-jobs-table"
        />
      </div>
      {jobToStop && (
        <StopJobModal
          job={jobToStop}
          onClose={() => setJobToStop(undefined)}
          onStopped={() => {
            setJobToStop(undefined);
            reloadData();
          }}
        />
      )}
    </div>
  );
};

export default FlinkJobsPage;
