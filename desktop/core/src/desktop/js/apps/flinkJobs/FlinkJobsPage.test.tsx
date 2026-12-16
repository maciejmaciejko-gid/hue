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

import React from 'react';
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';

import { get, sendApiRequest } from '../../api/utils';
import FlinkJobsPage from './FlinkJobsPage';

let mockVisibleApp = 'flinkjobs';

jest.mock('../../api/utils', () => ({
  ...jest.requireActual('../../api/utils'),
  get: jest.fn(),
  sendApiRequest: jest.fn()
}));
jest.mock('../../utils/hooks/useCurrentApp/useCurrentApp', () => ({
  __esModule: true,
  default: () => ({ isApp: (name: string) => name === mockVisibleApp })
}));

const mockGet = get as jest.Mock;
const mockSend = sendApiRequest as jest.Mock;

const job = (name: string, status: string, start: string, active = false) => ({
  id: name.repeat(32).slice(0, 32),
  name,
  status,
  start_time: start,
  active,
  dashboard_url: `http://flink/#/job/${name}`
});

const JOBS = [
  job('finished', 'FINISHED', '2026-12-16T12:00:00.000Z'),
  job('old-running', 'RUNNING', '2026-12-14T10:00:00.000Z', true),
  job('failed', 'FAILED', '2026-12-16T11:00:00.000Z'),
  job('restarting', 'RESTARTING', '2026-12-15T10:00:00.000Z', true),
  job('canceled', 'CANCELED', '2026-12-16T13:00:00.000Z')
];

const getNames = () =>
  Array.from(document.querySelectorAll('.hue-flink-jobs__name')).map(el => el.textContent);

describe('FlinkJobsPage', () => {
  beforeEach(() => {
    mockVisibleApp = 'flinkjobs';
    mockGet.mockReset().mockResolvedValue({ jobs: JOBS });
    mockSend.mockReset().mockResolvedValue({});
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  test('lists active jobs first and the newest first within a status', async () => {
    render(<FlinkJobsPage />);
    await screen.findByText('restarting');

    expect(getNames()).toEqual(['restarting', 'old-running', 'failed', 'canceled', 'finished']);
  });

  test('sorts by the clicked column', async () => {
    render(<FlinkJobsPage />);
    await screen.findByText('restarting');

    fireEvent.click(screen.getByText('Started'));
    expect(getNames()).toEqual(['old-running', 'restarting', 'failed', 'finished', 'canceled']);

    fireEvent.click(screen.getByText('Started'));
    expect(getNames()).toEqual(['canceled', 'finished', 'failed', 'restarting', 'old-running']);
  });

  test('links to the dashboard and only offers to stop active jobs', async () => {
    render(<FlinkJobsPage />);
    const failed = (await screen.findByText('failed')).closest('tr')!;
    const running = screen.getByText('old-running').closest('tr')!;

    expect(within(failed).getByRole('link')).toHaveAttribute('href', 'http://flink/#/job/failed');
    expect(within(failed).queryByRole('button')).not.toBeInTheDocument();
    expect(within(running).getByRole('button', { name: 'Stop' })).toBeEnabled();
  });

  test('stops a job after a confirmation and reloads the list', async () => {
    const user = userEvent.setup();
    render(<FlinkJobsPage />);
    const row = (await screen.findByText('old-running')).closest('tr')!;

    await user.click(within(row).getByRole('button', { name: 'Stop' }));
    expect(mockSend).not.toHaveBeenCalled();
    await user.click(screen.getByRole('button', { name: 'Stop job' }));

    await waitFor(() => expect(mockGet).toHaveBeenCalledTimes(2));
    expect(mockSend.mock.calls[0].slice(0, 3)).toEqual([
      'post',
      '/flinkjobs/api/jobs/stop',
      { job_id: JOBS[1].id }
    ]);
    expect(mockSend.mock.calls[0][3]).toMatchObject({ qsEncodeData: true });
    expect(screen.queryByText('Stop job?')).not.toBeInTheDocument();
  });

  test('keeps the dialog open with the error when stopping fails', async () => {
    mockSend.mockRejectedValue('No such job');
    const user = userEvent.setup();
    render(<FlinkJobsPage />);
    const row = (await screen.findByText('old-running')).closest('tr')!;

    await user.click(within(row).getByRole('button', { name: 'Stop' }));
    await user.click(screen.getByRole('button', { name: 'Stop job' }));

    expect(await screen.findByText('No such job')).toBeInTheDocument();
    expect(mockGet).toHaveBeenCalledTimes(1);
  });

  test('keeps the last jobs when a refresh fails', async () => {
    render(<FlinkJobsPage />);
    await screen.findByText('failed');

    mockGet.mockRejectedValue('Gateway down');
    fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));

    expect(await screen.findByText('Gateway down')).toBeInTheDocument();
    expect(getNames()).toHaveLength(5);
  });

  test('only refreshes automatically when an interval is selected and the page is visible', async () => {
    jest.useFakeTimers();
    const { rerender } = render(<FlinkJobsPage />);
    await act(async () => {
      await jest.advanceTimersByTimeAsync(60000);
    });
    expect(mockGet).toHaveBeenCalledTimes(1);

    fireEvent.mouseDown(screen.getByRole('combobox', { name: /Auto-refresh/ }));
    fireEvent.click(screen.getByText('5 s'));
    await act(async () => {
      await jest.advanceTimersByTimeAsync(5100);
    });
    expect(mockGet).toHaveBeenCalledTimes(2);

    mockVisibleApp = 'editor';
    rerender(<FlinkJobsPage />);
    await act(async () => {
      await jest.advanceTimersByTimeAsync(60000);
    });
    expect(mockGet).toHaveBeenCalledTimes(2);

    mockVisibleApp = 'flinkjobs';
    rerender(<FlinkJobsPage />);
    await act(async () => {
      await jest.advanceTimersByTimeAsync(100);
    });
    expect(mockGet).toHaveBeenCalledTimes(3);
  });

  test('filters by name', async () => {
    render(<FlinkJobsPage />);
    await screen.findByText('failed');

    fireEvent.change(screen.getByPlaceholderText('Search by name or ID'), {
      target: { value: 'RESTART' }
    });
    expect(getNames()).toEqual(['restarting']);
  });

  test('filters by status', async () => {
    render(<FlinkJobsPage />);
    await screen.findByText('failed');

    fireEvent.mouseDown(screen.getByRole('combobox', { name: /Status/ }));
    const options = Array.from(document.querySelectorAll('.ant-select-item-option'));
    expect(options.map(el => el.textContent)).toEqual([
      'All',
      'RUNNING',
      'FAILED',
      'CANCELED',
      'FINISHED',
      'RESTARTING'
    ]);

    fireEvent.click(options[3]);
    expect(getNames()).toEqual(['canceled']);

    fireEvent.change(screen.getByPlaceholderText('Search by name or ID'), {
      target: { value: 'running' }
    });
    expect(screen.getByText('No matching jobs')).toBeInTheDocument();
  });
});
