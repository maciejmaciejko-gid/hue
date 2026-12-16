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
import Alert from 'cuix/dist/components/Alert';
import Modal from 'cuix/dist/components/Modal';

import useSaveData from '../../utils/hooks/useSaveData/useSaveData';
import { i18nReact } from '../../utils/i18nReact';
import { FlinkJob } from './types';
import { STOP_JOB_API_URL } from './utils';

interface StopJobModalProps {
  job: FlinkJob;
  onClose: () => void;
  onStopped: () => void;
}

const StopJobModal = ({ job, onClose, onStopped }: StopJobModalProps): JSX.Element => {
  const { t } = i18nReact.useTranslation();
  const { save, loading, error } = useSaveData<unknown, { job_id: string }>(STOP_JOB_API_URL, {
    onSuccess: onStopped,
    options: { qsEncodeData: true } // Django reads the id from the form data
  });

  return (
    <Modal
      open
      className="hue-flink-jobs-stop-modal cuix antd"
      title={t('Stop job?')}
      okText={t('Stop job')}
      okButtonProps={{ danger: true, loading }}
      onOk={() => save({ job_id: job.id })}
      cancelText={t('Cancel')}
      cancelButtonProps={{ disabled: loading }}
      onCancel={onClose}
      closable={!loading}
    >
      <p>
        <strong>{job.name}</strong>
        <br />
        {job.id}
      </p>
      <p>{t('The job will be canceled without a savepoint. This cannot be undone.')}</p>
      {error && <Alert type="error" message={error} />}
    </Modal>
  );
};

export default StopJobModal;
