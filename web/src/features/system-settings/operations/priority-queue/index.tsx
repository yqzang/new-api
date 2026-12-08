import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { useTranslation } from 'react-i18next'

import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Field } from '@/components/ui/field'
import { NativeSelect, NativeSelectOption } from '@/components/ui/native-select'
import { Separator } from '@/components/ui/separator'
import { useAuthStore } from '@/stores/auth-store'

import { SettingsSection } from '../../components/settings-section'
import { queueGet } from './api'
import { QueueEntryTable } from './entry-table'
import { QueueFieldLabel } from './field-label'
import { QueueModelForm } from './model-form'
import { QueuePolicyForm } from './policy-form'
import { QueuePressurePanel } from './pressure-panel'
import { QueueReports } from './reports'
import { queueDataStatus } from './status'
import type { QueueModels, QueueOverview } from './types'

export default function PriorityQueueSection() {
  const { t } = useTranslation()
  const root = useAuthStore((s) => s.auth.user?.role === 100)
  const [selected, setSelected] = useState<string | null>(null)
  const models = useQuery({
    queryKey: ['priority-queue', 'models'],
    queryFn: () => queueGet<QueueModels>('models'),
    enabled: root,
    refetchInterval: 5000,
    retry: false,
  })
  if (!root) return <p>{t('Root access required.')}</p>
  if (models.isPending) return <p role='status'>{t('Loading...')}</p>
  if (!models.data) {
    return (
      <p role='alert'>
        {t('Failed to load queue data.')}{' '}
        <Button variant='outline' onClick={() => models.refetch()}>
          {t('Retry')}
        </Button>
      </p>
    )
  }
  const data = models.data
  const pool =
    selected ??
    (data.scope === 'model'
      ? (data.models[0]?.pool ?? 'new')
      : data.global_pool)
  const row = data.models.find((m) => m.pool === pool)
  return (
    <SettingsSection title={t('Priority queue')}>
      {models.isError && <p role='alert'>{t('Failed to load queue data.')}</p>}
      <p className='text-muted-foreground text-sm'>
        {t('Queue scope')}: {data.scope} · {t('Namespace')}: {data.global_pool}
      </p>
      {data.scope !== 'model' && (
        <p className='text-muted-foreground text-sm'>
          {t(
            'Model configurations take effect only with PRIORITY_QUEUE_SCOPE=model. Drain all gateway nodes before switching scope.'
          )}
        </p>
      )}
      {!data.enabled && (
        <p role='status'>
          {t('Queue disabled, incompatible, or policy activation pending.')}
        </p>
      )}
      <Field>
        <QueueFieldLabel
          htmlFor='pq-model-select'
          help={t(
            'Select the model pool to inspect or configure. Settings and reports apply to this pool; choose Add model queue for a new backend.'
          )}
        >
          {t('Model queue')}
        </QueueFieldLabel>
        <NativeSelect
          id='pq-model-select'
          value={pool}
          onChange={(e) => setSelected(e.target.value)}
        >
          <NativeSelectOption value={data.global_pool}>
            {t('Global queue / history')}
          </NativeSelectOption>
          {data.models.map((m) => (
            <NativeSelectOption key={m.pool} value={m.pool}>
              {m.model_name}
            </NativeSelectOption>
          ))}
          <NativeSelectOption value='new'>
            {t('Add model queue')}
          </NativeSelectOption>
        </NativeSelect>
      </Field>
      {(row || pool === 'new') && (
        <details
          key={`config:${pool}`}
          open={pool === 'new' ? true : undefined}
        >
          <summary className='cursor-pointer text-sm'>
            {t('Model queue configuration')}
          </summary>
          {row && (
            <p className='text-sm'>
              {t('Model active / desired revision')}:{' '}
              {row.activation_error ? '—' : row.active_revision}/{row.revision}{' '}
              · {row.activation_pending ? t('Activation pending') : t('Active')}
            </p>
          )}
          <QueueModelForm
            key={`${pool}:${row?.revision ?? 0}`}
            row={row}
            defaults={data.defaults}
            onSaved={setSelected}
          />
        </details>
      )}
      {pool !== 'new' && <QueueDetails key={pool} pool={pool} />}
    </SettingsSection>
  )
}

export function QueueDetails(props: { pool: string }) {
  const { t } = useTranslation()
  const [offset, setOffset] = useState(0)
  const overview = useQuery({
    queryKey: ['priority-queue', 'overview', props.pool, offset],
    queryFn: () =>
      queueGet<QueueOverview>(`overview?offset=${offset}&limit=50`, props.pool),
    refetchInterval: 5000,
    refetchIntervalInBackground: false,
    retry: false,
  })
  if (overview.isPending) return <p role='status'>{t('Loading...')}</p>
  if (!overview.data) {
    return (
      <Alert variant='destructive'>
        <AlertDescription>
          {t('Failed to load queue data.')}
          <Button variant='outline' onClick={() => overview.refetch()}>
            {t('Retry')}
          </Button>
        </AlertDescription>
      </Alert>
    )
  }
  const data = overview.data
  return (
    <div className='space-y-4'>
      {overview.isError && (
        <Alert variant='destructive'>
          <AlertDescription>{t('Failed to load queue data.')}</AlertDescription>
        </Alert>
      )}
      <p className='text-sm'>
        {data.config.model_name ?? data.config.pool} · {t('Waiting')}:{' '}
        {data.waiting_count} · {t('Concurrency')}: {data.concurrency}/
        {data.config.model_name && !data.config.model_enabled
          ? '—'
          : data.config.max_concurrency}{' '}
        · {t('Active / desired revision')}: {data.policy.revision}/
        {data.desired_policy.revision}
      </p>
      <p className='text-sm'>
        {t('Data status')}: {queueDataStatus(data.telemetry.data_status, t)} ·{' '}
        {t('Telemetry backlog')}: {data.telemetry.backlog} · {t('Wait (s)')}:{' '}
        {(data.telemetry.oldest_lag_ms / 1000).toFixed(1)} ·{' '}
        {t('Telemetry gaps')}:{' '}
        {data.telemetry.scheduler_dropped +
          data.telemetry.app_dropped +
          data.telemetry.invalid_events}{' '}
        · {t('Unclean sessions')}: {data.telemetry.unclean_sessions}
      </p>
      {(!data.enabled ||
        !data.compatible ||
        !data.ready ||
        data.activation.activation_pending ||
        data.policy.revision !== data.desired_policy.revision) && (
        <Alert variant='destructive'>
          <AlertDescription>
            {t('Queue disabled, incompatible, or policy activation pending.')}
          </AlertDescription>
        </Alert>
      )}
      {data.config.model_name && (
        <p className='text-sm'>
          {t('Model active / desired revision')}:{' '}
          {data.activation.active_revision}/{data.activation.desired_revision} ·{' '}
          {data.activation.activation_pending
            ? t('Activation pending')
            : t('Active')}
        </p>
      )}
      <h4 className='font-medium'>{t('Waiting')}</h4>
      <QueueEntryTable entries={data.waiting} />
      <div className='flex gap-2'>
        <Button
          variant='outline'
          disabled={offset === 0}
          onClick={() => setOffset(Math.max(0, offset - 50))}
        >
          {t('Previous')}
        </Button>
        <Button
          variant='outline'
          disabled={offset + 50 >= data.waiting_count}
          onClick={() => setOffset(offset + 50)}
        >
          {t('Next')}
        </Button>
      </div>
      <details>
        <summary className='cursor-pointer text-sm'>
          {t('Active requests')} ({Math.min(data.concurrency, 50)})
        </summary>
        <QueueEntryTable entries={data.active_requests} />
      </details>
      <Separator />
      {data.config.model_name && (
        <>
          <QueuePressurePanel
            pool={props.pool}
            disabled={
              !data.enabled ||
              !data.compatible ||
              !data.ready ||
              data.activation.activation_pending ||
              data.policy.revision !== data.desired_policy.revision
            }
          />
          <Separator />
        </>
      )}
      <QueuePolicyForm
        key={data.desired_policy.revision}
        policy={data.desired_policy}
        pool={props.pool}
        disabled={
          overview.isError ||
          !data.enabled ||
          !data.compatible ||
          !data.ready ||
          data.activation.activation_pending ||
          data.policy.revision !== data.desired_policy.revision
        }
      />
      <Separator />
      <QueueReports pool={props.pool} />
    </div>
  )
}
