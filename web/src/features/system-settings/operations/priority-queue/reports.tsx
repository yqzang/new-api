import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useState } from 'react'
import { useTranslation } from 'react-i18next'

import { Button } from '@/components/ui/button'
import { Field } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { NativeSelect, NativeSelectOption } from '@/components/ui/native-select'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { handleServerError } from '@/lib/handle-server-error'

import { downloadQueueReport, queueGet, queuePost } from './api'
import { QueueFieldLabel } from './field-label'
import { queueDataStatus } from './status'
import type { QueueReport } from './types'

export function QueueReports(props: { pool?: string }) {
  const { t } = useTranslation()
  const client = useQueryClient()
  const [period, setPeriod] = useState('daily')
  const [date, setDate] = useState(() =>
    new Intl.DateTimeFormat('en-CA', {
      timeZone: 'Asia/Shanghai',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
    }).format(new Date())
  )
  const [reason, setReason] = useState('')
  const reports = useQuery({
    queryKey: ['priority-queue', 'reports', props.pool],
    queryFn: () => queueGet<QueueReport[]>('reports', props.pool),
  })
  const build = useMutation({
    mutationFn: () =>
      queuePost('reports', { period, date, reason }, props.pool),
    onSuccess: () => {
      void client.invalidateQueries({
        queryKey: ['priority-queue', 'reports', props.pool],
      })
    },
    onError: (error) => handleServerError(error),
  })
  const download = useMutation({
    mutationFn: (v: { id: number; format: 'json' | 'html' }) =>
      downloadQueueReport(v.id, v.format, props.pool),
    onError: (error) => handleServerError(error),
  })
  return (
    <div className='space-y-4'>
      <h4 className='font-medium'>{t('Queue reports')}</h4>
      <p className='text-muted-foreground text-sm'>
        {t(
          'Asia/Shanghai: daily 00:10, Monday 00:20, month start 00:30. Reports before telemetry coverage are incomplete.'
        )}
      </p>
      <form
        className='flex flex-wrap items-end gap-3'
        onSubmit={(e) => {
          e.preventDefault()
          build.mutate()
        }}
      >
        <Field className='w-auto'>
          <QueueFieldLabel
            htmlFor='pq-period'
            help={t(
              'Generate a daily, weekly or monthly report for the selected pool. Periods use Asia/Shanghai calendar boundaries; compare runs using the same period.'
            )}
          >
            {t('Period')}
          </QueueFieldLabel>
          <NativeSelect
            id='pq-period'
            value={period}
            onChange={(e) => setPeriod(e.target.value)}
          >
            <NativeSelectOption value='daily'>{t('Daily')}</NativeSelectOption>
            <NativeSelectOption value='weekly'>
              {t('Weekly')}
            </NativeSelectOption>
            <NativeSelectOption value='monthly'>
              {t('Monthly')}
            </NativeSelectOption>
          </NativeSelect>
        </Field>
        <Field className='w-auto'>
          <QueueFieldLabel
            htmlFor='pq-date'
            help={t(
              'Select a date within the report period: that day, its Monday-based week or its calendar month. Use a completed period for evaluation; current periods or missing telemetry may be incomplete.'
            )}
          >
            {t('Date')}
          </QueueFieldLabel>
          <Input
            id='pq-date'
            type='date'
            required
            value={date}
            onChange={(e) => setDate(e.target.value)}
          />
        </Field>
        <Field className='min-w-48 flex-1'>
          <QueueFieldLabel
            htmlFor='pq-report-reason'
            help={t(
              'Required audit reason, up to 500 bytes. Describe the purpose and expected effect; do not include API keys or other secrets.'
            )}
          >
            {t('Change reason')}
          </QueueFieldLabel>
          <Input
            id='pq-report-reason'
            required
            maxLength={500}
            value={reason}
            onChange={(e) => setReason(e.target.value)}
          />
        </Field>
        <Button type='submit' disabled={build.isPending || !reason.trim()}>
          {t('Generate report')}
        </Button>
      </form>
      {reports.isError && <p role='alert'>{t('Failed to load queue data.')}</p>}
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>{t('Period')}</TableHead>
            <TableHead>{t('Date')}</TableHead>
            <TableHead>{t('Revision')}</TableHead>
            <TableHead>{t('Data status')}</TableHead>
            <TableHead>{t('Download')}</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {(reports.data ?? []).map((r) => (
            <TableRow key={r.id}>
              <TableCell>
                {{
                  daily: t('Daily'),
                  weekly: t('Weekly'),
                  monthly: t('Monthly'),
                }[r.period] ?? t('Unknown')}
              </TableCell>
              <TableCell>
                {new Date(r.start_ms).toLocaleDateString(undefined, {
                  timeZone: 'Asia/Shanghai',
                })}
              </TableCell>
              <TableCell>{r.revision}</TableCell>
              <TableCell>{queueDataStatus(r.status, t)}</TableCell>
              <TableCell>
                <div className='flex gap-2'>
                  {(['json', 'html'] as const).map((format) => (
                    <Button
                      type='button'
                      variant='outline'
                      size='sm'
                      key={format}
                      disabled={download.isPending}
                      onClick={() => download.mutate({ id: r.id, format })}
                    >
                      {format.toUpperCase()}
                    </Button>
                  ))}
                </div>
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </div>
  )
}
