import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useEffect, useRef, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'

import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Field, FieldGroup } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { NativeSelect, NativeSelectOption } from '@/components/ui/native-select'
import { handleServerError } from '@/lib/handle-server-error'

import { queueGet, queuePut } from './api'
import { QueueFieldLabel } from './field-label'
import { pressureAdvice } from './pressure-advice'
import type { PressurePolicy, PressureSnapshot } from './types'

const lengthBuckets = [
  '2K',
  '4K',
  '8K',
  '16K',
  '32K',
  '48K',
  '72K',
  '96K',
  '128K',
  '>128K',
]

export function QueuePressurePanel(props: { pool: string; disabled: boolean }) {
  const { t } = useTranslation()
  const client = useQueryClient()
  const pressure = useQuery({
    queryKey: ['priority-queue', 'pressure', props.pool],
    queryFn: () => queueGet<PressureSnapshot>('pressure', props.pool),
    enabled: !props.disabled,
    refetchInterval: 5000,
    refetchIntervalInBackground: false,
    retry: false,
  })
  const data = pressure.data
  const dataRef = useRef(data)
  dataRef.current = data
  const [mode, setMode] = useState<PressurePolicy['mode']>('off')
  const [minConcurrency, setMinConcurrency] = useState(1)
  const [initialConcurrency, setInitialConcurrency] = useState(1)
  const [minSamples, setMinSamples] = useState(50)
  const [capacity429Min, setCapacity429Min] = useState(5)
  const [capacity429Ratio, setCapacity429Ratio] = useState(0.1)
  const [cooldown, setCooldown] = useState(60)
  const [healthRecovery, setHealthRecovery] = useState(120)
  const [runtimeTtlSeconds, setRuntimeTtlSeconds] = useState(30)
  const [slo, setSlo] = useState<number[]>(Array(10).fill(0))
  const [baseline, setBaseline] = useState<number[]>(Array(10).fill(0))
  const [reason, setReason] = useState('')

  useEffect(() => {
    const current = dataRef.current
    if (!current) return
    setMode(current.policy.mode)
    setMinConcurrency(current.policy.min_concurrency)
    setInitialConcurrency(current.policy.initial_concurrency)
    setMinSamples(current.policy.min_samples)
    setCapacity429Min(current.policy.capacity_429_min)
    setCapacity429Ratio(current.policy.capacity_429_ratio)
    setCooldown(current.policy.cooldown_seconds)
    setHealthRecovery(current.policy.health_recovery)
    setRuntimeTtlSeconds(current.policy.runtime_ttl_seconds)
    setSlo(current.policy.slo_ms)
    setBaseline(current.policy.baseline_p95_ms)
    setReason('')
  }, [data?.policy_revision])

  const save = useMutation({
    mutationFn: () => {
      if (!data) throw new Error(t('Pressure status is not available.'))
      const policy: PressurePolicy = {
        model_revision: data.model_revision,
        mode,
        min_concurrency: minConcurrency,
        initial_concurrency: initialConcurrency,
        min_samples: minSamples,
        capacity_429_min: capacity429Min,
        capacity_429_ratio: capacity429Ratio,
        cooldown_seconds: cooldown,
        health_recovery: healthRecovery,
        runtime_ttl_seconds: runtimeTtlSeconds,
        slo_ms: slo,
        baseline_p95_ms: baseline,
        handover_mode: data.policy.handover_mode,
        wait_slo_ms: data.policy.wait_slo_ms,
        compatible_targets: data.policy.compatible_targets,
      }
      return queuePut<{ activation_pending: boolean }>(
        'pressure/policy',
        { expected_revision: data.policy_revision, policy, reason },
        props.pool,
        { skipErrorHandler: true, skipBusinessError: true }
      )
    },
    onSuccess: (result) => {
      toast.success(
        result.activation_pending
          ? t('Pressure policy saved; activation pending.')
          : t('Pressure policy updated.')
      )
      setReason('')
      void client.invalidateQueries({ queryKey: ['priority-queue'] })
    },
    onError: (error) => {
      handleServerError(error)
      void pressure.refetch()
    },
  })

  if (props.disabled) return null
  if (pressure.isPending) {
    return <p role='status'>{t('Loading pressure status...')}</p>
  }
  if (!data) {
    return (
      <Alert variant='destructive'>
        <AlertDescription>
          {t('Failed to load pressure status.')}{' '}
          <Button variant='outline' onClick={() => pressure.refetch()}>
            {t('Retry')}
          </Button>
        </AlertDescription>
      </Alert>
    )
  }

  const advice = pressureAdvice(data)
  const updateBucket = (
    values: number[],
    setValues: (next: number[]) => void,
    index: number,
    value: number
  ) => {
    const next = [...values]
    next[index] = value
    setValues(next)
  }
  const busy = save.isPending || pressure.isError

  return (
    <section className='space-y-4' aria-labelledby='pq-pressure-title'>
      <div className='flex flex-wrap items-center justify-between gap-2'>
        <h4 id='pq-pressure-title' className='font-medium'>
          {t('Upstream pressure control')}
        </h4>
        <Button
          variant='outline'
          disabled={pressure.isFetching}
          onClick={() => pressure.refetch()}
        >
          {t('Refresh')}
        </Button>
      </div>
      {pressure.isError && (
        <p role='alert'>{t('Failed to refresh pressure status.')}</p>
      )}
      <dl className='grid grid-cols-2 gap-x-4 gap-y-2 text-sm sm:grid-cols-4'>
        <div>
          <dt className='text-muted-foreground'>{t('Pressure state')}</dt>
          <dd>{t(data.state)}</dd>
        </div>
        <div>
          <dt className='text-muted-foreground'>{t('Automatic mode')}</dt>
          <dd>{t(data.policy.mode)}</dd>
        </div>
        <div>
          <dt className='text-muted-foreground'>
            {t('Effective / static cap')}
          </dt>
          <dd>
            {data.effective_cap} / {data.static_cap}
          </dd>
        </div>
        <div>
          <dt className='text-muted-foreground'>
            {t('Concurrency / waiting')}
          </dt>
          <dd>
            {data.concurrency} / {data.waiting}
          </dd>
        </div>
        <div>
          <dt className='text-muted-foreground'>{t('Oldest queue wait')}</dt>
          <dd>{(data.oldest_wait_ms / 1000).toFixed(1)} s</dd>
        </div>
        <div>
          <dt className='text-muted-foreground'>{t('Telemetry')}</dt>
          <dd>{data.fresh ? t('Fresh') : t('Stale or incomplete')}</dd>
        </div>
        <div>
          <dt className='text-muted-foreground'>{t('Fast window')}</dt>
          <dd>
            {data.fast.seconds}s ·{' '}
            {data.fast.success_completions_per_second.toFixed(2)} req/s
          </dd>
        </div>
        <div>
          <dt className='text-muted-foreground'>{t('Slow window')}</dt>
          <dd>
            {data.slow.seconds}s ·{' '}
            {data.slow.completed_actual_output_tokens_per_second.toFixed(1)}{' '}
            tokens/s
          </dd>
        </div>
      </dl>
      <Alert>
        <AlertDescription>
          <strong>{t('Dynamic recommendation')}:</strong> {t(advice.message)}
          {data.reason ? ` ${t('Reason')}: ${t(data.reason)}` : ''}
        </AlertDescription>
      </Alert>
      <div className='overflow-x-auto'>
        <table className='w-full min-w-[680px] text-left text-sm'>
          <thead>
            <tr className='text-muted-foreground border-b'>
              <th className='py-2 pr-3'>{t('Channel')}</th>
              <th className='py-2 pr-3'>{t('Length')}</th>
              <th className='py-2 pr-3'>{t('Stream')}</th>
              <th className='py-2 pr-3'>{t('Completed')}</th>
              <th className='py-2 pr-3'>{t('Success')}</th>
              <th className='py-2 pr-3'>{t('Capacity 429')}</th>
              <th className='py-2 pr-3'>{t('P95 latency (ms)')}</th>
              <th className='py-2'>{t('State')}</th>
            </tr>
          </thead>
          <tbody>
            {data.fast.strata.map((stratum) => (
              <tr
                key={`${stratum.channel_id}:${stratum.length_bucket}:${stratum.stream}`}
                className='border-b'
              >
                <td className='py-2 pr-3'>{stratum.channel_id}</td>
                <td className='py-2 pr-3'>
                  {lengthBuckets[stratum.length_bucket] ??
                    stratum.length_bucket}
                </td>
                <td className='py-2 pr-3'>
                  {stratum.stream ? t('Yes') : t('No')}
                </td>
                <td className='py-2 pr-3'>{stratum.completed}</td>
                <td className='py-2 pr-3'>{stratum.success}</td>
                <td className='py-2 pr-3'>{stratum.capacity_429}</td>
                <td className='py-2 pr-3'>
                  {stratum.stream
                    ? (stratum.content_p95_upper_ms ?? '—')
                    : (stratum.latency_p95_upper_ms ?? '—')}
                </td>
                <td className='py-2'>{t(stratum.state)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <form
        className='space-y-3'
        onSubmit={(event) => {
          event.preventDefault()
          save.mutate()
        }}
      >
        {data.policy.model_revision !== data.model_revision && (
          <Alert>
            <AlertDescription>
              {t(
                'The model configuration has changed. Review concurrency limits before applying this policy to the current model revision.'
              )}
            </AlertDescription>
          </Alert>
        )}
        <FieldGroup className='grid gap-3 sm:grid-cols-3'>
          <Field>
            <QueueFieldLabel
              htmlFor='pq-pressure-mode'
              help={t(
                'off stops collection; observe collects and evaluates; enforce adjusts admission automatically. Start with observe. Previously enforced safety limits and expiry fallback remain when switching off.'
              )}
            >
              {t('Automatic mode')}
            </QueueFieldLabel>
            <NativeSelect
              id='pq-pressure-mode'
              value={mode}
              disabled={busy}
              onChange={(event) =>
                setMode(event.target.value as PressurePolicy['mode'])
              }
            >
              <NativeSelectOption value='off'>{t('off')}</NativeSelectOption>
              <NativeSelectOption value='observe'>
                {t('observe')}
              </NativeSelectOption>
              <NativeSelectOption value='enforce'>
                {t('enforce')}
              </NativeSelectOption>
            </NativeSelect>
          </Field>
          <Field>
            <QueueFieldLabel
              htmlFor='pq-pressure-min'
              help={t(
                'Safe concurrency used after control-state loss or expiry, and the automatic reduction floor. Minimum 1. Previously enforced lower fallback values are retained; raising this field alone may not raise the actual fallback.'
              )}
            >
              {t('Fallback minimum concurrency')}
            </QueueFieldLabel>
            <Input
              id='pq-pressure-min'
              type='number'
              min={1}
              max={data.static_cap}
              value={minConcurrency}
              disabled={busy}
              onChange={(event) =>
                setMinConcurrency(Number(event.target.value))
              }
            />
          </Field>
          <Field>
            <QueueFieldLabel
              htmlFor='pq-pressure-initial'
              help={t(
                'Candidate initial cap: minimum \u2264 initial \u2264 static cap. New enforce policies start at the safe fallback; existing protection can keep a lower cap. Use an audited temporary override to raise it; recovery may later exceed this initial value.'
              )}
            >
              {t('Initial concurrency cap')}
            </QueueFieldLabel>
            <Input
              id='pq-pressure-initial'
              type='number'
              min={minConcurrency}
              max={data.static_cap}
              value={initialConcurrency}
              disabled={busy}
              onChange={(event) =>
                setInitialConcurrency(Number(event.target.value))
              }
            />
          </Field>
          <Field>
            <QueueFieldLabel
              htmlFor='pq-pressure-samples'
              help={t(
                'Required completed calls per channel, input-length bucket and stream type in the 60-second window. Range 5\u2013100000; default 50. Too high a threshold can prevent recovery for long or sparse requests.'
              )}
            >
              {t('Minimum samples')}
            </QueueFieldLabel>
            <Input
              id='pq-pressure-samples'
              type='number'
              min={5}
              max={100000}
              value={minSamples}
              disabled={busy}
              onChange={(event) => setMinSamples(Number(event.target.value))}
            />
          </Field>
          <Field>
            <QueueFieldLabel
              htmlFor='pq-pressure-cooldown'
              help={t(
                'Minimum interval between capacity changes, 30\u2013600 seconds. Overload reductions require at least 60 seconds plus confirmed evidence; start at 60 seconds to reduce oscillation.'
              )}
            >
              {t('Cooldown (seconds)')}
            </QueueFieldLabel>
            <Input
              id='pq-pressure-cooldown'
              type='number'
              min={30}
              max={600}
              value={cooldown}
              disabled={busy}
              onChange={(event) => setCooldown(Number(event.target.value))}
            />
          </Field>
          <Field>
            <QueueFieldLabel
              htmlFor='pq-pressure-health-recovery'
              help={t(
                'Continuous healthy evidence required before adding one concurrency slot, 60\u20133600 seconds. Recovery also needs healthy slow-window data, latency headroom, waiting demand and cooldown; each increase restarts confirmation.'
              )}
            >
              {t('Health recovery period (seconds)')}
            </QueueFieldLabel>
            <Input
              id='pq-pressure-health-recovery'
              type='number'
              min={60}
              max={3600}
              value={healthRecovery}
              disabled={busy}
              onChange={(event) =>
                setHealthRecovery(Number(event.target.value))
              }
            />
          </Field>
        </FieldGroup>
        <details>
          <summary className='cursor-pointer text-sm'>
            {t('Advanced pressure controls')}
          </summary>
          <FieldGroup className='mt-3 grid gap-3 sm:grid-cols-3'>
            <Field>
              <QueueFieldLabel
                htmlFor='pq-pressure-capacity-429-min'
                help={t(
                  'Minimum capacity-related 429 responses in the 60-second window before the 429 ratio can mark a stratum overloaded. Keep this at or below minimum samples; 5 is a useful starting point.'
                )}
              >
                {t('Capacity 429 minimum')}
              </QueueFieldLabel>
              <Input
                id='pq-pressure-capacity-429-min'
                type='number'
                min={3}
                max={minSamples}
                value={capacity429Min}
                disabled={busy}
                onChange={(event) =>
                  setCapacity429Min(Number(event.target.value))
                }
              />
            </Field>
            <Field>
              <QueueFieldLabel
                htmlFor='pq-pressure-capacity-429-ratio'
                help={t(
                  'Minimum fraction of completed requests that must be capacity-related 429 responses. Use a decimal from 0.01 to 1; 0.10 means 10%.'
                )}
              >
                {t('Capacity 429 ratio')}
              </QueueFieldLabel>
              <Input
                id='pq-pressure-capacity-429-ratio'
                type='number'
                min={0.01}
                max={1}
                step={0.01}
                value={capacity429Ratio}
                disabled={busy}
                onChange={(event) =>
                  setCapacity429Ratio(Number(event.target.value))
                }
              />
            </Field>
            <Field>
              <QueueFieldLabel
                htmlFor='pq-pressure-runtime-ttl'
                help={t(
                  'Redis runtime-state lease in seconds. If the scheduler stops refreshing it, the queue falls back to the protected minimum; keep this above the normal scheduler interval.'
                )}
              >
                {t('Runtime state TTL (seconds)')}
              </QueueFieldLabel>
              <Input
                id='pq-pressure-runtime-ttl'
                type='number'
                min={15}
                max={120}
                value={runtimeTtlSeconds}
                disabled={busy}
                onChange={(event) =>
                  setRuntimeTtlSeconds(Number(event.target.value))
                }
              />
            </Field>
          </FieldGroup>
        </details>
        <details>
          <summary className='cursor-pointer text-sm'>
            {t('Latency targets by input length')}
          </summary>
          <div className='mt-3 space-y-2'>
            <p className='text-muted-foreground text-sm'>
              {t(
                'Enter milliseconds for each input-length bucket. P95 is the latency that 95% of samples meet. Streaming measures time to first useful content. Other requests measure time to completion. Both exclude gateway queue wait.'
              )}
            </p>
            <div className='grid gap-2 sm:grid-cols-2 lg:grid-cols-5'>
              {lengthBuckets.map((bucket, index) => (
                <fieldset
                  key={bucket}
                  className='grid grid-cols-2 gap-2 rounded-md border p-2'
                >
                  <legend className='px-1 text-sm'>{bucket}</legend>
                  <Field>
                    <QueueFieldLabel
                      htmlFor={`pq-slo-${index}`}
                      help={t(
                        'Set the highest P95 latency your users can accept for this bucket. For automatic recovery, P95 must stay at or below 80% of the SLO and the other health checks must pass. A value of 0 disables latency-based overload detection for this bucket and blocks automatic recovery while the bucket is active.'
                      )}
                    >
                      {t('SLO ms')}
                    </QueueFieldLabel>
                    <Input
                      id={`pq-slo-${index}`}
                      type='number'
                      min={0}
                      max={86400000}
                      value={slo[index] ?? 0}
                      disabled={busy}
                      onChange={(event) =>
                        updateBucket(
                          slo,
                          setSlo,
                          index,
                          Number(event.target.value)
                        )
                      }
                    />
                  </Field>
                  <Field>
                    <QueueFieldLabel
                      htmlFor={`pq-baseline-${index}`}
                      help={t(
                        'Use the pressure panel to find the P95 for this model and input length under healthy, steady load. Latency-based overload requires P95 above both twice the baseline and the SLO, plus evidence of saturation. A value of 0 disables this overload check for the bucket. Recovery still uses the SLO.'
                      )}
                    >
                      {t('Baseline P95 ms')}
                    </QueueFieldLabel>
                    <Input
                      id={`pq-baseline-${index}`}
                      type='number'
                      min={0}
                      max={86400000}
                      value={baseline[index] ?? 0}
                      disabled={busy}
                      onChange={(event) =>
                        updateBucket(
                          baseline,
                          setBaseline,
                          index,
                          Number(event.target.value)
                        )
                      }
                    />
                  </Field>
                </fieldset>
              ))}
            </div>
          </div>
        </details>
        <Field>
          <QueueFieldLabel
            htmlFor='pq-pressure-reason'
            help={t(
              'Required audit reason, up to 500 bytes. Describe the purpose and expected effect; do not include API keys or other secrets.'
            )}
          >
            {t('Change reason')}
          </QueueFieldLabel>
          <Input
            id='pq-pressure-reason'
            maxLength={500}
            value={reason}
            disabled={busy}
            onChange={(event) => setReason(event.target.value)}
          />
        </Field>
        {mode === 'enforce' && mode !== data.policy.mode && (
          <Alert variant='destructive'>
            <AlertDescription>
              {t(
                'Enforce starts at the fallback minimum concurrency and then adjusts gradually. Verify this value before applying.'
              )}
            </AlertDescription>
          </Alert>
        )}
        <Button type='submit' disabled={busy || reason.trim().length === 0}>
          {save.isPending ? t('Saving...') : t('Apply pressure policy')}
        </Button>
      </form>
    </section>
  )
}
