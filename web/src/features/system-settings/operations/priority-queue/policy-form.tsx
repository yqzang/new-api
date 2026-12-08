import { zodResolver } from '@hookform/resolvers/zod'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { nanoid } from 'nanoid'
import { useEffect, useState } from 'react'
import { useForm } from 'react-hook-form'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'

import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Field, FieldGroup } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { handleServerError } from '@/lib/handle-server-error'

import { queuePost } from './api'
import { QueueEntryTable } from './entry-table'
import { QueueFieldLabel } from './field-label'
import { queuePolicySchema, type QueuePolicyValues } from './lib/schema'
import type { PolicyChange, PolicyPreview, QueuePolicy } from './types'

const buckets = [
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

export function QueuePolicyForm(props: {
  policy: QueuePolicy
  disabled: boolean
  pool?: string
}) {
  const { t } = useTranslation()
  const client = useQueryClient()
  const [preview, setPreview] = useState<{
    change: PolicyChange
    result: PolicyPreview
    values: string
    expires: number
  } | null>(null)
  const form = useForm<QueuePolicyValues>({
    resolver: zodResolver(queuePolicySchema),
    defaultValues: {
      business: props.policy.business_weight / 100,
      length: props.policy.length_weight / 100,
      seconds: props.policy.compensation_seconds,
      scores: props.policy.length_scores,
      reason: '',
    },
  })
  const values = form.watch()
  const previewValid =
    preview !== null && preview.values === JSON.stringify(values)
  useEffect(() => {
    if (!preview) return
    const timer = setTimeout(
      () => setPreview(null),
      Math.max(0, preview.expires - Date.now())
    )
    return () => clearTimeout(timer)
  }, [preview])
  const previewMutation = useMutation({
    mutationFn: async (values: QueuePolicyValues) => {
      const fingerprint = JSON.stringify(form.getValues())
      const change: PolicyChange = {
        expected_revision: props.policy.revision,
        operation_id: nanoid(),
        reason: values.reason,
        policy: {
          ...props.policy,
          business_weight: Math.round(values.business * 100),
          length_weight: Math.round(values.length * 100),
          compensation_seconds: values.seconds,
          length_scores: values.scores,
        },
      }
      const result = await queuePost<PolicyPreview>(
        'policy/preview',
        change,
        props.pool
      )
      return {
        change,
        result,
        values: fingerprint,
        expires: Date.now() + result.expires_in_seconds * 1000,
      }
    },
    onSuccess: setPreview,
    onError: (error) => handleServerError(error),
  })
  const publishMutation = useMutation({
    mutationFn: async () => {
      if (!preview || !previewValid || Date.now() >= preview.expires) {
        throw new Error(t('Preview expired. Preview again.'))
      }
      return queuePost<{ activation_pending: boolean }>(
        'policy/publish',
        {
          ...preview.change,
          preview_id: preview.result.preview_id,
        },
        props.pool
      )
    },
    onSuccess: (result) => {
      toast.success(
        result.activation_pending
          ? t('Policy saved; activation pending.')
          : t('Policy activated.')
      )
      setPreview(null)
      void client.invalidateQueries({ queryKey: ['priority-queue'] })
    },
    onError: (error) => {
      setPreview(null)
      handleServerError(error)
      void client.invalidateQueries({ queryKey: ['priority-queue'] })
    },
  })
  const busy =
    props.disabled || previewMutation.isPending || publishMutation.isPending
  return (
    <form
      className='space-y-4'
      onSubmit={form.handleSubmit((v) => previewMutation.mutate(v))}
    >
      <p className='text-muted-foreground text-sm'>
        {t(
          'Compensation increases continuously until the configured duration. A request keeps its score once admitted.'
        )}
      </p>
      <FieldGroup className='grid gap-4 sm:grid-cols-3'>
        <Field
          data-disabled={busy}
          data-invalid={!!form.formState.errors.business}
        >
          <QueueFieldLabel
            htmlFor='pq-business'
            help={t(
              'Percentage contributed by the key business priority, from 0 to 100. Business and length weights must total 100%; 60% is the agreed starting point.'
            )}
          >
            {t('Business weight (%)')}
          </QueueFieldLabel>
          <Input
            id='pq-business'
            type='number'
            step='0.01'
            aria-invalid={!!form.formState.errors.business}
            disabled={busy}
            {...form.register('business', { valueAsNumber: true })}
          />
        </Field>
        <Field
          data-disabled={busy}
          data-invalid={!!form.formState.errors.length}
        >
          <QueueFieldLabel
            htmlFor='pq-length'
            help={t(
              'Percentage contributed by input-length priority, from 0 to 100. Higher values favor shorter requests initially; use 40% with a 60% business weight.'
            )}
          >
            {t('Length weight (%)')}
          </QueueFieldLabel>
          <Input
            id='pq-length'
            type='number'
            step='0.01'
            aria-invalid={!!form.formState.errors.length}
            disabled={busy}
            {...form.register('length', { valueAsNumber: true })}
          />
        </Field>
        <Field
          data-disabled={busy}
          data-invalid={!!form.formState.errors.seconds}
        >
          <QueueFieldLabel
            htmlFor='pq-seconds'
            help={t(
              'Time in seconds for a waiting request’s length score to rise continuously from its initial value to 100. The default is 120 seconds. The score then stays at 100.'
            )}
          >
            {t('Compensation (seconds)')}
          </QueueFieldLabel>
          <Input
            id='pq-seconds'
            type='number'
            aria-invalid={!!form.formState.errors.seconds}
            disabled={busy}
            {...form.register('seconds', { valueAsNumber: true })}
          />
        </Field>
      </FieldGroup>
      <FieldGroup className='grid grid-cols-2 gap-3 sm:grid-cols-5'>
        {buckets.map((bucket, i) => (
          <Field
            key={bucket}
            data-disabled={busy}
            data-invalid={!!form.formState.errors.scores}
          >
            <QueueFieldLabel
              htmlFor={`pq-score-${i}`}
              help={t(
                'Initial length-priority score for this bucket, from 0 to 100. K means 1024 Unicode characters, not tokens. Scores must not increase as input grows; higher scores run earlier when other factors match.'
              )}
            >
              {bucket}
            </QueueFieldLabel>
            <Input
              id={`pq-score-${i}`}
              type='number'
              min={0}
              max={100}
              aria-invalid={!!form.formState.errors.scores}
              disabled={busy}
              {...form.register(`scores.${i}`, { valueAsNumber: true })}
            />
          </Field>
        ))}
      </FieldGroup>
      <Field data-disabled={busy} data-invalid={!!form.formState.errors.reason}>
        <QueueFieldLabel
          htmlFor='pq-reason'
          help={t(
            'Required audit reason, up to 500 bytes. Describe the purpose and expected effect; do not include API keys or other secrets.'
          )}
        >
          {t('Change reason')}
        </QueueFieldLabel>
        <Input
          id='pq-reason'
          maxLength={500}
          aria-invalid={!!form.formState.errors.reason}
          disabled={busy}
          {...form.register('reason')}
        />
      </Field>
      {Object.keys(form.formState.errors).length > 0 && (
        <Alert variant='destructive'>
          <AlertDescription>
            {t(
              'Use weights totaling 100%, descending scores from 0 to 100, a duration from 1 to 86400 seconds, and a reason.'
            )}
          </AlertDescription>
        </Alert>
      )}
      <div className='flex flex-wrap gap-2'>
        <Button type='submit' variant='outline' disabled={busy}>
          {t('Preview policy')}
        </Button>
        <Button
          type='button'
          disabled={busy || !previewValid}
          onClick={() => publishMutation.mutate()}
        >
          {t('Confirm and publish policy')}
        </Button>
      </div>
      {previewValid && (
        <div className='space-y-3' aria-live='polite'>
          <p className='text-sm'>
            {t(
              'Preview only: top 50 waiting requests. Publishing changes waiting order immediately.'
            )}
          </p>
          <QueueEntryTable entries={preview.result.after} />
        </div>
      )}
    </form>
  )
}
