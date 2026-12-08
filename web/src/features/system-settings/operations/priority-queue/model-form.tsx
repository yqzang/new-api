import { zodResolver } from '@hookform/resolvers/zod'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { Controller, useForm } from 'react-hook-form'
import { useTranslation } from 'react-i18next'

import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Field, FieldGroup } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { handleServerError } from '@/lib/handle-server-error'

import { queuePost } from './api'
import { BackendModelInput } from './backend-model-input'
import { QueueFieldLabel } from './field-label'
import { queueModelSchema, type QueueModelValues } from './lib/schema'
import type { ModelActivation, ModelQueue, QueueCapacity } from './types'

export function QueueModelForm(props: {
  row?: ModelQueue
  defaults: QueueCapacity
  onSaved: (pool: string) => void
}) {
  const { t } = useTranslation()
  const client = useQueryClient()
  const form = useForm<QueueModelValues>({
    resolver: zodResolver(queueModelSchema),
    defaultValues: {
      ...props.defaults,
      ...props.row,
      max_concurrency_characters:
        props.row?.max_concurrency_characters ??
        props.defaults.max_concurrency_characters ??
        0,
      model_name: props.row?.model_name ?? '',
      enabled: props.row?.enabled ?? false,
      next_model: props.row?.next_model ?? '',
      next_sensitive_model: props.row?.next_sensitive_model ?? '',
      reason: '',
    },
  })
  const save = useMutation({
    mutationFn: (values: QueueModelValues) =>
      queuePost<{ config: ModelQueue; activation: ModelActivation }>('models', {
        ...values,
        expected_revision: props.row?.revision ?? 0,
      }),
    onSuccess: async (result) => {
      form.reset({ ...form.getValues(), reason: '' })
      await client.invalidateQueries({ queryKey: ['priority-queue'] })
      props.onSaved(result.config.pool)
    },
    onError: (error) => {
      handleServerError(error)
      void client.invalidateQueries({ queryKey: ['priority-queue', 'models'] })
    },
  })
  const fields = [
    [
      'max_concurrency',
      t('Maximum concurrency'),
      t(
        'Hard limit on simultaneous upstream requests in this pool, shared across gateway nodes using the same Redis pool. Start from measured safe capacity; the dynamic cap cannot exceed it.'
      ),
    ],
    [
      'max_waiting',
      t('Max waiting'),
      t(
        'Maximum requests waiting for admission in this pool. New arrivals are rejected when the queue is full. Set this together with the wait timeout.'
      ),
    ],
    [
      'max_waiting_per_key',
      t('Max waiting per key'),
      t(
        'Maximum requests an API key can have waiting in this pool. Set a lower limit to keep a single key from filling the queue.'
      ),
    ],
    [
      'max_waiting_per_user',
      t('Max waiting per user'),
      t(
        'Maximum queued requests per account across its API keys in this pool. Multiple keys share this limit; size it to prevent one account from monopolizing waiting capacity.'
      ),
    ],
    [
      'max_wait_seconds',
      t('Max wait (seconds)'),
      t(
        'Maximum time a request may wait for admission, in seconds. This excludes upstream execution; keep the client timeout longer than queue wait plus inference time.'
      ),
    ],
  ] as const
  return (
    <form
      className='space-y-4'
      onSubmit={form.handleSubmit((v) => save.mutate(v))}
    >
      <p className='text-muted-foreground text-sm'>
        {t(
          'Use the exact backend model name after channel mapping. Changes activate after in-flight requests drain; new requests receive 503 while draining.'
        )}
      </p>
      <Field data-invalid={!!form.formState.errors.model_name}>
        <QueueFieldLabel
          htmlFor='pq-model-name'
          help={t(
            'Use the exact backend model name after channel mapping. Select an existing model or enter one manually; the name cannot be changed after creation.'
          )}
        >
          {t('Backend model')}
        </QueueFieldLabel>
        {props.row ? (
          <Input
            id='pq-model-name'
            readOnly
            disabled={save.isPending}
            aria-invalid={!!form.formState.errors.model_name}
            {...form.register('model_name')}
          />
        ) : (
          <Controller
            name='model_name'
            control={form.control}
            render={({ field, fieldState }) => (
              <BackendModelInput
                value={field.value}
                onChange={field.onChange}
                onBlur={field.onBlur}
                inputRef={field.ref}
                disabled={save.isPending}
                invalid={fieldState.invalid}
              />
            )}
          />
        )}
      </Field>
      <Controller
        name='enabled'
        control={form.control}
        render={({ field }) => (
          <Field orientation='horizontal'>
            <Checkbox
              id='pq-model-enabled'
              name={field.name}
              ref={field.ref}
              checked={field.value}
              onCheckedChange={field.onChange}
              onBlur={field.onBlur}
              disabled={save.isPending}
            />
            <QueueFieldLabel
              htmlFor='pq-model-enabled'
              help={t(
                'Enable admission and priority ordering for this backend model. Automatic pressure adjustment also requires enforce mode; enable the queue before configuring pressure control.'
              )}
            >
              {t('Enable model queue')}
            </QueueFieldLabel>
          </Field>
        )}
      />
      <FieldGroup className='grid gap-3 sm:grid-cols-3'>
        {fields.map(([name, label, help]) => (
          <Field key={name}>
            <QueueFieldLabel htmlFor={`pq-model-${name}`} help={help}>
              {label}
            </QueueFieldLabel>
            <Input
              id={`pq-model-${name}`}
              type='number'
              min={1}
              max={name === 'max_wait_seconds' ? 86400 : 10000}
              disabled={save.isPending}
              aria-invalid={!!form.formState.errors[name]}
              {...form.register(name, { valueAsNumber: true })}
            />
          </Field>
        ))}
      </FieldGroup>
      <Field>
        <QueueFieldLabel
          htmlFor='pq-model-max_concurrency_characters'
          help={t(
            'Maximum combined Unicode input characters for concurrent requests in this pool. Use 0 for unlimited. A request that exceeds a nonzero limit on its own is rejected.'
          )}
        >
          {t('Concurrent input character limit (0 = unlimited)')}
        </QueueFieldLabel>
        <Input
          id='pq-model-max_concurrency_characters'
          type='number'
          min={0}
          max={2147483647}
          disabled={save.isPending}
          aria-invalid={!!form.formState.errors.max_concurrency_characters}
          {...form.register('max_concurrency_characters', {
            valueAsNumber: true,
          })}
        />
      </Field>
      <FieldGroup className='grid gap-3 sm:grid-cols-2'>
        <Field>
          <QueueFieldLabel
            htmlFor='pq-next-model'
            help={t(
              'Gateway model name used when this queue is busy and the next header is empty. Leave blank to wait here unless the header selects a target. Permissions still apply; handover occurs at most once.'
            )}
          >
            {t('Default next model')}
          </QueueFieldLabel>
          <Input
            id='pq-next-model'
            disabled={save.isPending}
            aria-invalid={!!form.formState.errors.next_model}
            {...form.register('next_model')}
          />
        </Field>
        <Field>
          <QueueFieldLabel
            htmlFor='pq-next-sensitive-model'
            help={t(
              'Approved internal gateway model for sensitive requests when this queue is busy. Leave blank to wait here. Sensitive routing ignores the ordinary next target; verify internal channels and permissions.'
            )}
          >
            {t('Default sensitive next model')}
          </QueueFieldLabel>
          <Input
            id='pq-next-sensitive-model'
            disabled={save.isPending}
            aria-invalid={!!form.formState.errors.next_sensitive_model}
            {...form.register('next_sensitive_model')}
          />
        </Field>
      </FieldGroup>
      <p className='text-muted-foreground text-sm'>
        {t(
          'Use accessible gateway model names. Empty targets keep requests in this queue. Sensitive requests use only the sensitive target and internal channels. Handover occurs once, only when busy.'
        )}
      </p>
      <Field>
        <QueueFieldLabel
          htmlFor='pq-model-reason'
          help={t(
            'Required audit reason, up to 500 bytes. Describe the purpose and expected effect; do not include API keys or other secrets.'
          )}
        >
          {t('Change reason')}
        </QueueFieldLabel>
        <Input
          id='pq-model-reason'
          disabled={save.isPending}
          maxLength={500}
          aria-invalid={!!form.formState.errors.reason}
          {...form.register('reason')}
        />
      </Field>
      {Object.keys(form.formState.errors).length > 0 && (
        <p role='alert'>
          {t(
            'Enter an exact model name, valid capacities and a change reason.'
          )}
        </p>
      )}
      {save.data && (
        <p role='status'>
          {save.data.activation.activation_pending
            ? t('Model configuration saved; activation pending.')
            : t('Model configuration activated.')}
        </p>
      )}
      <Button type='submit' disabled={save.isPending}>
        {t('Save model queue')}
      </Button>
    </form>
  )
}
