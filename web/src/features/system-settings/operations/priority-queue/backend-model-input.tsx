import { useQuery } from '@tanstack/react-query'
import { useTranslation } from 'react-i18next'

import { Button } from '@/components/ui/button'
import {
  Combobox,
  ComboboxContent,
  ComboboxEmpty,
  ComboboxInput,
  ComboboxItem,
  ComboboxList,
} from '@/components/ui/combobox'

import { getQueueModelNames } from './api'

export function BackendModelInput(props: {
  value: string
  onChange: (value: string) => void
  onBlur: () => void
  inputRef: React.Ref<HTMLInputElement>
  disabled: boolean
  invalid: boolean
}) {
  const { t } = useTranslation()
  const models = useQuery({
    queryKey: ['priority-queue', 'model-options'],
    queryFn: ({ signal }) => getQueueModelNames(signal),
    staleTime: 30_000,
    retry: false,
  })
  return (
    <>
      <Combobox
        items={models.data ?? []}
        value={props.value || null}
        inputValue={props.value}
        onInputValueChange={props.onChange}
        onValueChange={(value) => {
          if (value !== null) props.onChange(value)
        }}
        disabled={props.disabled}
      >
        <ComboboxInput
          id='pq-model-name'
          ref={props.inputRef}
          onBlur={props.onBlur}
          aria-invalid={props.invalid}
          aria-describedby='pq-model-help'
          disabled={props.disabled}
          placeholder={t('Search or enter a backend model')}
        />
        <ComboboxContent>
          <ComboboxEmpty>{t('No matching models')}</ComboboxEmpty>
          <ComboboxList>
            {(name: string) => (
              <ComboboxItem key={name} value={name}>
                {name}
              </ComboboxItem>
            )}
          </ComboboxList>
        </ComboboxContent>
      </Combobox>
      <p id='pq-model-help' className='text-muted-foreground text-sm'>
        {t(
          'Select from the models table or enter the exact backend name after channel mapping.'
        )}
      </p>
      {models.isFetching && <p role='status'>{t('Loading models...')}</p>}
      {models.isError && (
        <p role='alert'>
          {t('Model list unavailable. You can still enter a backend model.')}{' '}
          <Button
            type='button'
            variant='link'
            disabled={props.disabled || models.isFetching}
            onClick={() => void models.refetch()}
          >
            {t('Retry')}
          </Button>
        </p>
      )}
    </>
  )
}
