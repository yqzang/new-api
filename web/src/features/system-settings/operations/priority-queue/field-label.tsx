import { useId, useState } from 'react'
import { useTranslation } from 'react-i18next'

import { FieldLabel } from '@/components/ui/field'
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip'

export function QueueFieldLabel(props: {
  htmlFor: string
  children: string
  help: string
}) {
  const { t } = useTranslation()
  const [open, setOpen] = useState(false)
  const helpId = useId()

  return (
    <div className='flex items-center gap-1'>
      <FieldLabel htmlFor={props.htmlFor}>{props.children}</FieldLabel>
      <TooltipProvider>
        <Tooltip open={open} onOpenChange={setOpen}>
          <TooltipTrigger
            type='button'
            aria-label={t('Help for {{field}}', { field: props.children })}
            aria-describedby={open ? helpId : undefined}
            closeOnClick={false}
            onClick={() => setOpen(true)}
            className='text-muted-foreground hover:text-foreground focus-visible:ring-ring inline-flex size-6 shrink-0 items-center justify-center rounded-sm focus-visible:ring-2 focus-visible:outline-none'
          >
            <span
              aria-hidden='true'
              className='inline-flex size-4 items-center justify-center rounded-full border text-xs'
            >
              ?
            </span>
          </TooltipTrigger>
          <TooltipContent
            id={helpId}
            role='tooltip'
            className='max-w-xs text-left leading-relaxed break-words'
          >
            {props.help}
          </TooltipContent>
        </Tooltip>
      </TooltipProvider>
    </div>
  )
}
