import { useTranslation } from 'react-i18next'

import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'

import type { QueueEntry } from './types'

export function QueueEntryTable(props: { entries: QueueEntry[] }) {
  const { t } = useTranslation()
  return (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>{t('Rank')}</TableHead>
          <TableHead>{t('Token ID')}</TableHead>
          <TableHead>{t('Business score')}</TableHead>
          <TableHead>{t('Characters')}</TableHead>
          <TableHead>{t('Wait (s)')}</TableHead>
          <TableHead>{t('Total score')}</TableHead>
          <TableHead>{t('Business / length / aging')}</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {props.entries.length === 0 ? (
          <TableRow>
            <TableCell colSpan={7}>{t('No queued requests')}</TableCell>
          </TableRow>
        ) : (
          props.entries.map((e) => {
            let rank = e.position || '—'
            if (e.lease_expired) {
              rank = t('Expired')
            } else if (e.bypass) {
              rank = t('Bypass in flight')
            }
            return (
              <TableRow key={e.id}>
                <TableCell>{rank}</TableCell>
                <TableCell>{e.bypass ? '—' : e.token}</TableCell>
                <TableCell>{e.bypass ? '—' : e.priority}</TableCell>
                <TableCell>{e.bypass ? '—' : e.characters}</TableCell>
                <TableCell>{(e.wait_ms / 1000).toFixed(1)}</TableCell>
                <TableCell>{e.bypass ? '—' : e.score.toFixed(2)}</TableCell>
                <TableCell>
                  {e.bypass
                    ? '—'
                    : `${e.business_contribution.toFixed(2)} / ${e.length_contribution.toFixed(2)} / ${e.aging_contribution.toFixed(2)}`}
                </TableCell>
              </TableRow>
            )
          })
        )}
      </TableBody>
    </Table>
  )
}
