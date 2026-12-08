import type { TFunction } from 'i18next'

export function queueDataStatus(status: string, t: TFunction): string {
  switch (status) {
    case 'complete':
      return t('Complete')
    case 'provisional':
      return t('Provisional')
    case 'incomplete':
      return t('Incomplete')
    default:
      return t('Unknown')
  }
}
