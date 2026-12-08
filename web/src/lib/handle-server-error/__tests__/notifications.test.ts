import assert from 'node:assert/strict'
import { test } from 'node:test'

import { AxiosError, AxiosHeaders } from 'axios'
import i18next from 'i18next'
import { toast } from 'sonner'

import { handleServerError } from '../../handle-server-error'

await i18next.init({ lng: 'en', resources: { en: { translation: {} } } })

for (const scenario of [
  {
    name: 'backend message without title',
    error: new AxiosError('HTTP 400', undefined, undefined, undefined, {
      data: { message: 'invalid minimum samples' },
      status: 400,
      statusText: 'Bad Request',
      headers: {},
      config: { headers: new AxiosHeaders() },
    }),
    expected: 'invalid minimum samples',
  },
  {
    name: 'legacy title',
    error: new AxiosError('HTTP 400', undefined, undefined, undefined, {
      data: { title: 'Invalid policy' },
      status: 400,
      statusText: 'Bad Request',
      headers: {},
      config: { headers: new AxiosHeaders() },
    }),
    expected: 'Invalid policy',
  },
  {
    name: 'business error',
    error: new Error('policy revision conflict'),
    expected: 'policy revision conflict',
  },
  {
    name: 'empty transport error',
    error: new AxiosError(''),
    expected: 'Something went wrong!',
  },
  {
    name: 'unknown error',
    error: undefined,
    expected: 'Something went wrong!',
  },
]) {
  test(`${scenario.name} produces one nonempty error notification`, () => {
    const start = toast.getHistory().length
    handleServerError(scenario.error)
    const messages = toast.getHistory().slice(start)
    assert.equal(messages.length, 1)
    const notification = messages[0]
    assert.ok(notification && 'type' in notification)
    assert.equal(notification.type, 'error')
    assert.equal(notification.title, scenario.expected)
  })
}
