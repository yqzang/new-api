import assert from 'node:assert/strict'
import { after, afterEach, test } from 'node:test'

import type { AxiosResponse } from 'axios'
import { Window } from 'happy-dom'

const domWindow = new Window()
for (const key of [
  'window',
  'document',
  'navigator',
  'HTMLElement',
  'HTMLInputElement',
  'Node',
  'Element',
  'Event',
  'CustomEvent',
  'MutationObserver',
  'getComputedStyle',
  'localStorage',
] as const) {
  Object.defineProperty(globalThis, key, {
    configurable: true,
    value: domWindow[key],
  })
}
const { act } = await import('react')
const { createRoot } = await import('react-dom/client')
const { QueryClient, QueryClientProvider, notifyManager } =
  await import('@tanstack/react-query')
const i18next = (await import('i18next')).default
const { initReactI18next } = await import('react-i18next')
await i18next
  .use(initReactI18next)
  .init({ lng: 'en', resources: { en: { translation: {} } } })
const { api } = await import('@/lib/api')
const { QueuePolicyForm } = await import('../policy-form')
;(
  globalThis as typeof globalThis & { IS_REACT_ACT_ENVIRONMENT?: boolean }
).IS_REACT_ACT_ENVIRONMENT = true
notifyManager.setScheduler(queueMicrotask)
const originalAdapter = api.defaults.adapter
let mounted:
  | {
      root: ReturnType<typeof createRoot>
      container: HTMLDivElement
      client: InstanceType<typeof QueryClient>
    }
  | undefined
const policy = {
  revision: 1,
  business_weight: 6000,
  length_weight: 4000,
  compensation_seconds: 120,
  char_limits: [2048, 4096, 8192, 16384, 32768, 49152, 73728, 98304, 131072],
  length_scores: [95, 85, 75, 65, 55, 45, 35, 25, 15, 5],
}

afterEach(async () => {
  if (mounted) {
    await act(async () => mounted?.root.unmount())
    mounted.container.remove()
    mounted.client.clear()
    mounted = undefined
  }
  api.defaults.adapter = originalAdapter
  localStorage.clear()
})
after(() => {
  domWindow.close()
})

async function renderPolicy(disabled = false) {
  const container = document.createElement('div')
  document.body.append(container)
  const root = createRoot(container)
  const client = new QueryClient({
    defaultOptions: { mutations: { retry: false } },
  })
  mounted = { root, container, client }
  await act(async () =>
    root.render(
      <QueryClientProvider client={client}>
        <QueuePolicyForm policy={policy} disabled={disabled} />
      </QueryClientProvider>
    )
  )
  return container
}

async function changeInput(container: HTMLElement, id: string, value: string) {
  const input = container.querySelector<HTMLInputElement>(`#${id}`)
  assert.ok(input)
  await act(async () => {
    Object.getOwnPropertyDescriptor(
      HTMLInputElement.prototype,
      'value'
    )?.set?.call(input, value)
    input.dispatchEvent(new Event('input', { bubbles: true }))
  })
}

test('disabled policy prevents edits and preview or publish actions', async () => {
  const container = await renderPolicy(true)
  for (const input of container.querySelectorAll('input')) {
    assert.equal(input.disabled, true)
  }
  assert.equal(
    container.querySelector<HTMLButtonElement>('button[type="submit"]')
      ?.disabled,
    true
  )
  const publish = [...container.querySelectorAll('button')].find(
    (button) => button.textContent === 'Confirm and publish policy'
  )
  assert.equal(publish?.disabled, true)
  for (const input of container.querySelectorAll('input')) {
    const label = container.querySelector<HTMLLabelElement>(
      `label[for="${input.id}"]`
    )
    assert.ok(label)
    const help = [...container.querySelectorAll('button')].find(
      (button) =>
        button.getAttribute('aria-label') ===
        i18next.t('Help for {{field}}', { field: label.textContent })
    )
    assert.ok(help)
    assert.equal(help.disabled, false)
  }
})

test('invalid weight totals show an accessible error without sending a request', async () => {
  let requests = 0
  api.defaults.adapter = async () => {
    requests++
    throw new Error('unexpected request')
  }
  const container = await renderPolicy()
  await changeInput(container, 'pq-reason', 'approved change')
  await changeInput(container, 'pq-length', '50')
  await act(async () => {
    container
      .querySelector('form')
      ?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
  })
  assert.equal(requests, 0)
  assert.equal(
    container.querySelector('#pq-length')?.getAttribute('aria-invalid'),
    'true'
  )
  assert.ok(container.querySelector('[role="alert"]'))
})

test('preview enables publication and subsequent user edits invalidate it', async () => {
  const requests: Array<{ url?: string; body: Record<string, unknown> }> = []
  api.defaults.adapter = async (config) => {
    requests.push({
      url: config.url,
      body: JSON.parse(config.data as string) as Record<string, unknown>,
    })
    return {
      status: 200,
      statusText: 'OK',
      headers: {},
      config,
      data: {
        success: true,
        data: {
          preview_id: 'preview-one',
          before: [],
          after: [],
          total_waiting: 0,
          expires_in_seconds: 120,
        },
      },
    }
  }
  const container = await renderPolicy()
  const publish = [...container.querySelectorAll('button')].find(
    (button) => button.textContent === 'Confirm and publish policy'
  )
  assert.ok(publish)
  assert.equal(publish.disabled, true)
  await changeInput(container, 'pq-reason', 'approved change')
  await act(async () => {
    container
      .querySelector('form')
      ?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
  })
  assert.equal(requests[0]?.url, '/api/priority-queue/policy/preview')
  assert.equal(publish.disabled, false)
  assert.ok(container.querySelector('[aria-live="polite"]'))
  await changeInput(container, 'pq-reason', 'changed proposal')
  assert.equal(publish.disabled, true)
  assert.equal(container.querySelector('[aria-live="polite"]'), null)
})

test('confirmed publication sends the exact preview receipt and disables repeat publication', async () => {
  const requests: Array<{ url?: string; body: Record<string, unknown> }> = []
  api.defaults.adapter = async (config) => {
    requests.push({
      url: config.url,
      body: JSON.parse(config.data as string) as Record<string, unknown>,
    })
    const data = config.url?.endsWith('preview')
      ? {
          preview_id: 'receipt-one',
          before: [],
          after: [],
          expires_in_seconds: 120,
        }
      : { activation_pending: false }
    return {
      status: 200,
      statusText: 'OK',
      headers: {},
      config,
      data: { success: true, data },
    }
  }
  const container = await renderPolicy()
  await changeInput(container, 'pq-reason', 'approved change')
  await act(async () => {
    container
      .querySelector('form')
      ?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
  })
  const publish = [...container.querySelectorAll('button')].find(
    (button) => button.textContent === 'Confirm and publish policy'
  )
  assert.ok(publish)
  await act(async () => publish.click())
  assert.equal(requests[1]?.url, '/api/priority-queue/policy/publish')
  assert.deepEqual(requests[1]?.body, {
    ...requests[0]?.body,
    preview_id: 'receipt-one',
  })
  assert.equal(publish.disabled, true)
})

test('failed preview leaves publishing disabled and permits a fresh preview', async () => {
  api.defaults.adapter = async (config) => ({
    status: 200,
    statusText: 'OK',
    headers: {},
    config,
    data: { success: false, message: 'preview unavailable' },
  })
  const container = await renderPolicy()
  await changeInput(container, 'pq-reason', 'approved change')
  await act(async () => {
    container
      .querySelector('form')
      ?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
  })
  assert.equal(
    [...container.querySelectorAll('button')].find(
      (button) => button.textContent === 'Confirm and publish policy'
    )?.disabled,
    true
  )
  assert.equal(
    container.querySelector<HTMLButtonElement>('button[type="submit"]')
      ?.disabled,
    false
  )
  assert.equal(container.querySelector('[aria-live="polite"]'), null)
})

test('pending preview disables every field until the response arrives', async () => {
  let complete: (() => void) | undefined
  api.defaults.adapter = (config) =>
    new Promise<AxiosResponse>((resolve) => {
      complete = () =>
        resolve({
          status: 200,
          statusText: 'OK',
          headers: {},
          config,
          data: {
            success: true,
            data: {
              preview_id: 'pending-receipt',
              before: [],
              after: [],
              expires_in_seconds: 120,
            },
          },
        })
    })
  const container = await renderPolicy()
  await changeInput(container, 'pq-reason', 'approved change')
  await act(async () => {
    container
      .querySelector('form')
      ?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
  })
  for (const input of container.querySelectorAll('input')) {
    assert.equal(input.disabled, true)
  }
  assert.ok(complete)
  await act(async () => complete?.())
  assert.equal(
    [...container.querySelectorAll('button')].find(
      (button) => button.textContent === 'Confirm and publish policy'
    )?.disabled,
    false
  )
})
