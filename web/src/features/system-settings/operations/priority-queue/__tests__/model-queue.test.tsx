import assert from 'node:assert/strict'
import { after, afterEach, test } from 'node:test'

import type { AxiosResponse, InternalAxiosRequestConfig } from 'axios'
import { Window } from 'happy-dom'

import type { ModelQueue, QueueOverview } from '../types'

const domWindow = new Window()
for (const key of [
  'window',
  'document',
  'navigator',
  'HTMLElement',
  'HTMLInputElement',
  'Node',
  'NodeFilter',
  'Element',
  'Event',
  'InputEvent',
  'CustomEvent',
  'MutationObserver',
  'getComputedStyle',
  'localStorage',
  'requestAnimationFrame',
  'cancelAnimationFrame',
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
const { useAuthStore } = await import('@/stores/auth-store')
const { QueueModelForm } = await import('../model-form')
const { default: PriorityQueueSection } = await import('../index')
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
const capacity = {
  max_concurrency: 2,
  max_waiting: 100,
  max_waiting_per_key: 10,
  max_waiting_per_user: 20,
  max_wait_seconds: 300,
}
const row: ModelQueue = {
  ...capacity,
  model_name: 'backend-A',
  pool: 'pool-A',
  enabled: true,
  next_model: 'public-B',
  next_sensitive_model: 'internal-C',
  revision: 4,
  active_revision: 4,
  desired_revision: 4,
  activation_pending: false,
  activation_error: false,
}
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
  useAuthStore.getState().auth.reset()
  localStorage.clear()
})
after(() => domWindow.close())

function response(
  config: InternalAxiosRequestConfig,
  data: unknown
): AxiosResponse {
  return {
    status: 200,
    statusText: 'OK',
    headers: {},
    config,
    data: { success: true, data },
  }
}

async function renderQueue(children: React.ReactNode) {
  const container = document.createElement('div')
  document.body.append(container)
  const root = createRoot(container)
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  })
  mounted = { root, container, client }
  await act(async () =>
    root.render(
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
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
    input.dispatchEvent(
      new InputEvent('input', {
        bubbles: true,
        inputType: 'insertText',
        data: value,
      })
    )
  })
}

async function submit(container: HTMLElement) {
  await act(async () => {
    container
      .querySelector('form')
      ?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
  })
}

test('editing a model preserves its binding and submits disabled state with the expected revision', async () => {
  const requests: Array<Record<string, unknown>> = []
  let saved = ''
  api.defaults.adapter = async (config) => {
    requests.push(JSON.parse(config.data as string) as Record<string, unknown>)
    return response(config, {
      config: { ...row, enabled: false, revision: 5 },
      activation: { activation_pending: true },
    })
  }
  const container = await renderQueue(
    <QueueModelForm
      row={row}
      defaults={capacity}
      onSaved={(pool) => {
        saved = pool
      }}
    />
  )
  assert.equal(
    container.querySelector<HTMLInputElement>('#pq-model-name')?.readOnly,
    true
  )
  const checkbox =
    container.querySelector<HTMLButtonElement>('[role="checkbox"]')
  assert.ok(checkbox)
  await act(async () => checkbox.click())
  assert.equal(checkbox.getAttribute('aria-checked'), 'false')
  await changeInput(container, 'pq-model-max_concurrency_characters', '204800')
  await changeInput(container, 'pq-next-model', '')
  await changeInput(container, 'pq-next-sensitive-model', 'internal-D')
  await changeInput(container, 'pq-model-reason', 'Disable model queue')
  await submit(container)
  assert.equal(requests[0]?.expected_revision, 4)
  assert.equal(requests[0]?.enabled, false)
  assert.equal(requests[0]?.model_name, 'backend-A')
  assert.equal(requests[0]?.max_concurrency_characters, 204800)
  assert.equal(requests[0]?.next_model, '')
  assert.equal(requests[0]?.next_sensitive_model, 'internal-D')
  assert.equal(saved, 'pool-A')
  assert.ok(
    container
      .querySelector('[role="status"]')
      ?.textContent?.includes('activation pending')
  )
})

test('failed model save retains user values and permits retry', async () => {
  api.defaults.adapter = async (config) => ({
    ...response(config, null),
    data: { success: false, message: 'revision conflict' },
  })
  let saved = false
  const container = await renderQueue(
    <QueueModelForm
      row={row}
      defaults={capacity}
      onSaved={() => {
        saved = true
      }}
    />
  )
  await changeInput(container, 'pq-model-max_concurrency', '7')
  await changeInput(container, 'pq-next-model', 'public-retry')
  await changeInput(container, 'pq-model-reason', 'Reallocate capacity')
  await submit(container)
  assert.equal(saved, false)
  assert.equal(
    container.querySelector<HTMLInputElement>('#pq-next-model')?.value,
    'public-retry'
  )
  assert.equal(
    container.querySelector<HTMLInputElement>('#pq-model-max_concurrency')
      ?.value,
    '7'
  )
  assert.equal(
    container.querySelector<HTMLInputElement>('#pq-model-reason')?.value,
    'Reallocate capacity'
  )
  assert.equal(
    container.querySelector<HTMLButtonElement>('button[type="submit"]')
      ?.disabled,
    false
  )
})

test('invalid new model shows an accessible error without sending a save', async () => {
  let requests = 0
  api.defaults.adapter = async (config) => {
    if (config.method === 'get') {
      return response(config, { items: [], total: 0, page_size: 100 })
    }
    requests++
    throw new Error('unexpected save')
  }
  const container = await renderQueue(
    <QueueModelForm defaults={capacity} onSaved={() => {}} />
  )
  await submit(container)
  assert.equal(requests, 0)
  assert.equal(
    container.querySelector('#pq-model-name')?.getAttribute('aria-invalid'),
    'true'
  )
  assert.ok(container.querySelector('[role="alert"]'))
})

test('new queue searches exact model names across pages and saves the chosen name unchanged', async () => {
  const pages: number[] = []
  let payload: Record<string, unknown> | undefined
  api.defaults.adapter = async (config) => {
    if (config.method === 'get') {
      assert.equal(config.url, '/api/models/')
      pages.push(config.params.p as number)
      const items =
        config.params.p === 1
          ? [
              { model_name: 'backend-prefix', name_rule: 1 },
              { model_name: 'backend-A', name_rule: 0 },
            ]
          : [
              { model_name: 'backend-Z', name_rule: 0 },
              { model_name: 'backend-A', name_rule: 0 },
            ]
      return response(config, { items, total: 4, page_size: 2 })
    }
    payload = JSON.parse(config.data as string) as Record<string, unknown>
    return response(config, {
      config: { ...row, model_name: payload.model_name },
      activation: { activation_pending: false },
    })
  }
  const container = await renderQueue(
    <QueueModelForm defaults={capacity} onSaved={() => {}} />
  )
  assert.deepEqual(pages, [1, 2])
  await act(async () =>
    container.querySelector<HTMLInputElement>('#pq-model-name')?.focus()
  )
  await changeInput(container, 'pq-model-name', 'backend')
  assert.deepEqual(
    [...document.querySelectorAll('[role="option"]')].map(
      (item) => item.textContent
    ),
    ['backend-A', 'backend-Z']
  )
  await changeInput(container, 'pq-model-name', 'backend-Z')
  const options = document.querySelectorAll<HTMLElement>('[role="option"]')
  assert.equal(options.length, 1)
  await act(async () => options[0].click())
  assert.equal(
    container.querySelector<HTMLInputElement>('#pq-model-name')?.value,
    'backend-Z'
  )
  await changeInput(container, 'pq-model-reason', 'Add model from list')
  await submit(container)
  assert.equal(payload?.model_name, 'backend-Z')
  assert.equal(payload?.expected_revision, 0)
})

test('model list failure can be retried without losing a manually entered mapped backend name', async () => {
  let attempts = 0
  let payload: Record<string, unknown> | undefined
  api.defaults.adapter = async (config) => {
    if (config.method === 'get') {
      if (++attempts === 1) throw new Error('model list offline')
      return response(config, { items: [], total: 0, page_size: 100 })
    }
    payload = JSON.parse(config.data as string) as Record<string, unknown>
    return response(config, {
      config: row,
      activation: { activation_pending: false },
    })
  }
  const container = await renderQueue(
    <QueueModelForm defaults={capacity} onSaved={() => {}} />
  )
  assert.ok(
    container
      .querySelector('[role="alert"]')
      ?.textContent?.includes('Model list unavailable')
  )
  await act(async () =>
    container.querySelector<HTMLInputElement>('#pq-model-name')?.focus()
  )
  await changeInput(container, 'pq-model-name', 'mapped-backend-C')
  const retry = [...container.querySelectorAll('button')].find(
    (button) => button.textContent === 'Retry'
  )
  assert.ok(retry)
  await act(async () => retry.click())
  assert.equal(attempts, 2)
  assert.equal(container.querySelector('[role="alert"]'), null)
  assert.equal(
    container.querySelector<HTMLInputElement>('#pq-model-name')?.value,
    'mapped-backend-C'
  )
  const trigger = container.querySelector<HTMLButtonElement>(
    'button[aria-haspopup="listbox"]'
  )
  assert.ok(trigger)
  await act(async () => trigger.click())
  assert.ok(
    document
      .querySelector('[data-slot="combobox-empty"]')
      ?.textContent?.includes('No matching models')
  )
  await changeInput(container, 'pq-model-reason', 'Bind mapped backend')
  await submit(container)
  assert.equal(payload?.model_name, 'mapped-backend-C')
})

test('model lookup shows loading and a pending save disables the model input', async () => {
  let load: (() => void) | undefined
  let save: (() => void) | undefined
  api.defaults.adapter = (config) =>
    new Promise<AxiosResponse>((resolve) => {
      if (config.method === 'get') {
        if (load) {
          resolve(response(config, { items: [], total: 0, page_size: 100 }))
          return
        }
        load = () =>
          resolve(response(config, { items: [], total: 0, page_size: 100 }))
      } else {
        save = () =>
          resolve(
            response(config, {
              config: row,
              activation: { activation_pending: false },
            })
          )
      }
    })
  const container = await renderQueue(
    <QueueModelForm defaults={capacity} onSaved={() => {}} />
  )
  assert.ok(
    container
      .querySelector('[role="status"]')
      ?.textContent?.includes('Loading models')
  )
  assert.ok(load)
  await act(async () => load?.())
  await changeInput(container, 'pq-model-name', 'mapped-model')
  await changeInput(container, 'pq-model-reason', 'Add mapped model')
  await submit(container)
  assert.ok(save)
  assert.equal(
    container.querySelector<HTMLInputElement>('#pq-model-name')?.disabled,
    true
  )
  await act(async () => save?.())
  assert.equal(
    container.querySelector<HTMLInputElement>('#pq-model-name')?.disabled,
    false
  )
})

test('invalid handover target blocks save and marks its field', async () => {
  let requests = 0
  api.defaults.adapter = async () => {
    requests++
    throw new Error('unexpected save')
  }
  const container = await renderQueue(
    <QueueModelForm row={row} defaults={capacity} onSaved={() => {}} />
  )
  await changeInput(container, 'pq-next-sensitive-model', 'invalid target')
  await changeInput(container, 'pq-model-reason', 'Configure handover')
  await submit(container)
  assert.equal(requests, 0)
  assert.equal(
    container
      .querySelector('#pq-next-sensitive-model')
      ?.getAttribute('aria-invalid'),
    'true'
  )
})

test('switching model resets pagination and ignores a late response from the previous model', async () => {
  useAuthStore.getState().auth.setUser({ id: 1, username: 'test', role: 100 })
  const requests: Array<{ url?: string; pool: unknown }> = []
  let late: (() => void) | undefined
  const overview = (pool: string): QueueOverview => ({
    enabled: true,
    compatible: true,
    ready: true,
    activation: {
      active_revision: 4,
      desired_revision: 4,
      activation_pending: pool === 'pool-B',
    },
    policy,
    desired_policy: policy,
    config: {
      ...capacity,
      pool,
      model_name: pool === 'pool-A' ? 'backend-A' : 'backend-B',
      model_enabled: pool === 'pool-A',
    },
    waiting_count: 51,
    concurrency: 0,
    waiting: [],
    active_requests: [],
    telemetry: {
      data_status: 'complete',
      backlog: 0,
      oldest_lag_ms: 0,
      scheduler_dropped: 0,
      app_dropped: 0,
      app_pending: 0,
      unclean_sessions: 0,
      epoch_changes: 0,
      invalid_events: 0,
    },
  })
  api.defaults.adapter = async (config) => {
    const pool = config.params?.pool as string
    requests.push({ url: config.url, pool })
    if (config.url?.endsWith('models')) {
      return response(config, {
        scope: 'model',
        enabled: true,
        global_pool: 'global',
        defaults: capacity,
        models: [
          row,
          { ...row, pool: 'pool-B', model_name: 'backend-B', enabled: false },
        ],
      })
    }
    if (config.url?.includes('offset=50')) {
      return new Promise<AxiosResponse>((resolve) => {
        late = () => resolve(response(config, overview('pool-A')))
      })
    }
    if (config.url?.includes('overview')) {
      return response(config, overview(pool))
    }
    if (config.url?.endsWith('pressure')) {
      return {
        ...response(config, null),
        data: { success: false, message: 'pressure telemetry unavailable' },
      }
    }
    return response(config, [])
  }
  const container = await renderQueue(<PriorityQueueSection />)
  const next = [...container.querySelectorAll('button')].find(
    (button) => button.textContent === 'Next'
  )
  assert.ok(next)
  await act(async () => next.click())
  assert.ok(late)
  const select = container.querySelector<HTMLSelectElement>('#pq-model-select')
  assert.ok(select)
  await act(async () => {
    select.value = 'pool-B'
    select.dispatchEvent(new Event('change', { bubbles: true }))
  })
  assert.ok(
    requests.some(
      (request) =>
        request.pool === 'pool-B' && request.url?.includes('offset=0')
    )
  )
  assert.ok(
    requests.some(
      (request) => request.pool === 'pool-B' && request.url?.endsWith('reports')
    )
  )
  await act(async () => late?.())
  assert.equal(select.value, 'pool-B')
  assert.ok(container.textContent?.includes('backend-B · Waiting'))
  assert.equal(
    container.querySelector<HTMLInputElement>('#pq-business')?.disabled,
    true
  )
})
