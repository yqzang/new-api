import assert from 'node:assert/strict'
import { after, afterEach, test } from 'node:test'

import { Window } from 'happy-dom'

import type { PressureSnapshot } from '../types'

const originalSetInterval = globalThis.setInterval
const originalSetTimeout = globalThis.setTimeout
globalThis.setInterval = ((...args: Parameters<typeof setInterval>) => {
  const timer = originalSetInterval(...args)
  timer.unref?.()
  return timer
}) as typeof setInterval
globalThis.setTimeout = ((...args: Parameters<typeof setTimeout>) => {
  const timer = originalSetTimeout(...args)
  timer.unref?.()
  return timer
}) as typeof setTimeout
const domWindow = new Window()
for (const key of [
  'window',
  'document',
  'navigator',
  'HTMLElement',
  'HTMLInputElement',
  'HTMLSelectElement',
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
const { AxiosError } = await import('axios')
const { toast } = await import('sonner')
const { QueuePressurePanel } = await import('../pressure-panel')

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

const snapshot: PressureSnapshot = {
  pool: 'pool-A',
  at_ms: 1,
  model_revision: 4,
  policy_revision: 3,
  policy: {
    mode: 'observe',
    model_revision: 4,
    min_concurrency: 2,
    initial_concurrency: 8,
    min_samples: 20,
    capacity_429_min: 5,
    capacity_429_ratio: 0.1,
    cooldown_seconds: 60,
    health_recovery: 120,
    runtime_ttl_seconds: 30,
    slo_ms: [1000, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    baseline_p95_ms: [500, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    handover_mode: 'legacy_busy',
    wait_slo_ms: 0,
    compatible_targets: [],
  },
  static_cap: 8,
  effective_cap: 8,
  waiting: 3,
  concurrency: 8,
  oldest_wait_ms: 2400,
  fresh: true,
  state: 'overloaded',
  reason: 'capacity evidence',
  fast: {
    seconds: 60,
    gaps: 0,
    strata: [],
    success_completions_per_second: 1.5,
    completed_actual_output_tokens_per_second: 0,
  },
  slow: {
    seconds: 300,
    gaps: 0,
    strata: [],
    success_completions_per_second: 1,
    completed_actual_output_tokens_per_second: 42,
  },
}

afterEach(async () => {
  if (mounted) {
    await act(async () => mounted?.root.unmount())
    mounted.container.remove()
    mounted.client.clear()
    mounted = undefined
  }
  api.defaults.adapter = originalAdapter
  globalThis.setInterval = originalSetInterval
  globalThis.setTimeout = originalSetTimeout
  localStorage.clear()
})
after(() => domWindow.close())

async function renderPanel() {
  const container = document.createElement('div')
  document.body.append(container)
  const root = createRoot(container)
  const client = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  })
  mounted = { root, container, client }
  await act(async () =>
    root.render(
      <QueryClientProvider client={client}>
        <QueuePressurePanel pool='pool-A' disabled={false} />
      </QueryClientProvider>
    )
  )
  return container
}

async function changeValue(
  container: HTMLElement,
  selector: string,
  value: string
) {
  const input = container.querySelector<HTMLInputElement | HTMLSelectElement>(
    selector
  )
  assert.ok(input)
  const prototype =
    input instanceof HTMLSelectElement
      ? HTMLSelectElement.prototype
      : HTMLInputElement.prototype
  await act(async () => {
    Object.getOwnPropertyDescriptor(prototype, 'value')?.set?.call(input, value)
    input.dispatchEvent(
      new Event(input instanceof HTMLSelectElement ? 'change' : 'input', {
        bubbles: true,
      })
    )
  })
}

test('fresh overload telemetry is visible and an admin can enable enforce mode', async () => {
  const requests: Array<{
    method?: string
    url?: string
    params?: Record<string, unknown>
    body?: Record<string, unknown>
  }> = []
  api.defaults.adapter = async (config) => {
    requests.push({
      method: config.method,
      url: config.url,
      params: config.params as Record<string, unknown> | undefined,
      body: config.data
        ? (JSON.parse(config.data as string) as Record<string, unknown>)
        : undefined,
    })
    return {
      status: 200,
      statusText: 'OK',
      headers: {},
      config,
      data: {
        success: true,
        data:
          config.method === 'put' ? { activation_pending: false } : snapshot,
      },
    }
  }

  const container = await renderPanel()
  assert.ok(container.textContent?.includes('overloaded'))
  assert.ok(container.textContent?.includes('8 / 3'))
  assert.ok(container.textContent?.includes('1.50 req/s'))

  await changeValue(container, '#pq-pressure-mode', 'enforce')
  await changeValue(container, '#pq-pressure-capacity-429-min', '6')
  await changeValue(container, '#pq-pressure-capacity-429-ratio', '0.2')
  await changeValue(container, '#pq-pressure-runtime-ttl', '45')
  await changeValue(
    container,
    '#pq-pressure-reason',
    'Enable model pressure control'
  )
  await act(async () =>
    container
      .querySelector('form')
      ?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
  )

  const saved = requests.find((request) => request.method === 'put')
  assert.equal(saved?.url, '/api/priority-queue/pressure/policy')
  assert.equal(saved?.params?.pool, 'pool-A')
  assert.deepEqual(saved?.body, {
    expected_revision: 3,
    policy: {
      ...snapshot.policy,
      mode: 'enforce',
      capacity_429_min: 6,
      capacity_429_ratio: 0.2,
      runtime_ttl_seconds: 45,
    },
    reason: 'Enable model pressure control',
  })
})

test('editing minimum samples after a model revision change binds the current revision', async () => {
  let body:
    | { policy: Record<string, unknown>; expected_revision: number }
    | undefined
  api.defaults.adapter = async (config) => {
    if (config.method === 'put') body = JSON.parse(config.data as string)
    return {
      status: 200,
      statusText: 'OK',
      headers: {},
      config,
      data: {
        success: true,
        data:
          config.method === 'put'
            ? { activation_pending: false }
            : { ...snapshot, model_revision: 5 },
      },
    }
  }
  const container = await renderPanel()
  assert.ok(
    container.textContent?.includes('The model configuration has changed.')
  )
  await changeValue(container, '#pq-pressure-samples', '30')
  await changeValue(container, '#pq-pressure-reason', 'Tune minimum samples')
  await act(async () =>
    container
      .querySelector('form')
      ?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
  )
  assert.equal(body?.policy.model_revision, 5)
  assert.equal(body?.policy.min_samples, 30)
  assert.equal(body?.expected_revision, 3)
})

for (const failure of ['http', 'business'] as const) {
  test(`${failure} policy rejection shows one nonempty error and keeps edits`, async () => {
    const message = 'pressure policy must bind the current model_revision'
    api.defaults.adapter = async (config) => {
      if (config.method === 'put' && failure === 'http') {
        throw new AxiosError(
          'Request failed with status code 400',
          AxiosError.ERR_BAD_REQUEST,
          config,
          {},
          {
            status: 400,
            statusText: 'Bad Request',
            headers: {},
            config,
            data: { success: false, message },
          }
        )
      }
      return {
        status: 200,
        statusText: 'OK',
        headers: {},
        config,
        data:
          config.method === 'put'
            ? { success: false, message }
            : { success: true, data: snapshot },
      }
    }
    const container = await renderPanel()
    await changeValue(container, '#pq-pressure-samples', '30')
    await changeValue(container, '#pq-pressure-reason', 'Tune minimum samples')
    const historyLength = toast.getHistory().length
    await act(async () =>
      container
        .querySelector('form')
        ?.dispatchEvent(
          new Event('submit', { bubbles: true, cancelable: true })
        )
    )
    const errors = toast
      .getHistory()
      .slice(historyLength)
      .filter((item) => 'type' in item && item.type === 'error')
    assert.equal(errors.length, 1)
    const notification = errors[0]
    assert.ok(notification && 'title' in notification)
    assert.equal(notification.title, message)
    assert.equal(
      container.querySelector<HTMLInputElement>('#pq-pressure-samples')?.value,
      '30'
    )
    assert.equal(
      container.querySelector<HTMLInputElement>('#pq-pressure-reason')?.value,
      'Tune minimum samples'
    )
  })
}

test('a concurrent model change refreshes the binding and allows explicit retry with retained edits', async () => {
  const submissions: Array<{
    policy: { model_revision: number; min_samples: number }
  }> = []
  let revision = snapshot.model_revision
  api.defaults.adapter = async (config) => {
    if (config.method === 'put') {
      submissions.push(JSON.parse(config.data as string))
      if (submissions.length === 1) {
        revision = 5
        throw new AxiosError(
          'Request failed with status code 400',
          AxiosError.ERR_BAD_REQUEST,
          config,
          {},
          {
            status: 400,
            statusText: 'Bad Request',
            headers: {},
            config,
            data: {
              success: false,
              message: 'pressure policy must bind the current model_revision',
            },
          }
        )
      }
    }
    return {
      status: 200,
      statusText: 'OK',
      headers: {},
      config,
      data: {
        success: true,
        data:
          config.method === 'put'
            ? { activation_pending: false }
            : { ...snapshot, model_revision: revision },
      },
    }
  }
  const container = await renderPanel()
  await changeValue(container, '#pq-pressure-samples', '30')
  await changeValue(container, '#pq-pressure-reason', 'Tune minimum samples')
  await act(async () =>
    container
      .querySelector('form')
      ?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
  )
  assert.equal(
    submissions.length,
    1,
    'a failed save must not be retried automatically'
  )
  assert.ok(
    container.textContent?.includes('The model configuration has changed.')
  )
  assert.equal(
    container.querySelector<HTMLInputElement>('#pq-pressure-samples')?.value,
    '30'
  )
  await act(async () =>
    container
      .querySelector('form')
      ?.dispatchEvent(new Event('submit', { bubbles: true, cancelable: true }))
  )
  assert.deepEqual(
    submissions.map((item) => item.policy.model_revision),
    [4, 5]
  )
  assert.equal(submissions[1]?.policy.min_samples, 30)
})
