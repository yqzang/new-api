import { api, type ApiRequestConfig } from '@/lib/api'

// Model metadata may describe a matching rule rather than a concrete model.
// Only exact entries are suggestions; mapped backend names can still be typed.
export async function getQueueModelNames(
  signal?: AbortSignal
): Promise<string[]> {
  const names = new Set<string>()
  for (let page = 1; ; page++) {
    const response = await api.get('/api/models/', {
      params: { p: page, page_size: 100 },
      signal,
    })
    if (!response.data.success) throw new Error(response.data.message)
    const data = response.data.data as {
      items: Array<{ model_name: string; name_rule: number }>
      total: number
      page_size: number
    }
    for (const item of data.items) {
      if (item.name_rule === 0 && item.model_name) names.add(item.model_name)
    }
    if (data.items.length === 0 || page * data.page_size >= data.total) break
  }
  return [...names].sort()
}

export async function queueGet<T>(path: string, pool?: string): Promise<T> {
  const response = await api.get(`/api/priority-queue/${path}`, {
    params: pool ? { pool } : undefined,
  })
  if (!response.data.success) throw new Error(response.data.message)
  return response.data.data as T
}

export async function queuePost<T>(
  path: string,
  body: unknown,
  pool?: string
): Promise<T> {
  const response = await api.post(`/api/priority-queue/${path}`, body, {
    params: pool ? { pool } : undefined,
  })
  if (!response.data.success) throw new Error(response.data.message)
  return response.data.data as T
}

export async function queuePut<T>(
  path: string,
  body: unknown,
  pool?: string,
  config?: ApiRequestConfig
): Promise<T> {
  const requestConfig: ApiRequestConfig = {
    ...config,
    params: pool ? { pool } : undefined,
  }
  const response = await api.put(
    `/api/priority-queue/${path}`,
    body,
    requestConfig
  )
  if (!response.data.success) throw new Error(response.data.message)
  return response.data.data as T
}

export async function downloadQueueReport(
  id: number,
  format: 'json' | 'html',
  pool?: string
) {
  const response = await api.get(`/api/priority-queue/reports/${id}`, {
    params: { format, pool },
    responseType: 'blob',
  })
  const url = URL.createObjectURL(response.data)
  const anchor = document.createElement('a')
  anchor.href = url
  anchor.download = `new-api-queue-${id}.${format}`
  anchor.click()
  URL.revokeObjectURL(url)
}
