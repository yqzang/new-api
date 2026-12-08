import assert from 'node:assert/strict'
import { test } from 'node:test'

import { queueModelSchema, queuePolicySchema } from '../lib/schema'

const policy = {
  business: 60,
  length: 40,
  seconds: 120,
  scores: [95, 85, 75, 65, 55, 45, 35, 25, 15, 5],
  reason: 'Approved enterprise policy',
}

test('accepts the enterprise policy and trims its audit reason', () => {
  assert.equal(
    queuePolicySchema.parse({ ...policy, reason: '  approved  ' }).reason,
    'approved'
  )
})

test('rejects invalid totals, compensation, bucket scores and missing audit reasons', () => {
  for (const change of [
    { length: 41 },
    { business: -1, length: 101 },
    { seconds: 0 },
    { seconds: 86401 },
    { seconds: 1.5 },
    { scores: [95] },
    { scores: [95, 96, 75, 65, 55, 45, 35, 25, 15, 5] },
    { reason: ' ' },
    { reason: 'a'.repeat(501) },
  ]) {
    assert.equal(
      queuePolicySchema.safeParse({ ...policy, ...change }).success,
      false
    )
  }
})

test('accepts fractional percentages without rounding away an invalid total', () => {
  assert.equal(
    queuePolicySchema.safeParse({ ...policy, business: 60.25, length: 39.75 })
      .success,
    true
  )
  assert.equal(
    queuePolicySchema.safeParse({ ...policy, business: 60.251, length: 39.749 })
      .success,
    false
  )
})

const modelQueue = {
  model_name: 'backend-model',
  next_model: '',
  next_sensitive_model: '',
  enabled: false,
  max_concurrency: 2,
  max_concurrency_characters: 0,
  max_waiting: 100,
  max_waiting_per_key: 10,
  max_waiting_per_user: 20,
  max_wait_seconds: 300,
  reason: 'Capacity allocation',
}

test('model queue accepts an exact case-sensitive name and explicit disabled state', () => {
  const parsed = queueModelSchema.parse({
    ...modelQueue,
    model_name: 'Backend-Model',
  })
  assert.equal(parsed.model_name, 'Backend-Model')
  assert.equal(parsed.enabled, false)
})

test('model queue rejects invalid names, UTF-8 byte lengths and capacity boundaries', () => {
  for (const change of [
    { model_name: '' },
    { model_name: ' model' },
    { model_name: 'model\nname' },
    { model_name: '模'.repeat(43) },
    { next_model: ' target' },
    { next_model: 'model\u0000name' },
    { next_sensitive_model: '模'.repeat(43) },
    { next_sensitive_model: 'internal\nmodel' },
    { max_concurrency: 0 },
    { max_concurrency_characters: -1 },
    { max_concurrency_characters: 2147483648 },
    { max_concurrency_characters: 1.5 },
    { max_waiting: 10001 },
    { max_waiting_per_key: 1.5 },
    { max_waiting_per_user: -1 },
    { max_wait_seconds: 86401 },
    { reason: ' ' },
    { reason: '理'.repeat(167) },
  ]) {
    assert.equal(
      queueModelSchema.safeParse({ ...modelQueue, ...change }).success,
      false
    )
  }
})

test('handover targets accept empty defaults and exact UTF-8 gateway names', () => {
  const parsed = queueModelSchema.parse({
    ...modelQueue,
    next_model: 'gateway/Model-B',
    next_sensitive_model: '模'.repeat(42),
  })
  assert.equal(parsed.next_model, 'gateway/Model-B')
  assert.equal(parsed.next_sensitive_model, '模'.repeat(42))
  assert.equal(queueModelSchema.safeParse(modelQueue).success, true)
})
