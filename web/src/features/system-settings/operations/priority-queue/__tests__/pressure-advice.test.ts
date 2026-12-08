import assert from 'node:assert/strict'
import { test } from 'node:test'

import { pressureAdvice } from '../pressure-advice'
import type { PressureSnapshot } from '../types'

function snapshot(overrides: Partial<PressureSnapshot> = {}): PressureSnapshot {
  return {
    pool: 'model-pool',
    at_ms: 1,
    model_revision: 2,
    policy_revision: 1,
    policy: {
      mode: 'observe',
      model_revision: 2,
      min_concurrency: 2,
      initial_concurrency: 10,
      min_samples: 50,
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
    static_cap: 10,
    effective_cap: 10,
    waiting: 0,
    concurrency: 0,
    oldest_wait_ms: 0,
    fresh: true,
    state: 'healthy',
    reason: '',
    fast: {
      seconds: 60,
      gaps: 0,
      strata: [],
      success_completions_per_second: 0,
      completed_actual_output_tokens_per_second: 0,
    },
    slow: {
      seconds: 300,
      gaps: 0,
      strata: [],
      success_completions_per_second: 0,
      completed_actual_output_tokens_per_second: 0,
    },
    ...overrides,
  }
}

test('stale pressure data recommends holding automatic control', () => {
  assert.equal(pressureAdvice(snapshot({ fresh: false })).action, 'hold')
})

test('overload in observe mode recommends enforce after evidence review', () => {
  assert.equal(
    pressureAdvice(snapshot({ state: 'overloaded' })).action,
    'enforce'
  )
})

test('missing latency thresholds recommends calibration before enforcement', () => {
  const value = snapshot({
    policy: {
      ...snapshot().policy,
      slo_ms: Array(10).fill(0),
      baseline_p95_ms: Array(10).fill(0),
    },
  })
  assert.equal(pressureAdvice(value).action, 'observe')
})
