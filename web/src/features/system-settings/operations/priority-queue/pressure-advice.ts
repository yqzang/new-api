import type { PressureSnapshot } from './types'

export type PressureAdvice = {
  message: string
  action: 'observe' | 'enforce' | 'hold'
}

export function pressureAdvice(snapshot: PressureSnapshot): PressureAdvice {
  const thresholdsConfigured =
    snapshot.policy.slo_ms.some((value) => value > 0) &&
    snapshot.policy.baseline_p95_ms.some((value) => value > 0)

  if (!snapshot.fresh || snapshot.state === 'unknown') {
    return {
      message:
        'Pressure data is incomplete or stale. Keep automatic control paused and check telemetry health.',
      action: 'hold',
    }
  }
  if (!thresholdsConfigured) {
    return {
      message:
        'Set per-length SLO and healthy P95 baselines before using latency signals for automatic control.',
      action: 'observe',
    }
  }
  if (snapshot.state === 'overloaded') {
    return snapshot.policy.mode === 'enforce'
      ? {
          message:
            'Capacity pressure is confirmed. Automatic mode is active; review the cap and decision history.',
          action: 'hold',
        }
      : {
          message:
            'Capacity pressure is confirmed. Review the evidence, then switch to enforce to let the controller reduce concurrency.',
          action: 'enforce',
        }
  }
  if (snapshot.state === 'strained') {
    return {
      message:
        'Signals are degraded or disagree by channel. Inspect channel-level errors and keep the cap unchanged until evidence is clear.',
      action: 'hold',
    }
  }
  return snapshot.policy.mode === 'enforce'
    ? {
        message:
          'Signals are healthy. The controller may raise concurrency gradually while demand and fresh evidence remain.',
        action: 'hold',
      }
    : {
        message:
          'Signals are currently healthy. Continue observing, or enable enforce after reviewing thresholds and the minimum cap.',
        action: 'enforce',
      }
}
