export type QueuePolicy = {
  revision: number
  business_weight: number
  length_weight: number
  compensation_seconds: number
  char_limits: number[]
  length_scores: number[]
}

export type QueueEntry = {
  bypass?: boolean
  id: string
  position: number
  token: number
  priority: number
  characters: number
  wait_ms: number
  score: number
  business_contribution: number
  length_contribution: number
  aging_contribution: number
  lease_expired: boolean
}

export type QueueOverview = {
  enabled: boolean
  ready: boolean
  activation: ModelActivation
  compatible: boolean
  policy: QueuePolicy
  desired_policy: QueuePolicy
  config: QueueCapacity & {
    pool: string
    model_name?: string
    model_enabled?: boolean
  }
  waiting_count: number
  concurrency: number
  waiting: QueueEntry[]
  active_requests: QueueEntry[]
  telemetry: {
    data_status: string
    backlog: number
    oldest_lag_ms: number
    scheduler_dropped: number
    app_dropped: number
    app_pending: number
    unclean_sessions: number
    epoch_changes: number
    invalid_events: number
  }
}

export type PolicyChange = {
  policy: QueuePolicy
  expected_revision: number
  operation_id: string
  reason: string
  preview_id?: string
}

export type PolicyPreview = {
  preview_id: string
  before: QueueEntry[]
  after: QueueEntry[]
  total_waiting: number
  expires_in_seconds: number
}

export type QueueReport = {
  id: number
  period: string
  start_ms: number
  end_ms: number
  revision: number
  status: string
  generated_ms: number
}

export type QueueCapacity = {
  max_concurrency_characters?: number
  max_concurrency: number
  max_waiting: number
  max_waiting_per_key: number
  max_waiting_per_user: number
  max_wait_seconds: number
}

export type ModelActivation = {
  active_revision: number
  desired_revision: number
  activation_pending: boolean
}

export type ModelQueue = QueueCapacity &
  ModelActivation & {
    pool: string
    model_name: string
    revision: number
    enabled: boolean
    next_model: string
    next_sensitive_model: string
    activation_error: boolean
  }

export type QueueModels = {
  scope: 'global' | 'model'
  enabled: boolean
  global_pool: string
  defaults: QueueCapacity
  models: ModelQueue[]
}

export type PressurePolicy = {
  mode: 'off' | 'observe' | 'enforce'
  model_revision: number
  min_concurrency: number
  initial_concurrency: number
  min_samples: number
  capacity_429_min: number
  capacity_429_ratio: number
  cooldown_seconds: number
  health_recovery: number
  runtime_ttl_seconds: number
  slo_ms: number[]
  baseline_p95_ms: number[]
  handover_mode: 'legacy_busy' | 'pressure_slo'
  wait_slo_ms: number
  compatible_targets: string[]
}

export type PressureStratum = {
  channel_id: number
  length_bucket: number
  stream: boolean
  started: number
  completed: number
  success: number
  capacity_429: number
  upstream_5xx: number
  transport_timeout: number
  latency_p95_upper_ms: number | null
  content_p95_upper_ms: number | null
  latency_p99_upper_ms: number | null
  state: string
}

export type PressureWindow = {
  seconds: number
  gaps: number
  strata: PressureStratum[]
  success_completions_per_second: number
  completed_actual_output_tokens_per_second: number
}

export type PressureRuntime = {
  mode: string
  minimum: number
  cap: number
  state: string
  last_decision: string
  expires_ms: number
}

export type PressureSnapshot = {
  pool: string
  at_ms: number
  model_revision: number
  policy_revision: number
  policy: PressurePolicy
  runtime?: PressureRuntime
  static_cap: number
  effective_cap: number
  waiting: number
  concurrency: number
  oldest_wait_ms: number
  fresh: boolean
  state: string
  reason: string
  fast: PressureWindow
  slow: PressureWindow
}
