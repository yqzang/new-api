package admission

import (
	"context"
	"time"

	"github.com/QuantumNous/new-api/common"
	"testing"

	"github.com/QuantumNous/new-api/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPressureQuantileRequiresEnoughSamplesAndUsesBucketUpperBound(t *testing.T) {
	histogram := make([]int64, 16)
	histogram[1] = 48
	histogram[2] = 2
	assert.Nil(t, pressureQuantile(histogram, 95, 51))
	value := pressureQuantile(histogram, 95, 50)
	require.NotNil(t, value)
	assert.EqualValues(t, 250, *value)
}

func TestEvaluatePressureConsumesClosedBucketEvenWhenRollingCountFalls(t *testing.T) {
	p := model.DefaultPressurePolicy(3, 10)
	p.Mode = "enforce"
	runtime := PressureRuntime{Revision: 1, Epoch: "epoch", ModelRevision: 3, Mode: "enforce", Minimum: 1, Cap: 8, ExpiresMS: 300000, LastChangeMS: 0, Evidence: 60, EvidenceAtMS: 100000, State: "overloaded"}
	snapshot := PressureSnapshot{AtMS: 200000, Evidence: 10, EvidenceAtMS: 150000, Fresh: true, State: "overloaded", Reason: "capacity evidence"}
	first := EvaluatePressure(runtime, snapshot, p)
	assert.EqualValues(t, 10, first.Evidence)
	assert.EqualValues(t, 150000, first.EvidenceAtMS)
	assert.Equal(t, 1, first.UnhealthyWindows)
	assert.Equal(t, "hold", first.Kind)
	assert.Equal(t, 8, first.Cap)
}

func TestPressureContinuousOverloadPersistsEvidenceAndShrinksEachMinute(t *testing.T) {
	base, server := queueFixture(t)
	cfg := base.cfg
	cfg.MaxRunning = 10
	cfg.ModelName, cfg.ModelRevision, cfg.ModelEnabled = "adaptive-test", 3, true
	s := New(cfg, base.client)
	ctx := context.Background()
	_, err := s.SyncModel(ctx)
	require.NoError(t, err)
	p := model.DefaultPressurePolicy(3, 10)
	p.Mode = "enforce"
	start := time.Date(2026, 11, 4, 0, 0, 0, 0, time.UTC).UnixMilli()
	// Represent a controller that previously grew to ten slots. Every command
	// below uses the real fenced Lua persistence path and an isolated Redis.
	runtime := PressureRuntime{Revision: 1, Epoch: "epoch", ModelRevision: 3, Mode: "enforce", Guard: true, Minimum: 2, Cap: 10, ExpiresMS: start + 30000, LastChangeMS: start - 60000}
	raw, err := common.Marshal(runtime)
	require.NoError(t, err)
	// ttl_ms is internal to the Redis protocol, not part of the status DTO.
	var persisted map[string]any
	require.NoError(t, common.Unmarshal(raw, &persisted))
	persisted["ttl_ms"] = 30000
	raw, err = common.Marshal(persisted)
	require.NoError(t, err)
	require.NoError(t, s.client.Set(ctx, s.cfg.prefix()+"pressure_control", raw, 0).Err())

	for elapsed := int64(0); elapsed <= 120000; elapsed += 5000 {
		now := start + elapsed
		server.SetTime(time.UnixMilli(now))
		state, err := s.pressureCommand(ctx, "lease", 1, "epoch", pressureOwner)
		require.NoError(t, err)
		require.NotNil(t, state)
		evidenceAt := now/10000*10000 - 10000
		snapshot := PressureSnapshot{AtMS: now, Evidence: 100, EvidenceAtMS: evidenceAt, Fresh: true, State: "overloaded", StaticCap: 10}
		action := EvaluatePressure(*state, snapshot, p)
		command := "checkpoint"
		if elapsed == 60000 || elapsed == 120000 {
			assert.Equal(t, "decrease", action.Kind)
			command = "apply"
		} else {
			assert.Equal(t, "hold", action.Kind, "elapsed=%d", elapsed)
		}
		raw, err = common.Marshal(action)
		require.NoError(t, err)
		next, err := s.pressureCommand(ctx, command, 1, "epoch", string(raw))
		require.NoError(t, err)
		require.NotNil(t, next)
		assert.Equal(t, evidenceAt, next.EvidenceAtMS, "a repeated bucket must retain its watermark")
		assert.Equal(t, action.OverloadEvidenceMS, next.OverloadEvidenceMS)
		assert.Equal(t, 1, next.UnhealthyWindows, "only disjoint windows confirm overload")
		expected := 10
		if elapsed >= 120000 {
			expected = 6
		} else if elapsed >= 60000 {
			expected = 8
		}
		assert.Equal(t, expected, next.Cap)
	}
	// Lost sampling must not keep refreshing a previously high cap forever.
	for _, elapsed := range []int64{125000, 155000} {
		server.SetTime(time.UnixMilli(start + elapsed))
		state, err := s.pressureCommand(ctx, "lease", 1, "epoch", pressureOwner)
		require.NoError(t, err)
		a := EvaluatePressure(*state, PressureSnapshot{AtMS: start + elapsed, State: "unknown"}, p)
		raw, err := common.Marshal(a)
		require.NoError(t, err)
		command := "checkpoint"
		if elapsed == 155000 {
			command = "apply"
			assert.Equal(t, 2, a.Cap, "sampling loss must eventually fall back")
		} else {
			assert.Equal(t, 6, a.Cap, "brief sampling loss holds the last cap")
		}
		next, err := s.pressureCommand(ctx, command, 1, "epoch", string(raw))
		require.NoError(t, err)
		assert.Equal(t, state.ExpiresMS, next.ExpiresMS, "missing telemetry must not renew runtime TTL")
	}
}

func TestEvaluatePressureNeverRaisesAboveStaticOrBeyondFallback(t *testing.T) {
	p := model.DefaultPressurePolicy(3, 10)
	p.Mode = "enforce"
	p.HealthySeconds = 60
	p.SLOMS[0] = 1000
	runtime := PressureRuntime{Revision: 1, Epoch: "epoch", ModelRevision: 3, Mode: "enforce", Minimum: 3, Cap: 3, ExpiresMS: 300000, LastChangeMS: 0, EvidenceAtMS: 100000, HealthySinceMS: 100000}
	latency := int64(100)
	snapshot := PressureSnapshot{AtMS: 200000, Evidence: 5, EvidenceAtMS: 160000, Fresh: true, State: "healthy", StaticCap: 10, Waiting: 1, Fast: PressureWindow{Strata: []PressureStratum{{Bucket: 0, LatencyP95: &latency}}}, Slow: PressureWindow{Strata: []PressureStratum{{State: "healthy"}}}}
	action := EvaluatePressure(runtime, snapshot, p)
	assert.Equal(t, "increase", action.Kind)
	assert.Equal(t, 4, action.Cap)
	assert.GreaterOrEqual(t, action.Cap, runtime.Minimum)
	assert.LessOrEqual(t, action.Cap, snapshot.StaticCap)
}

func TestEvaluatePressureExpiredRuntimeFallsBackWithoutRaisingCapacity(t *testing.T) {
	p := model.DefaultPressurePolicy(3, 10)
	p.Mode = "enforce"
	runtime := PressureRuntime{Revision: 1, Epoch: "epoch", ModelRevision: 3, Mode: "enforce", Minimum: 2, Cap: 8, ExpiresMS: 199999}
	snapshot := PressureSnapshot{AtMS: 200000, State: "healthy", StaticCap: 10}

	action := EvaluatePressure(runtime, snapshot, p)

	assert.Equal(t, 2, action.Cap)
	assert.Equal(t, "hold", action.Kind)
}

func TestClassifyPressureTreatsStaleTelemetryAsUnknown(t *testing.T) {
	p := model.DefaultPressurePolicy(3, 10)
	snapshot := PressureSnapshot{Fresh: false, Fast: PressureWindow{Strata: []PressureStratum{{State: "healthy"}}}}
	state, _, _ := classifyPressure(&snapshot, p)
	assert.Equal(t, "unknown", state)
}

func TestEvaluatePressureSafetyRules(t *testing.T) {
	latency := int64(500)
	p := model.DefaultPressurePolicy(3, 10)
	p.Mode, p.SLOMS[0] = "enforce", 1000
	base := PressureRuntime{Cap: 8, Minimum: 2, ExpiresMS: 300000, EvidenceAtMS: 150000, OverloadEvidenceMS: 100000, UnhealthyWindows: 1, HealthySinceMS: 100000}
	healthy := PressureSnapshot{AtMS: 200000, EvidenceAtMS: 190000, Fresh: true, State: "healthy", StaticCap: 10, Waiting: 1, Fast: PressureWindow{Strata: []PressureStratum{{Bucket: 0, LatencyP95: &latency}}}, Slow: PressureWindow{Strata: []PressureStratum{{State: "healthy"}}}}
	for _, name := range []string{"healthy growth", "static ceiling", "no demand", "slow degraded", "no headroom", "no fast samples", "stale telemetry", "evidence gap", "no new evidence", "runtime expired", "override active", "override expired", "observe", "cooldown", "minimum"} {
		t.Run(name, func(t *testing.T) {
			runtime, snapshot, policy := base, healthy, p
			wantCap, wantKind := 8, "hold"
			reset := false
			switch name {
			case "healthy growth":
				wantCap, wantKind = 9, "increase"
			case "static ceiling":
				snapshot.StaticCap = 8
			case "no demand":
				snapshot.Waiting = 0
			case "slow degraded":
				snapshot.Slow.Strata = []PressureStratum{{State: "strained"}}
				reset = true
			case "no headroom":
				v := int64(900)
				snapshot.Fast.Strata = []PressureStratum{{Bucket: 0, LatencyP95: &v}}
				reset = true
			case "no fast samples":
				snapshot.Fast.Strata = nil
				reset = true
			case "stale telemetry":
				snapshot.Fresh = false
				reset = true
			case "evidence gap":
				runtime.EvidenceAtMS = 100000
				reset = true
			case "no new evidence":
				snapshot.EvidenceAtMS = runtime.EvidenceAtMS
			case "runtime expired":
				runtime.ExpiresMS = snapshot.AtMS
				wantCap, reset = 2, true
			case "override active":
				runtime.OverrideUntilMS = snapshot.AtMS + 1000
				reset = true
			case "override expired":
				runtime.OverrideUntilMS = snapshot.AtMS
				wantCap, reset = 2, true
			case "observe":
				policy.Mode, wantKind = "observe", "observe"
			case "cooldown":
				runtime.LastChangeMS = 190000
			case "minimum":
				runtime.Cap, wantCap = 2, 2
				snapshot.State = "overloaded"
			}
			a := EvaluatePressure(runtime, snapshot, policy)
			assert.Equal(t, wantCap, a.Cap)
			assert.Equal(t, wantKind, a.Kind)
			assert.GreaterOrEqual(t, a.EvidenceAtMS, runtime.EvidenceAtMS)
			if reset {
				assert.Zero(t, a.HealthySinceMS)
			}
		})
	}
}

func TestPressureRenewsExpiredRuntimeUnderActiveOverride(t *testing.T) {
	s, server := queueFixture(t)
	cfg := s.cfg
	cfg.MaxRunning, cfg.ModelName, cfg.ModelRevision, cfg.ModelEnabled = 10, "override-test", 3, true
	s = New(cfg, s.client)
	ctx := context.Background()
	_, err := s.SyncModel(ctx)
	require.NoError(t, err)
	p := model.DefaultPressurePolicy(3, 10)
	p.Mode = "observe"
	raw, err := common.Marshal(p)
	require.NoError(t, err)
	row := model.PriorityQueuePressurePolicy{Revision: 1, Epoch: "epoch", Config: string(raw), Guard: true, FallbackRunning: 1}
	raw, err = common.Marshal(row)
	require.NoError(t, err)
	_, err = s.pressureCommand(ctx, "configure", string(raw), "policy")
	require.NoError(t, err)
	writer, err := s.pressureCommand(ctx, "manual_lease", 1, "epoch", "admin")
	require.NoError(t, err)
	override := pressureAction{ID: "override", Previous: writer.LastDecision, Owner: writer.Owner, Fence: writer.Fence,
		Kind: "override", State: "paused", Cap: 8, DurationSeconds: 120}
	raw, err = common.Marshal(override)
	require.NoError(t, err)
	active, err := s.pressureCommand(ctx, "apply", 1, "epoch", string(raw))
	require.NoError(t, err)

	now := active.ExpiresMS + 1
	server.SetTime(time.UnixMilli(now))
	for _, id := range []string{"one", "two"} {
		result, err := s.step(ctx, "enqueue", id, s.policy, Request{})
		require.NoError(t, err)
		assert.EqualValues(t, map[string]int{"one": 1, "two": 0}[id], result[0])
	}
	writer, err = s.pressureCommand(ctx, "lease", 1, "epoch", pressureOwner)
	require.NoError(t, err)
	action := EvaluatePressure(*writer, PressureSnapshot{AtMS: now, State: "unknown"}, p)
	require.Equal(t, 8, action.Cap)
	require.Equal(t, "observe", action.Kind)
	stale := action
	stale.Owner, stale.Fence = override.Owner, override.Fence
	require.ErrorContains(t, s.checkpointPressure(ctx, row, *writer, stale), "stale pressure writer")
	require.NoError(t, s.checkpointPressure(ctx, row, *writer, action))
	renewed, err := s.pressureCommand(ctx, "read")
	require.NoError(t, err)
	assert.Greater(t, renewed.ExpiresMS, now)
	assert.Equal(t, active.OverrideUntilMS, renewed.OverrideUntilMS)
	assert.Equal(t, active.LastDecision, renewed.LastDecision)
	assert.Equal(t, active.LastChangeMS, renewed.LastChangeMS)
	result, err := s.step(ctx, "poll", "two", s.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, result[0])

	server.SetTime(time.UnixMilli(active.OverrideUntilMS - 1))
	writer, err = s.pressureCommand(ctx, "lease", 1, "epoch", pressureOwner)
	require.NoError(t, err)
	action = EvaluatePressure(*writer, PressureSnapshot{AtMS: active.OverrideUntilMS - 1}, p)
	server.SetTime(time.UnixMilli(active.OverrideUntilMS))
	require.ErrorContains(t, s.checkpointPressure(ctx, row, *writer, action), "manual override expired")
	next := EvaluatePressure(*writer, PressureSnapshot{AtMS: active.OverrideUntilMS, Fresh: true}, p)
	require.Equal(t, 1, next.Cap)
}

func TestPressureExpiredOverrideClearsAndAllowsFreshRecovery(t *testing.T) {
	base, server := queueFixture(t)
	cfg := base.cfg
	cfg.MaxRunning, cfg.ModelName, cfg.ModelRevision, cfg.ModelEnabled = 10, "override-test", 3, true
	s := New(cfg, base.client)
	ctx := context.Background()
	_, err := s.SyncModel(ctx)
	require.NoError(t, err)
	p := model.DefaultPressurePolicy(3, 10)
	p.Mode, p.SLOMS[0] = "enforce", 1000
	raw, err := common.Marshal(p)
	require.NoError(t, err)
	row := model.PriorityQueuePressurePolicy{Revision: 1, Epoch: "epoch", Config: string(raw), Guard: true, FallbackRunning: 2}
	raw, err = common.Marshal(row)
	require.NoError(t, err)
	state, err := s.pressureCommand(ctx, "configure", string(raw), "policy")
	require.NoError(t, err)
	require.NotNil(t, state)
	start := state.LastChangeMS
	state, err = s.pressureCommand(ctx, "manual_lease", 1, "epoch", "admin")
	require.NoError(t, err)
	a := pressureAction{ID: "override", Previous: state.LastDecision, Owner: "admin", Fence: state.Fence, Kind: "override", State: "paused", Cap: 8, DurationSeconds: 15}
	raw, err = common.Marshal(a)
	require.NoError(t, err)
	_, err = s.pressureCommand(ctx, "apply", 1, "epoch", string(raw))
	require.NoError(t, err)
	latency := int64(500)
	for elapsed := int64(15000); elapsed <= 80000; elapsed += 5000 {
		now := start + elapsed
		server.SetTime(time.UnixMilli(now))
		state, err = s.pressureCommand(ctx, "lease", 1, "epoch", pressureOwner)
		require.NoError(t, err)
		snapshot := PressureSnapshot{AtMS: now, EvidenceAtMS: now/10000*10000 - 10000, Fresh: true, State: "healthy", StaticCap: 10, Waiting: 1, Fast: PressureWindow{Strata: []PressureStratum{{Bucket: 0, LatencyP95: &latency}}}, Slow: PressureWindow{Strata: []PressureStratum{{State: "healthy"}}}}
		a = EvaluatePressure(*state, snapshot, p)
		raw, err = common.Marshal(a)
		require.NoError(t, err)
		state, err = s.pressureCommand(ctx, "apply", 1, "epoch", string(raw))
		require.NoError(t, err)
		assert.Zero(t, state.OverrideUntilMS, "expired override must not pin every future tick to fallback")
		if elapsed == 80000 {
			assert.Equal(t, 3, state.Cap)
			assert.Equal(t, "increase", a.Kind)
		} else {
			assert.Equal(t, 2, state.Cap)
		}
	}
}

func TestPressureOverloadConfirmationResetsOnInterruptedHealth(t *testing.T) {
	p := model.DefaultPressurePolicy(3, 10)
	p.Mode = "enforce"
	for _, status := range []string{"unknown", "strained", "healthy"} {
		t.Run(status, func(t *testing.T) {
			runtime := PressureRuntime{Cap: 10, Minimum: 2, ExpiresMS: 300000, EvidenceAtMS: 150000, OverloadEvidenceMS: 100000, UnhealthyWindows: 1}
			a := EvaluatePressure(runtime, PressureSnapshot{AtMS: 170000, EvidenceAtMS: 160000, Fresh: true, State: status}, p)
			assert.Zero(t, a.OverloadEvidenceMS)
			assert.Zero(t, a.UnhealthyWindows)
			runtime.EvidenceAtMS, runtime.OverloadEvidenceMS, runtime.UnhealthyWindows = a.EvidenceAtMS, a.OverloadEvidenceMS, a.UnhealthyWindows
			a = EvaluatePressure(runtime, PressureSnapshot{AtMS: 180000, EvidenceAtMS: 170000, Fresh: true, State: "overloaded"}, p)
			assert.Equal(t, "hold", a.Kind, "interrupted pressure requires a new confirmation window")
			assert.Equal(t, 1, a.UnhealthyWindows)
		})
	}
	// Even independent overloaded windows must respect the last actual change.
	runtime := PressureRuntime{Cap: 10, Minimum: 2, ExpiresMS: 300000, LastChangeMS: 140000, EvidenceAtMS: 150000, OverloadEvidenceMS: 100000, UnhealthyWindows: 1}
	a := EvaluatePressure(runtime, PressureSnapshot{AtMS: 170000, EvidenceAtMS: 160000, Fresh: true, State: "overloaded"}, p)
	assert.Equal(t, "hold", a.Kind)
	assert.Equal(t, 10, a.Cap)
	p.Mode = "observe"
	runtime = PressureRuntime{Cap: 10, Minimum: 2, ExpiresMS: 300000, EvidenceAtMS: 150000, OverloadEvidenceMS: 100000, UnhealthyWindows: 1}
	a = EvaluatePressure(runtime, PressureSnapshot{AtMS: 170000, EvidenceAtMS: 160000, Fresh: true, State: "overloaded"}, p)
	assert.Equal(t, "observe", a.Kind)
	assert.Equal(t, 10, a.Cap)
}

func TestPressureConfirmsAcrossRunningCountDipsWithPersistentBacklog(t *testing.T) {
	p := model.DefaultPressurePolicy(3, 12)
	p.Mode, p.BaselineP95MS[0], p.SLOMS[0] = "enforce", 1000, 1500
	latency := int64(2500)
	runtime := PressureRuntime{Cap: 12, Minimum: 2, ExpiresMS: 300000}
	s := PressureSnapshot{Fresh: true, EffectiveCap: 12, Waiting: 128, OldestInflightMS: 2000,
		Fast: PressureWindow{Strata: []PressureStratum{{Bucket: 0, State: "strained", LatencyP95: &latency}}}}
	for elapsed := int64(0); elapsed <= 70000; elapsed += 5000 {
		s.AtMS, s.EvidenceAtMS = 110000+elapsed, 100000+elapsed/10000*10000
		s.Running = 11
		if elapsed == 0 || elapsed == 30000 || elapsed == 70000 {
			s.Running = 12
		}
		s.State, s.Reason, s.BelowCapWithBacklog = classifyPressure(&s, p)
		a := EvaluatePressure(runtime, s, p)
		if elapsed < 70000 {
			assert.Equal(t, "hold", a.Kind, "elapsed %d", elapsed)
			assert.Equal(t, 1, a.UnhealthyWindows, "elapsed %d", elapsed)
		} else {
			assert.Equal(t, "decrease", a.Kind)
			assert.Equal(t, 9, a.Cap)
		}
		runtime.EvidenceAtMS, runtime.OverloadEvidenceMS, runtime.UnhealthyWindows = a.EvidenceAtMS, a.OverloadEvidenceMS, a.UnhealthyWindows
	}
}

func TestPressureDiscardsConfirmationWithoutCurrentEvidence(t *testing.T) {
	p := model.DefaultPressurePolicy(3, 12)
	p.Mode, p.BaselineP95MS[0], p.SLOMS[0] = "enforce", 1000, 1500
	latency := int64(2500)
	for _, name := range []string{"backlog drained", "no running requests", "inflight within SLO", "latency back to baseline", "sparse stratum", "healthy channel", "stale telemetry", "evidence expired"} {
		t.Run(name, func(t *testing.T) {
			runtime := PressureRuntime{Cap: 12, Minimum: 2, ExpiresMS: 300000, EvidenceAtMS: 150000,
				OverloadEvidenceMS: 100000, UnhealthyWindows: 1}
			s := PressureSnapshot{AtMS: 170000, EvidenceAtMS: 160000, Fresh: true, EffectiveCap: 12,
				Running: 11, Waiting: 128, OldestInflightMS: 2000,
				Fast: PressureWindow{Strata: []PressureStratum{{Bucket: 0, State: "strained", LatencyP95: &latency}}}}
			switch name {
			case "backlog drained":
				s.Waiting = 0
			case "no running requests":
				s.Running = 0
			case "inflight within SLO":
				s.OldestInflightMS = 1400
			case "latency back to baseline":
				s.Fast.Strata[0].LatencyP95 = &p.BaselineP95MS[0]
			case "sparse stratum":
				s.Fast.Strata = append(s.Fast.Strata, PressureStratum{Channel: 0})
			case "healthy channel":
				s.Fast.Strata = append(s.Fast.Strata, PressureStratum{Channel: 1, State: "healthy"})
			case "stale telemetry":
				s.Fresh = false
			case "evidence expired":
				runtime.EvidenceAtMS, s.EvidenceAtMS, s.AtMS = 210000, 220000, 230000
			}
			s.State, s.Reason, s.BelowCapWithBacklog = classifyPressure(&s, p)
			a := EvaluatePressure(runtime, s, p)
			assert.Equal(t, "hold", a.Kind)
			assert.Zero(t, a.UnhealthyWindows)
			assert.Zero(t, a.OverloadEvidenceMS)
		})
	}
}
