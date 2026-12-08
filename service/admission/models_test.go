package admission

import (
	"context"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func modelQueueFixture(t *testing.T, base *Scheduler, name string, revision int64, enabled bool) *Scheduler {
	t.Helper()
	cfg := base.cfg
	cfg.Pool, cfg.ModelName, cfg.ModelRevision, cfg.ModelEnabled = model.ModelQueuePool("test", name), name, revision, enabled
	return New(cfg, base.client)
}

func TestModelBusyProbeIsAtomicAndDoesNotJoinOrOvertakeWaiters(t *testing.T) {
	base, _ := queueFixture(t)
	s := modelQueueFixture(t, base, "busy-probe", 1, true)
	ctx := context.Background()
	active, err := s.Acquire(ctx, Request{ID: "active", TryOnly: true}, nil)
	require.NoError(t, err)
	defer active.Release()
	for _, waiting := range []bool{false, true} {
		if waiting {
			v, err := s.step(ctx, "enqueue", "older-waiter", s.policy, Request{Priority: 5})
			require.NoError(t, err)
			require.Zero(t, v[0])
			active.Release()
		}
		permit, err := s.Acquire(ctx, Request{ID: "probe", Priority: 95, TryOnly: true}, func(Progress) error {
			t.Error("a busy probe must not write SSE or commit the response")
			return nil
		})
		require.ErrorIs(t, err, ErrModelBusy)
		assert.Nil(t, permit)
		snapshot, err := s.Snapshot(ctx, true)
		require.NoError(t, err)
		if waiting {
			assert.Empty(t, snapshot.Running)
			require.Len(t, snapshot.Waiting, 1)
			assert.Equal(t, "older-waiter", snapshot.Waiting[0].ID)
		} else {
			assert.Len(t, snapshot.Running, 1)
			assert.Empty(t, snapshot.Waiting)
		}
	}
	_, err = s.step(ctx, "cancel", "older-waiter", "client_cancelled", Request{})
	require.NoError(t, err)
	permit, err := s.Acquire(ctx, Request{ID: "idle", TryOnly: true}, nil)
	require.NoError(t, err)
	permit.Release()
}

func TestHandoverTargetsDrainBeforeActivationAndDoNotTurnPolicyErrorsIntoBusy(t *testing.T) {
	base, _ := queueFixture(t)
	s := modelQueueFixture(t, base, "target-config", 1, true)
	ctx := context.Background()
	active, err := s.Acquire(ctx, Request{ID: "active"}, nil)
	require.NoError(t, err)
	defer active.Release()
	cfg := s.cfg
	cfg.ModelRevision = 2
	cfg.NextModel, cfg.NextSensitiveModel = "fallback-B", "internal-C"
	next := New(cfg, s.client)
	state, err := next.SyncModel(ctx)
	require.NoError(t, err)
	assert.True(t, state.ActivationPending)
	_, err = next.Acquire(ctx, Request{TryOnly: true}, nil)
	require.ErrorIs(t, err, ErrModelDraining)
	active.Release()
	state, err = next.SyncModel(ctx)
	require.NoError(t, err)
	assert.False(t, state.ActivationPending)
	assert.Equal(t, "fallback-B", next.HandoverTarget(false))
	assert.Equal(t, "internal-C", next.HandoverTarget(true))
	_, err = s.Acquire(ctx, Request{TryOnly: true}, nil)
	require.ErrorIs(t, err, ErrPolicyMismatch)
	disabled := modelQueueFixture(t, base, "disabled-probe", 1, false)
	permit, err := disabled.Acquire(ctx, Request{TryOnly: true}, nil)
	require.NoError(t, err)
	assert.True(t, permit.Bypass)
	assert.Empty(t, disabled.HandoverTarget(false))
	permit.Release()
}

func TestModelQueuesIsolateCapacityWaitingAndPolicy(t *testing.T) {
	base, _ := queueFixture(t)
	a, b := modelQueueFixture(t, base, "model-A", 1, true), modelQueueFixture(t, base, "model-B", 1, true)
	ctx := context.Background()
	for _, s := range []*Scheduler{a, b} {
		v, err := s.step(ctx, "enqueue", "running", s.policy, Request{Priority: 75})
		require.NoError(t, err)
		require.EqualValues(t, 1, v[0])
		v, err = s.step(ctx, "enqueue", "waiting", s.policy, Request{Priority: 55})
		require.NoError(t, err)
		require.Zero(t, v[0])
	}
	p := model.DefaultQueuePolicy()
	p.Revision = 2
	p.BusinessWeight = 10000
	p.LengthWeight = 0
	_, err := a.ActivatePolicy(ctx, p)
	require.NoError(t, err)
	sa, err := a.Snapshot(ctx, true)
	require.NoError(t, err)
	sb, err := b.Snapshot(ctx, true)
	require.NoError(t, err)
	assert.EqualValues(t, 2, sa.Policy.Revision)
	assert.EqualValues(t, 1, sb.Policy.Revision)
	_, err = a.step(ctx, "release", "running", "", Request{})
	require.NoError(t, err)
	v, err := b.step(ctx, "poll", "waiting", b.policy, Request{})
	require.NoError(t, err)
	assert.Zero(t, v[0])
	v, err = a.step(ctx, "poll", "waiting", a.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0])
}

func TestDisabledModelBypassesOrderingAndDrainsBeforeEnabling(t *testing.T) {
	base, _ := queueFixture(t)
	disabled := modelQueueFixture(t, base, "bypass", 0, false)
	ctx := context.Background()
	first, err := disabled.Acquire(ctx, Request{ID: "first"}, func(Progress) error { t.Error("bypass must not send queue feedback"); return nil })
	require.NoError(t, err)
	require.True(t, first.Bypass)
	defer first.Release()
	second, err := disabled.Acquire(ctx, Request{ID: "second"}, nil)
	require.NoError(t, err)
	defer second.Release()
	assert.Zero(t, disabled.client.XLen(ctx, disabled.cfg.prefix()+"events").Val())
	next := modelQueueFixture(t, base, "bypass", 1, true)
	state, err := next.SyncModel(ctx)
	require.NoError(t, err)
	assert.True(t, state.ActivationPending)
	_, err = next.Acquire(ctx, Request{ID: "new"}, nil)
	require.ErrorIs(t, err, ErrModelDraining)
	first.Release()
	second.Release()
	state, err = next.SyncModel(ctx)
	require.NoError(t, err)
	assert.False(t, state.ActivationPending)
	assert.EqualValues(t, 1, state.ActiveRevision)
	_, err = disabled.Acquire(ctx, Request{ID: "stale"}, nil)
	require.ErrorIs(t, err, ErrPolicyMismatch)
	permit, err := next.Acquire(ctx, Request{ID: "queued", Priority: 85}, nil)
	require.NoError(t, err)
	assert.False(t, permit.Bypass)
	permit.Release()
	stats, err := next.Stats(ctx, 1)
	require.NoError(t, err)
	assert.EqualValues(t, 1, stats.ServiceCount)
}

func TestModelCapacityChangeAndDisablePreserveWaitingAndExpiredPermits(t *testing.T) {
	base, server := queueFixture(t)
	old := modelQueueFixture(t, base, "drain", 1, true)
	ctx := context.Background()
	_, err := old.step(ctx, "enqueue", "running", old.policy, Request{Priority: 75})
	require.NoError(t, err)
	_, err = old.step(ctx, "enqueue", "waiting", old.policy, Request{Priority: 55})
	require.NoError(t, err)
	cfg := old.cfg
	cfg.ModelRevision = 2
	cfg.ModelEnabled = false
	cfg.MaxRunning = 5
	next := New(cfg, old.client)
	state, err := next.SyncModel(ctx)
	require.NoError(t, err)
	assert.True(t, state.ActivationPending)
	v, err := old.step(ctx, "enqueue", "blocked", old.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, -7, v[0])
	_, err = old.step(ctx, "release", "running", "", Request{})
	require.NoError(t, err)
	v, err = old.step(ctx, "poll", "waiting", old.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0])
	snap, err := next.Snapshot(ctx, true)
	require.NoError(t, err)
	require.NotNil(t, snap.ActiveConfig)
	assert.Equal(t, 1, snap.ActiveConfig.MaxRunning)
	server.SetTime(time.Date(2026, 11, 4, 0, 1, 0, 0, time.UTC))
	state, err = next.SyncModel(ctx)
	require.NoError(t, err)
	assert.True(t, state.ActivationPending, "expired permits must still occupy capacity")
	require.NoError(t, next.Reclaim(ctx, "waiting"))
	state, err = next.SyncModel(ctx)
	require.NoError(t, err)
	assert.False(t, state.ActivationPending)
	v, err = old.step(ctx, "enqueue", "stale", old.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, -4, v[0])
	v, err = next.step(ctx, "enqueue", "bypass", next.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 2, v[0])
	state, err = next.ModelStatus(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 2, state.DesiredRevision)
}
