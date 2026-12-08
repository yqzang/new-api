package admission

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCharacterCapacitySharedReservationsRespectPriorityAndRelease(t *testing.T) {
	base, _ := queueFixture(t)
	cfg := base.cfg
	cfg.MaxRunning, cfg.MaxRunningCharacters = 3, 100
	s, other := New(cfg, base.client), New(cfg, base.client)
	ctx := context.Background()
	v, err := s.step(ctx, "enqueue", "active", s.policy, Request{Characters: 60})
	require.NoError(t, err)
	require.EqualValues(t, 1, v[0])
	// A higher-ranked large request reserves the next available character budget.
	v, err = other.step(ctx, "enqueue", "high", other.policy, Request{Priority: 95, Characters: 80})
	require.NoError(t, err)
	assert.Zero(t, v[0])
	v, err = s.step(ctx, "enqueue", "low", s.policy, Request{Priority: 5, Characters: 10})
	require.NoError(t, err)
	assert.Zero(t, v[0], "low priority must not continually backfill ahead of a large waiter")
	_, err = s.step(ctx, "release", "active", "", Request{})
	require.NoError(t, err)
	v, err = s.step(ctx, "poll", "low", s.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0], "both reservations fit after release")
	v, err = other.step(ctx, "poll", "high", other.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0])
	v, err = s.step(ctx, "enqueue", "extra", s.policy, Request{Characters: 20})
	require.NoError(t, err)
	assert.Zero(t, v[0], "shared nodes cannot overbook the remaining ten characters")
	_, err = other.step(ctx, "release", "high", "", Request{})
	require.NoError(t, err)
	v, err = s.step(ctx, "poll", "extra", s.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0])
}

func TestCharacterCapacityRejectsOversizeAndTriggersBusyHandover(t *testing.T) {
	base, _ := queueFixture(t)
	cfg := base.cfg
	cfg.MaxRunning, cfg.MaxRunningCharacters = 3, 100
	s := New(cfg, base.client)
	ctx := context.Background()
	permit, err := s.Acquire(ctx, Request{ID: "oversized", Characters: 101}, nil)
	require.ErrorIs(t, err, ErrContextCapacity)
	assert.Nil(t, permit)
	stats, err := s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Waiting)
	assert.Zero(t, stats.Running)
	active, err := s.Acquire(ctx, Request{ID: "active", Characters: 80}, nil)
	require.NoError(t, err)
	defer active.Release()
	_, err = s.Acquire(ctx, Request{ID: "handover", Characters: 30, TryOnly: true}, nil)
	require.ErrorIs(t, err, ErrModelBusy)
	stats, err = s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Waiting)
	assert.EqualValues(t, 1, stats.Running)
}

func TestCharacterCapacityExpiredPermitRequiresExplicitReclaim(t *testing.T) {
	base, server := queueFixture(t)
	cfg := base.cfg
	cfg.MaxRunning, cfg.MaxRunningCharacters = 3, 100
	s := New(cfg, base.client)
	ctx := context.Background()
	_, err := s.step(ctx, "enqueue", "stale", s.policy, Request{Characters: 100})
	require.NoError(t, err)
	server.SetTime(time.Date(2026, 11, 4, 0, 1, 0, 0, time.UTC))
	v, err := s.step(ctx, "enqueue", "waiting", s.policy, Request{Characters: 1})
	require.NoError(t, err)
	assert.Zero(t, v[0])
	require.NoError(t, s.Reclaim(ctx, "stale"))
	v, err = s.step(ctx, "poll", "waiting", s.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0])
}
