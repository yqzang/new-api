package admission

import (
	"context"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDynamicScoreCompensationAndBucketBoundaries(t *testing.T) {
	p := model.DefaultQueuePolicy()
	for _, tc := range []struct {
		wait  int64
		score float64
	}{{0, 53}, {60000, 72}, {120000, 91}, {240000, 91}} {
		e := Evaluate(QueueEntry{Priority: 85, Characters: 131073, EnqueuedMS: 1000}, p, 1000+tc.wait)
		assert.InDelta(t, tc.score, e.Score, 0.000001)
		assert.InDelta(t, e.Score, e.BusinessContribution+e.LengthContribution, 0.000001)
	}
	for i, n := range p.CharLimits {
		assert.Equal(t, p.LengthScores[i], Evaluate(QueueEntry{Characters: n}, p, 0).InitialLengthScore)
		assert.Equal(t, p.LengthScores[i+1], Evaluate(QueueEntry{Characters: n + 1}, p, 0).InitialLengthScore)
	}
	// Equal score resolves by business score, then enqueue sequence.
	p.BusinessWeight, p.LengthWeight = 0, 10000
	ranked := RankEntries([]QueueEntry{{ID: "low", Priority: 5, Sequence: 1}, {ID: "later", Priority: 85, Sequence: 3}, {ID: "first", Priority: 85, Sequence: 2}}, p, 0)
	assert.Equal(t, []string{"first", "later", "low"}, []string{ranked[0].ID, ranked[1].ID, ranked[2].ID})
}

func TestPolicyActivationInitializesCompatibilityAndRejectsDifferentCapacity(t *testing.T) {
	s, _ := queueFixture(t)
	ctx := context.Background()
	_, err := s.ActivatePolicy(ctx, model.DefaultQueuePolicy())
	require.NoError(t, err)
	snapshot, err := s.Snapshot(ctx, true)
	require.NoError(t, err)
	assert.True(t, snapshot.Compatible, "fresh enabled pool must support administration before first traffic")
	cfg := s.cfg
	cfg.MaxRunning++
	_, err = New(cfg, s.client).ActivatePolicy(ctx, model.DefaultQueuePolicy())
	require.Error(t, err)
}

func TestHotPolicyChangesWaitingOrderAndPreservesRunningAdmission(t *testing.T) {
	s, server := queueFixture(t)
	ctx := context.Background()
	_, err := s.step(ctx, "enqueue", "running", s.policy, Request{Priority: 75, Characters: 1})
	require.NoError(t, err)
	for _, request := range []Request{{ID: "long", Priority: 95, Characters: 131073, TokenID: 1}, {ID: "short", Priority: 55, Characters: 1, TokenID: 2}} {
		_, err = s.step(ctx, "enqueue", request.ID, s.policy, request)
		require.NoError(t, err)
	}
	before, err := s.Snapshot(ctx, true)
	require.NoError(t, err)
	require.Len(t, before.Waiting, 2)
	assert.Equal(t, "short", before.Waiting[0].ID)
	keysBefore := server.Keys()
	_, err = s.Snapshot(ctx, true)
	require.NoError(t, err)
	assert.Equal(t, keysBefore, server.Keys())
	p := model.DefaultQueuePolicy()
	p.Revision, p.BusinessWeight, p.LengthWeight = 2, 10000, 0
	_, err = s.ActivatePolicy(ctx, p)
	require.NoError(t, err)
	after, err := s.Snapshot(ctx, true)
	require.NoError(t, err)
	assert.Equal(t, "long", after.Waiting[0].ID)
	assert.Equal(t, before.Waiting[1].EnqueuedMS, after.Waiting[0].EnqueuedMS)
	assert.Equal(t, before.Waiting[1].DeadlineMS, after.Waiting[0].DeadlineMS)
	require.Len(t, after.Running, 1)
	assert.Equal(t, before.Running[0].Score, after.Running[0].Score)
	assert.Equal(t, before.Running[0].PolicyRevision, after.Running[0].PolicyRevision)
	_, err = s.step(ctx, "release", "running", "", Request{})
	require.NoError(t, err)
	// Lua admits exactly the head predicted by the Go preview.
	v, err := s.step(ctx, "poll", "short", s.policy, Request{})
	require.NoError(t, err)
	assert.Zero(t, v[0])
	v, err = s.step(ctx, "poll", "long", s.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0])
}

func TestCalendarReportBoundaries(t *testing.T) {
	at := time.Date(2026, 12, 31, 18, 0, 0, 0, time.UTC) // Jan 1 Shanghai
	for _, tc := range []struct{ period, start, end string }{
		{"daily", "2027-01-01", "2027-01-02"},
		{"weekly", "2026-12-28", "2027-01-04"},
		{"monthly", "2027-01-01", "2027-02-01"},
	} {
		start, end, err := ReportWindow(tc.period, at)
		require.NoError(t, err)
		assert.Equal(t, tc.start, start.Format("2006-01-02"))
		assert.Equal(t, tc.end, end.Format("2006-01-02"))
	}
}
