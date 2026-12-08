package model

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func queuePersistenceFixture(t *testing.T) string {
	t.Helper()
	require.NoError(t, DB.AutoMigrate(&PriorityQueuePolicy{}, &PriorityQueuePolicyOperation{}, &PriorityQueueEvent{}, &PriorityQueueRequest{}, &PriorityQueueRollup{}, &PriorityQueueReport{}))
	pool := t.Name()
	for _, row := range []any{&PriorityQueuePolicy{}, &PriorityQueuePolicyOperation{}, &PriorityQueueEvent{}, &PriorityQueueRequest{}, &PriorityQueueRollup{}, &PriorityQueueReport{}} {
		t.Cleanup(func() { require.NoError(t, DB.Where("pool = ?", pool).Delete(row).Error) })
	}
	return pool
}

func TestQueuePolicyPublishCASAndIdempotentRetry(t *testing.T) {
	pool := queuePersistenceFixture(t)
	p, err := EnsureQueuePolicy(pool)
	require.NoError(t, err)
	p.BusinessWeight, p.LengthWeight = 7000, 3000
	next, err := PublishQueuePolicy(pool, "operation-one", "proposal-one", "approved adjustment", 1, 1, p)
	require.NoError(t, err)
	assert.EqualValues(t, 2, next.Revision)
	retry, err := PublishQueuePolicy(pool, "operation-one", "proposal-one", "approved adjustment", 1, 1, p)
	require.NoError(t, err)
	assert.Equal(t, next, retry)
	_, err = PublishQueuePolicy(pool, "operation-one", "changed-proposal", "approved adjustment", 1, 1, p)
	require.Error(t, err)
	_, err = PublishQueuePolicy(pool, "operation-two", "proposal-two", "stale update", 1, 1, p)
	require.ErrorIs(t, err, ErrQueueRevisionConflict)
}

func TestQueueEventsDeduplicateAndPreserveReleasedPermitOnDelayedAdmission(t *testing.T) {
	pool := queuePersistenceFixture(t)
	id := "released-before-admitted"
	events := []QueueEventEnvelope{
		{EventID: pool + "-release", Type: "permit_released", ID: id, AtMS: 5000},
		{EventID: pool + "-failure", Type: "queue_local_failure", ID: id, AtMS: 4000, Outcome: "scheduler_error"},
		{EventID: pool + "-admit", Type: "queue_admitted", ID: id, AtMS: 3000, EnqueuedMS: 1000, GrantedMS: 3000, WaitMS: 2000, Priority: 85, PolicyRevision: 1},
	}
	for _, e := range events {
		require.NoError(t, PersistQueueEvent(pool, e))
		require.NoError(t, PersistQueueEvent(pool, e))
	}
	var fact PriorityQueueRequest
	require.NoError(t, DB.First(&fact, "id = ?", id).Error)
	assert.Equal(t, "admitted", fact.QueueOutcome)
	assert.Equal(t, "admitted", fact.SchedulerOutcome)
	assert.Equal(t, "permit_released", fact.PermitStatus)
	assert.EqualValues(t, 5000, fact.ReleasedMS)
	var rolls []PriorityQueueRollup
	require.NoError(t, DB.Where("pool = ?", pool).Find(&rolls).Error)
	require.Len(t, rolls, 1)
	assert.EqualValues(t, 1, rolls[0].Count)
	assert.EqualValues(t, 2000, rolls[0].WaitMS)
}

func TestQueueFirstSchedulerTerminalKeepsFactsAndRollupsConsistent(t *testing.T) {
	pool := queuePersistenceFixture(t)
	id := "conflicting-scheduler-events"
	require.NoError(t, PersistQueueEvent(pool, QueueEventEnvelope{EventID: pool + "-reject", Type: "queue_rejected", ID: id, AtMS: 1000, Outcome: "queue_full"}))
	require.NoError(t, PersistQueueEvent(pool, QueueEventEnvelope{EventID: pool + "-admit", Type: "queue_admitted", ID: id, AtMS: 2000, GrantedMS: 2000, Outcome: "admitted"}))
	var fact PriorityQueueRequest
	require.NoError(t, DB.First(&fact, "id = ?", id).Error)
	assert.Equal(t, "queue_full", fact.QueueOutcome)
	assert.Equal(t, fact.SchedulerOutcome, fact.QueueOutcome)
	assert.Zero(t, fact.AdmittedMS)
	var rolls []PriorityQueueRollup
	require.NoError(t, DB.Where("pool = ?", pool).Find(&rolls).Error)
	require.Len(t, rolls, 1)
	assert.Equal(t, fact.QueueOutcome, rolls[0].Outcome)
}

func TestQueueReportRebuildAppendsRevision(t *testing.T) {
	pool := queuePersistenceFixture(t)
	_, err := EnsureQueuePolicy(pool)
	require.NoError(t, err)
	for _, revision := range []int{1, 2} {
		r := PriorityQueueReport{Pool: pool, Period: "daily", StartMS: 1000, EndMS: 2000, JSON: "{}"}
		require.NoError(t, StoreQueueReport(context.Background(), &r))
		assert.Equal(t, revision, r.Revision)
	}
}
