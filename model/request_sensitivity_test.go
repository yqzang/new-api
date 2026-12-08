package model

import (
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueueSensitivitySurvivesDelayedAttemptWithoutChangingSchedulerFacts(t *testing.T) {
	pool := queuePersistenceFixture(t)
	id := "sensitivity-delayed-request"
	metadata := &RequestSensitivityMetadata{Declared: "sensitive", Effective: "sensitive", Source: "header", InternalOnly: true, BasePriority: 55, EffectivePriority: 85, PriorityAuthorized: true, BoostApplied: true, PolicyRevision: "policy-test"}
	for _, e := range []QueueEventEnvelope{
		{EventID: pool + "-enqueue", Type: "queue_enqueued", ID: id, AtMS: 1000, EnqueuedMS: 1000, TokenID: 7, Priority: 85, Characters: 3000, Bucket: 1},
		{EventID: pool + "-admit", Type: "queue_admitted", ID: id, AtMS: 3000, GrantedMS: 3000, WaitMS: 2000, Priority: 85, Bucket: 1},
		{EventID: pool + "-attempt", Type: "queue_attempted", ID: id, AtMS: 4000, Priority: 55, Bucket: -1, Sensitivity: metadata},
	} {
		require.NoError(t, PersistQueueEvent(pool, e))
		require.NoError(t, PersistQueueEvent(pool, e))
	}
	var fact PriorityQueueRequest
	require.NoError(t, DB.First(&fact, "id = ?", id).Error)
	var saved RequestSensitivityMetadata
	require.NoError(t, common.UnmarshalJsonStr(fact.Sensitivity, &saved))
	assert.Equal(t, *metadata, saved)
	assert.Equal(t, 85, fact.Priority)
	assert.EqualValues(t, 3000, fact.Characters)
	assert.EqualValues(t, 1000, fact.EnqueuedMS)
	assert.Equal(t, "admitted", fact.SchedulerOutcome)
	var rolls []PriorityQueueRollup
	require.NoError(t, DB.Where("pool = ?", pool).Find(&rolls).Error)
	require.Len(t, rolls, 1)
	assert.EqualValues(t, 1, rolls[0].Count)
	assert.EqualValues(t, 2000, rolls[0].WaitMS)
}
