package model

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func modelQueueConfigFixture(t *testing.T) string {
	t.Helper()
	require.NoError(t, DB.AutoMigrate(&PriorityQueueModel{}, &PriorityQueueModelChange{}, &PriorityQueueNamespace{}))
	namespace := t.Name()
	t.Cleanup(func() {
		require.NoError(t, DB.Where("pool IN (?)", DB.Model(&PriorityQueueModel{}).Select("pool").Where("namespace_id = ?", QueueNamespaceID(namespace))).Delete(&PriorityQueueModelChange{}).Error)
		require.NoError(t, DB.Where("namespace_id = ?", QueueNamespaceID(namespace)).Delete(&PriorityQueueModel{}).Error)
		require.NoError(t, DB.Where("id = ?", QueueNamespaceID(namespace)).Delete(&PriorityQueueNamespace{}).Error)
	})
	return namespace
}

func TestModelQueueConfigCASAuditAndExactModelIdentity(t *testing.T) {
	namespace := modelQueueConfigFixture(t)
	ctx := context.Background()
	initial := PriorityQueueModel{ModelName: "Backend-A", Enabled: true, NextModel: "public-B", NextSensitiveModel: "internal-C", MaxRunning: 2, MaxRunningCharacters: 204800, MaxWaiting: 10, MaxWaitingPerKey: 3, MaxWaitingPerUser: 4, MaxWaitSeconds: 120}
	a, err := SaveQueueModel(ctx, namespace, initial, 0, 7, "initial capacity")
	require.NoError(t, err)
	initial.ModelName = "backend-a"
	b, err := SaveQueueModel(ctx, namespace, initial, 0, 7, "distinct backend")
	require.NoError(t, err)
	assert.NotEqual(t, a.Pool, b.Pool)
	initial.ModelName = a.ModelName
	_, err = SaveQueueModel(ctx, namespace, initial, 0, 8, "duplicate create")
	require.ErrorIs(t, err, ErrQueueRevisionConflict)
	a.Enabled, a.MaxRunning = false, 1
	a.MaxRunningCharacters = 0
	a.NextModel, a.NextSensitiveModel = "", "internal-D"
	next, err := SaveQueueModel(ctx, namespace, a, 1, 8, "disable after drain")
	require.NoError(t, err)
	_, err = SaveQueueModel(ctx, namespace, a, 1, 9, "stale edit")
	require.ErrorIs(t, err, ErrQueueRevisionConflict)
	rows, err := QueueModels(ctx, namespace)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	var stored PriorityQueueModel
	require.NoError(t, DB.First(&stored, "pool = ?", a.Pool).Error)
	assert.Equal(t, next, stored)
	assert.False(t, stored.Enabled)
	var history []PriorityQueueModelChange
	require.NoError(t, DB.Where("pool = ?", a.Pool).Order("revision").Find(&history).Error)
	require.Len(t, history, 2)
	assert.Equal(t, 8, history[1].ActorID)
	assert.Equal(t, "disable after drain", history[1].Reason)
	var snapshot PriorityQueueModel
	require.NoError(t, common.UnmarshalJsonStr(history[1].Config, &snapshot))
	assert.False(t, snapshot.Enabled)
	assert.EqualValues(t, 2, snapshot.Revision)
	assert.Equal(t, 1, snapshot.MaxRunning)
	assert.Zero(t, snapshot.MaxRunningCharacters, "explicit zero removes the character budget")
	assert.Empty(t, snapshot.NextModel, "updates must persist an explicitly cleared target")
	assert.Equal(t, "internal-D", snapshot.NextSensitiveModel)
	var original PriorityQueueModel
	require.NoError(t, common.UnmarshalJsonStr(history[0].Config, &original))
	assert.Equal(t, "public-B", original.NextModel)
	assert.Equal(t, "internal-C", original.NextSensitiveModel)
	assert.Equal(t, 204800, original.MaxRunningCharacters)
	// A failed duplicate create must also roll back the namespace reservation.
	var counter PriorityQueueNamespace
	require.NoError(t, DB.First(&counter, "id = ?", QueueNamespaceID(namespace)).Error)
	assert.Equal(t, 2, counter.ConfiguredCount)
	other, err := QueueModels(ctx, strings.ToUpper(namespace))
	require.NoError(t, err)
	assert.Empty(t, other)
}

func TestModelQueueConfigBoundsAndNamespaceLimit(t *testing.T) {
	namespace := modelQueueConfigFixture(t)
	ctx := context.Background()
	row := PriorityQueueModel{ModelName: "backend", MaxRunning: 1, MaxWaiting: 1, MaxWaitingPerKey: 1, MaxWaitingPerUser: 1, MaxWaitSeconds: 60}
	for _, name := range []string{"", "with space", "with\ncontrol", strings.Repeat("模", 43)} {
		row.ModelName = name
		_, err := SaveQueueModel(ctx, namespace, row, 0, 1, "invalid model")
		require.Error(t, err)
	}
	row.ModelName = "backend"
	for _, target := range []string{"with space", "with\ncontrol", strings.Repeat("模", 43)} {
		row.NextModel = target
		_, err := SaveQueueModel(ctx, namespace, row, 0, 1, "invalid target")
		require.Error(t, err)
		row.NextModel, row.NextSensitiveModel = "", target
		_, err = SaveQueueModel(ctx, namespace, row, 0, 1, "invalid sensitive target")
		require.Error(t, err)
		row.NextSensitiveModel = ""
	}
	row.MaxRunning = 0
	_, err := SaveQueueModel(ctx, namespace, row, 0, 1, "invalid capacity")
	require.Error(t, err)
	row.MaxRunning = 1
	_, err = SaveQueueModel(ctx, namespace, row, 0, 1, " ")
	require.Error(t, err)
	// The bound is a resource allocation contract, not a load test.
	for i := 0; i < 128; i++ {
		row.ModelName = fmt.Sprintf("backend-%03d", i)
		_, err = SaveQueueModel(ctx, namespace, row, 0, 1, "configured backend")
		require.NoError(t, err)
	}
	row.ModelName = "one-too-many"
	_, err = SaveQueueModel(ctx, namespace, row, 0, 1, "exceeds limit")
	require.ErrorContains(t, err, "at most 128")
	rows, err := QueueModels(ctx, namespace)
	require.NoError(t, err)
	assert.Len(t, rows, 128)
}
