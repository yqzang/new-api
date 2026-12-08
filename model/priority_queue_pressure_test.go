package model

import (
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPressurePolicyAcceptsLegacyNamesAndEmitsConcurrencyNames(t *testing.T) {
	var legacy PressurePolicy
	require.NoError(t, common.Unmarshal([]byte(`{"min_running":2,"initial_running":3,"healthy_seconds":90}`), &legacy))
	assert.Equal(t, 2, legacy.MinRunning)
	assert.Equal(t, 3, legacy.InitialRunning)
	assert.Equal(t, 90, legacy.HealthySeconds)

	var current PressurePolicy
	require.NoError(t, common.Unmarshal([]byte(`{"min_concurrency":1,"min_running":2,"initial_concurrency":2,"initial_running":3,"health_recovery":60,"healthy_seconds":90}`), &current))
	assert.Equal(t, 1, current.MinRunning)
	assert.Equal(t, 2, current.InitialRunning)
	assert.Equal(t, 60, current.HealthySeconds)

	encoded, err := common.Marshal(legacy)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"min_concurrency":2`)
	assert.Contains(t, string(encoded), `"initial_concurrency":3`)
	assert.Contains(t, string(encoded), `"health_recovery":90`)
	assert.NotContains(t, string(encoded), `"min_running"`)
	assert.NotContains(t, string(encoded), `"initial_running"`)
	assert.NotContains(t, string(encoded), `"healthy_seconds"`)
}
