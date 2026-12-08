package model

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueuePriorityPreservesLiveCachedQuota(t *testing.T) {
	truncateTables(t)
	useUserCacheMiniRedis(t)
	token := Token{UserId: 7, Key: "queue-priority-cache", QueuePriority: 4, RemainQuota: 100}
	require.NoError(t, token.Insert())
	require.NoError(t, cacheSetToken(token))
	// A priority update must not overwrite concurrently changed quota with this snapshot.
	require.NoError(t, cacheIncrTokenQuota(token.Key, -10))
	require.NoError(t, token.UpdateQueuePriority(9))
	cached, err := cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 9, cached.QueuePriority)
	assert.Equal(t, 90, cached.RemainQuota)
	var persisted Token
	require.NoError(t, DB.First(&persisted, token.Id).Error)
	assert.Equal(t, 9, persisted.QueuePriority)
	require.NoError(t, token.UpdateQueuePriority(0))
	require.NoError(t, DB.First(&persisted, token.Id).Error)
	assert.Zero(t, persisted.QueuePriority)
	cached, err = cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Zero(t, cached.QueuePriority)
	assert.Equal(t, 90, cached.RemainQuota)
	require.NoError(t, cacheDeleteToken(token.Key))
	require.NoError(t, token.UpdateQueuePriority(2))
	_, err = cacheGetTokenByKey(token.Key)
	require.Error(t, err, "updating priority must not create an incomplete cache entry")
	require.Error(t, token.UpdateQueuePriority(101))
}
