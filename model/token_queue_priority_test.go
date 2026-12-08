package model

import (
	"context"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueuePriorityPreservesLiveCachedQuota(t *testing.T) {
	truncateTables(t)
	redis := useUserCacheMiniRedis(t)
	// Keep the quota hash live while the shorter metadata fence expires.
	common.SyncFrequency = tokenCacheFenceSeconds + 60
	token := Token{UserId: 7, Key: "queue-priority-cache", QueuePriority: 4, RemainQuota: 100}
	require.NoError(t, token.Insert())
	require.NoError(t, cacheSetTokenForTest(token))
	result, err := cacheApplyTokenQuotaDelta(token.Id, token.Key, -10)
	require.NoError(t, err)
	require.Equal(t, cacheQuotaOK, result)

	require.NoError(t, token.UpdateQueuePriority(9))
	_, err = cacheGetTokenByKey(token.Key)
	require.Error(t, err, "the old signed priority must be invalidated")
	reloaded, err := GetTokenByKey(token.Key, false)
	require.NoError(t, err)
	assert.Equal(t, 9, reloaded.QueuePriority)
	result, err = cacheApplyTokenQuotaDelta(token.Id, token.Key, -5)
	require.NoError(t, err)
	require.Equal(t, cacheQuotaOK, result)

	redis.FastForward(tokenCacheFenceSeconds * time.Second)
	_, err = GetTokenByKey(token.Key, false)
	require.NoError(t, err)
	cached, err := cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 9, cached.QueuePriority)
	assert.Equal(t, 85, cached.RemainQuota)
	assert.Equal(t, 15, cached.UsedQuota)

	require.NoError(t, token.UpdateQueuePriority(0))
	reloaded, err = GetTokenByKey(token.Key, false)
	require.NoError(t, err)
	assert.Zero(t, reloaded.QueuePriority)
	require.NoError(t, common.RDB.Del(context.Background(), getTokenCacheKey(token.Key)).Err())
	require.NoError(t, token.UpdateQueuePriority(2))
	_, err = cacheGetTokenByKey(token.Key)
	require.Error(t, err, "updating priority must not create an incomplete cache entry")
	require.Error(t, token.UpdateQueuePriority(101))
}
