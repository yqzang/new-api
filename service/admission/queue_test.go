package admission

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func queueFixture(t *testing.T) (*Scheduler, *miniredis.Miniredis) {
	t.Helper()
	server := miniredis.RunT(t)
	server.SetTime(time.Date(2026, 11, 4, 0, 0, 0, 0, time.UTC))
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	cfg, err := LoadConfig()
	require.NoError(t, err)
	cfg.MaxRunning = 1
	return New(cfg, client), server
}

func TestLengthBucketBoundaries(t *testing.T) {
	cfg, err := LoadConfig()
	require.NoError(t, err)
	assert.Equal(t, 0, cfg.LengthBucket(0))
	for i, limit := range cfg.CharLimits {
		assert.Equal(t, i, cfg.LengthBucket(limit), "at boundary %d", limit)
		assert.Equal(t, i+1, cfg.LengthBucket(limit+1), "after boundary %d", limit)
	}
}

func TestInputCharacters(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       int
	}{
		{"unicode", `{"messages":[{"role":"user","content":"a中文🙂e"}]}`, 5},
		{"history and tools", `{"messages":[{"role":"system","content":"sys"},{"role":"assistant","content":"old","tool_calls":[{"id":"ignore","type":"function","function":{"name":"f","arguments":"{}"}}]},{"role":"tool","tool_call_id":"ignore","content":"result"}],"tools":[{"type":"function","function":{"name":"f","description":"desc"}}],"model":"ignore","max_tokens":100}`, 20},
		{"responses", `{"instructions":"sys","input":[{"role":"user","content":[{"type":"input_text","text":"中文"},{"type":"input_image","image_url":"data:binary"}]}]}`, 5},
		{"claude", `{"system":[{"type":"text","text":"sys"}],"messages":[{"role":"user","content":[{"type":"image","source":{"type":"base64","data":"ignore"}},{"type":"text","text":"abc"}]}]}`, 6},
		{"gemini", `{"systemInstruction":{"parts":[{"text":"sys"}]},"contents":[{"role":"user","parts":[{"text":"中文"},{"inlineData":{"mimeType":"image/png","data":"ignore"}},{"fileData":{"fileUri":"gs://ignore","mimeType":"image/png"}}]}]}`, 5},
		{"completion", `{"prompt":["abc","中文"],"suffix":"end"}`, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := CountInputCharacters(strings.NewReader(tc.body))
			require.NoError(t, err)
			assert.Equal(t, tc.want, n)
		})
	}
	_, err := CountInputCharacters(strings.NewReader(`{`))
	require.Error(t, err)
}

func TestSharedCapacityAndPriorityOrder(t *testing.T) {
	s, _ := queueFixture(t)
	other := New(s.cfg, s.client)
	ctx := context.Background()
	occupied, err := s.step(ctx, "enqueue", "active", s.policy, Request{})
	require.NoError(t, err)
	require.EqualValues(t, 1, occupied[0])
	// Equal enqueue clocks still retain FIFO; length and key priority override it.
	requests := []struct {
		id      string
		request Request
	}{
		{"low-long", Request{Characters: 98305, TokenID: 1, UserID: 1}},
		{"low-short-first", Request{Characters: 1, TokenID: 2, UserID: 2}},
		{"low-short-second", Request{Characters: 1, TokenID: 3, UserID: 3}},
		{"high", Request{Priority: 95, Characters: 98305, TokenID: 4, UserID: 4}},
	}
	for _, r := range requests {
		v, err := other.step(ctx, "enqueue", r.id, other.policy, r.request)
		require.NoError(t, err)
		assert.Zero(t, v[0])
	}
	_, err = s.step(ctx, "release", "active", "", Request{})
	require.NoError(t, err)
	for _, id := range []string{"high", "low-short-first", "low-short-second", "low-long"} {
		v, err := other.step(ctx, "poll", id, other.policy, Request{})
		require.NoError(t, err)
		require.EqualValues(t, 1, v[0], id)
		assert.EqualValues(t, 1, s.client.ZCard(ctx, s.cfg.prefix()+"running").Val())
		_, err = s.step(ctx, "release", id, "", Request{})
		require.NoError(t, err)
	}
	stats, err := s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Waiting)
	assert.Zero(t, stats.Running)
	assert.EqualValues(t, 5, stats.ServiceCount)
}

func TestAgingAndAvailableSlots(t *testing.T) {
	s, server := queueFixture(t)
	ctx := context.Background()
	_, err := s.step(ctx, "enqueue", "active", s.policy, Request{})
	require.NoError(t, err)
	_, err = s.step(ctx, "enqueue", "older", s.policy, Request{TokenID: 1})
	require.NoError(t, err)
	// At 60 seconds a 2K request gains one point, exceeding B=1's 0.6 points.
	server.SetTime(time.Date(2026, 11, 4, 0, 1, 0, 0, time.UTC))
	// Refresh expiry explicitly to represent continued polling without wall-clock sleeps.
	require.NoError(t, s.client.ZAdd(ctx, s.cfg.prefix()+"expiry", &redis.Z{Score: float64(time.Date(2026, 11, 4, 0, 1, 10, 0, time.UTC).UnixMilli()), Member: "older"}).Err())
	_, err = s.step(ctx, "enqueue", "newer-high", s.policy, Request{Priority: 1, TokenID: 2})
	require.NoError(t, err)
	_, err = s.step(ctx, "release", "active", "", Request{})
	require.NoError(t, err)
	v, err := s.step(ctx, "poll", "older", s.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0])
	// With two free slots the second waiter can claim a slot even before the head polls.
	s2, _ := queueFixture(t)
	cfg := s2.cfg
	cfg.MaxRunning = 2
	s2 = New(cfg, s2.client)
	for _, id := range []string{"a", "b"} {
		_, err = s2.step(ctx, "enqueue", id, s2.policy, Request{})
		require.NoError(t, err)
	}
	for _, id := range []string{"head", "second"} {
		_, err = s2.step(ctx, "enqueue", id, s2.policy, Request{})
		require.NoError(t, err)
	}
	for _, id := range []string{"a", "b"} {
		_, err = s2.step(ctx, "release", id, "", Request{})
		require.NoError(t, err)
	}
	v, err = s2.step(ctx, "poll", "second", s2.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0])
}

func TestRuntimePressureCapLimitsAtomicAdmission(t *testing.T) {
	s, server := queueFixture(t)
	cfg := s.cfg
	cfg.MaxRunning = 3
	s = New(cfg, s.client)
	ctx := context.Background()
	now := time.Date(2026, 11, 4, 0, 0, 0, 0, time.UTC).UnixMilli()
	server.SetTime(time.UnixMilli(now))
	require.NoError(t, s.client.Set(ctx, s.cfg.prefix()+"pressure_required", `{"revision":1,"epoch":"epoch","guard":true,"fallback_running":1}`, 0).Err())
	require.NoError(t, s.client.Set(ctx, s.cfg.prefix()+"pressure_control", fmt.Sprintf(`{"revision":1,"epoch":"epoch","model_revision":0,"guard":true,"cap":2,"minimum":1,"expires_ms":%d,"override_until_ms":0}`, now+60000), 0).Err())
	for _, id := range []string{"one", "two"} {
		result, err := s.step(ctx, "enqueue", id, s.policy, Request{})
		require.NoError(t, err)
		assert.EqualValues(t, 1, result[0])
	}
	result, err := s.step(ctx, "enqueue", "three", s.policy, Request{})
	require.NoError(t, err)
	assert.Zero(t, result[0], "runtime cap must be used by both the busy check and permit grant")
	assert.EqualValues(t, 2, s.client.ZCard(ctx, s.cfg.prefix()+"running").Val())
}

func TestWaitingLimitsAndCancellationStatistics(t *testing.T) {
	s, server := queueFixture(t)
	cfg := s.cfg
	cfg.MaxWaiting = 2
	cfg.MaxWaitingPerKey = 1
	cfg.MaxWaitingPerUser = 1
	s = New(cfg, s.client)
	ctx := context.Background()
	_, err := s.step(ctx, "enqueue", "active", s.policy, Request{})
	require.NoError(t, err)
	req := Request{Priority: 3, Characters: 4097, TokenID: 1, UserID: 1}
	_, err = s.step(ctx, "enqueue", "cancel-me", s.policy, req)
	require.NoError(t, err)
	for _, r := range []Request{{TokenID: 1, UserID: 2}, {TokenID: 2, UserID: 1}} {
		v, err := s.step(ctx, "enqueue", "limited", s.policy, r)
		require.NoError(t, err)
		assert.EqualValues(t, -2, v[0])
	}
	_, err = s.step(ctx, "enqueue", "other", s.policy, Request{TokenID: 2, UserID: 2})
	require.NoError(t, err)
	v, err := s.step(ctx, "enqueue", "full", s.policy, Request{TokenID: 3, UserID: 3})
	require.NoError(t, err)
	assert.EqualValues(t, -1, v[0])
	server.SetTime(time.Date(2026, 11, 4, 0, 0, 2, 0, time.UTC))
	for i := 0; i < 2; i++ {
		_, err = s.step(ctx, "cancel", "cancel-me", "client_cancelled", Request{})
		require.NoError(t, err)
	}
	stats, err := s.Stats(ctx, 1)
	require.NoError(t, err)
	require.Len(t, stats.Samples, 2)
	var cancelled WaitStat
	for _, sample := range stats.Samples {
		if sample.Outcome == "client_cancelled" {
			cancelled = sample
		}
	}
	assert.Equal(t, 3, cancelled.Priority)
	assert.Equal(t, 2, cancelled.LengthBucket)
	assert.EqualValues(t, 1, cancelled.Count)
	assert.EqualValues(t, 2000, cancelled.WaitMS)
	assert.EqualValues(t, 1, cancelled.Histogram[3])
	v, err = s.step(ctx, "enqueue", "replacement", s.policy, req)
	require.NoError(t, err)
	assert.Zero(t, v[0])
}

func TestExpiredWaitingAndRunningLeases(t *testing.T) {
	s, server := queueFixture(t)
	ctx := context.Background()
	_, err := s.step(ctx, "enqueue", "active", s.policy, Request{})
	require.NoError(t, err)
	_, err = s.step(ctx, "enqueue", "lost-client", s.policy, Request{})
	require.NoError(t, err)
	server.SetTime(time.Date(2026, 11, 4, 0, 0, 31, 0, time.UTC))
	stats, err := s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.EqualValues(t, 1, stats.Waiting, "inspection must not remove expired waiting entries")
	assert.EqualValues(t, 1, stats.Running)
	assert.EqualValues(t, 1, stats.StaleRunning)
	require.Len(t, stats.StalePermits, 1)
	assert.Equal(t, "active", stats.StalePermits[0].ID)
	v, err := s.step(ctx, "renew", "active", s.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, -6, v[0])
	v, err = s.step(ctx, "enqueue", "blocked", s.policy, Request{})
	require.NoError(t, err)
	assert.Zero(t, v[0])
	require.NoError(t, s.Reclaim(ctx, "active"))
	v, err = s.step(ctx, "poll", "blocked", s.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0])
	require.Error(t, s.Reclaim(ctx, "blocked"))
	stats, err = s.Stats(ctx, 1)
	require.NoError(t, err)
	var lost int64
	for _, sample := range stats.Samples {
		if sample.Outcome == "client_lost" {
			lost += sample.Count
		}
	}
	assert.EqualValues(t, 1, lost)
}

func TestQueueDeadlineAndPolicyMismatch(t *testing.T) {
	s, server := queueFixture(t)
	cfg := s.cfg
	cfg.MaxWaitSeconds = 1
	s = New(cfg, s.client)
	ctx := context.Background()
	_, err := s.step(ctx, "enqueue", "active", s.policy, Request{})
	require.NoError(t, err)
	_, err = s.step(ctx, "enqueue", "timed-out", s.policy, Request{})
	require.NoError(t, err)
	server.SetTime(time.Date(2026, 11, 4, 0, 0, 2, 0, time.UTC))
	v, err := s.step(ctx, "poll", "timed-out", s.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, -3, v[0])
	stats, err := s.Stats(ctx, 1)
	require.NoError(t, err)
	var timed int64
	for _, sample := range stats.Samples {
		if sample.Outcome == "queue_timeout" {
			timed += sample.Count
		}
	}
	assert.EqualValues(t, 1, timed)
	cfg.MaxRunning = 2
	_, err = New(cfg, s.client).Acquire(ctx, Request{}, nil)
	require.ErrorIs(t, err, ErrPolicyMismatch)
	stats, err = s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.EqualValues(t, 1, stats.Running)
}

func TestAcquireDisconnectFeedbackFailureAndIdempotentRelease(t *testing.T) {
	s, _ := queueFixture(t)
	ctx := context.Background()
	permit, err := s.Acquire(ctx, Request{}, nil)
	require.NoError(t, err)
	cancelled, cancel := context.WithCancel(ctx)
	_, err = s.Acquire(cancelled, Request{TokenID: 1}, func(p Progress) error { cancel(); return nil })
	require.ErrorIs(t, err, context.Canceled)
	stats, err := s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Waiting)
	assert.EqualValues(t, 1, stats.Running)
	permit.Release()
	permit.Release()
	// A grant whose callback fails has not started upstream and must relinquish its slot.
	_, err = s.Acquire(ctx, Request{}, func(Progress) error { return errors.New("disconnected") })
	require.EqualError(t, err, "disconnected")
	stats, err = s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Running)
	assert.EqualValues(t, 1, stats.ServiceCount)
	// A successful flush may discover the disconnect and cancel the context without an error.
	cancelled, cancel = context.WithCancel(ctx)
	_, err = s.Acquire(cancelled, Request{}, func(Progress) error { cancel(); return nil })
	require.ErrorIs(t, err, context.Canceled)
	stats, err = s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Running)
	assert.EqualValues(t, 1, stats.ServiceCount)
}

func TestEstimateWaitNeedsSamplesAndUsesRecentSlotDuration(t *testing.T) {
	s, server := queueFixture(t)
	ctx := context.Background()
	now := time.Date(2026, 11, 4, 0, 0, 0, 0, time.UTC).UnixMilli()
	current := fmt.Sprintf("%sstats:%d", s.cfg.prefix(), now/3600000)
	previous := fmt.Sprintf("%sstats:%d", s.cfg.prefix(), now/3600000-1)
	require.NoError(t, s.client.HSet(ctx, current, "service_count", 4, "service_ms", 4000).Err())
	assert.Nil(t, s.estimateWait(ctx, 2, now), "insufficient samples must not imply zero wait")
	require.NoError(t, s.client.HSet(ctx, previous, "service_count", 1, "service_ms", 1000).Err())
	estimate := s.estimateWait(ctx, 2, now)
	require.NotNil(t, estimate)
	assert.EqualValues(t, 2000, *estimate)
	server.SetError("ERR unavailable")
	assert.Nil(t, s.estimateWait(ctx, 2, now), "missing statistics must not prevent scheduling")
}

func TestLocalLimitsAndRedisFailure(t *testing.T) {
	s, server := queueFixture(t)
	s.cfg.MaxLocalWaiting = 1
	s.cfg.MaxLocalBodyMB = 1
	release, err := s.Reserve(100)
	require.NoError(t, err)
	_, err = s.Reserve(0)
	require.ErrorIs(t, err, ErrQueueFull)
	release()
	release()
	_, err = s.Reserve(1024*1024 + 1)
	require.ErrorIs(t, err, ErrQueueFull)
	release, err = s.Reserve(1024 * 1024)
	require.NoError(t, err)
	release()
	server.SetError("ERR unavailable")
	_, err = s.Acquire(context.Background(), Request{}, nil)
	require.Error(t, err)
}

func TestRealRedisAtomicProtocol(t *testing.T) {
	addr := os.Getenv("TEST_ADMISSION_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_ADMISSION_REDIS_ADDR for real Redis Lua validation")
	}
	cfg, err := LoadConfig()
	require.NoError(t, err)
	cfg.Pool = fmt.Sprintf("test-%d", time.Now().UnixNano())
	cfg.MaxRunning = 1
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })
	s := New(cfg, client)
	t.Cleanup(func() {
		keys, err := client.Keys(context.Background(), cfg.prefix()+"*").Result()
		require.NoError(t, err)
		if len(keys) > 0 {
			require.NoError(t, client.Del(context.Background(), keys...).Err())
		}
	})
	ctx := context.Background()
	permit, err := s.Acquire(ctx, Request{Priority: 1, Characters: 98305, TryOnly: true}, nil)
	require.NoError(t, err)
	defer permit.Release()
	probe, err := s.Acquire(ctx, Request{Priority: 95, TryOnly: true}, nil)
	require.ErrorIs(t, err, ErrModelBusy)
	assert.Nil(t, probe)
	stats, err := s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.EqualValues(t, 1, stats.Running)
	assert.Zero(t, stats.Waiting)
	other := New(cfg, client)
	v, err := other.step(ctx, "enqueue", "waiting", other.policy, Request{})
	require.NoError(t, err)
	assert.Zero(t, v[0])
	permit.Release()
	// A free slot does not let a handover probe overtake an older waiter.
	probe, err = other.Acquire(ctx, Request{Priority: 95, TryOnly: true}, nil)
	require.ErrorIs(t, err, ErrModelBusy)
	assert.Nil(t, probe)
	stats, err = s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Running)
	assert.EqualValues(t, 1, stats.Waiting)
	v, err = other.step(ctx, "poll", "waiting", other.policy, Request{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v[0])
	_, err = other.step(ctx, "release", "waiting", "", Request{})
	require.NoError(t, err)
	stats, err = s.Stats(ctx, 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Running)
	assert.EqualValues(t, 2, stats.ServiceCount)
}
