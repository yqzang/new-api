package admission

import (
	"context"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/glebarez/sqlite"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func queueTelemetryFixture(t *testing.T) *Scheduler {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	previous := model.DB
	model.DB = db
	t.Cleanup(func() { model.DB = previous; require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(&model.PriorityQueuePressurePolicy{}, &model.PriorityQueuePressureDecision{}, &model.PriorityQueuePressureRollup{}, &model.PriorityQueuePolicy{}, &model.PriorityQueuePolicyOperation{}, &model.PriorityQueueEvent{}, &model.PriorityQueueRequest{}, &model.PriorityQueueRollup{}, &model.PriorityQueueReport{}, &model.PriorityQueueTelemetrySession{}))
	s, _ := queueFixture(t)
	_, err = model.EnsureQueuePolicy(s.Pool())
	require.NoError(t, err)
	return s
}

func TestReportSeparatesArrivalCohortAndCompletionsAndClipsPermitOccupancy(t *testing.T) {
	s := queueTelemetryFixture(t)
	ctx := context.Background()
	start := time.Now().Add(-2 * time.Hour).Truncate(time.Hour)
	end := start.Add(time.Hour)
	at := start.UnixMilli()
	require.NoError(t, s.client.Set(ctx, s.cfg.prefix()+"telemetry_epoch", "epoch", 0).Err())
	require.NoError(t, model.DB.Create(&model.PriorityQueueTelemetrySession{ID: "session", Pool: s.Pool(), Epoch: "epoch", StartedMS: at, HeartbeatMS: time.Now().UnixMilli()}).Error)
	input, output, quota := int64(100), int64(20), int64(12)
	facts := []model.PriorityQueueRequest{
		{ID: "earlier-arrival", Pool: s.Pool(), EnqueuedMS: at - 2000, AdmittedMS: at - 1000, ReleasedMS: at + 3000, EndMS: at + 3000, UsageSource: "upstream", InputTokens: &input, OutputTokens: &output, Quota: &quota, BillingResult: "settled", InferenceResult: "success"},
		{ID: "current-arrival", Pool: s.Pool(), Priority: 85, EnqueuedMS: at + 1000, AdmittedMS: at + 2000, WaitMS: 1000, QueueOutcome: "admitted", AdmitPolicy: 1, Score: 89, BusinessContribution: 51, LengthContribution: 38},
		{ID: "estimated-usage", Pool: s.Pool(), EnqueuedMS: at - 1000, EndMS: at + 3000, UsageSource: "estimate", InputTokens: &input, OutputTokens: &output, InferenceResult: "error"},
	}
	require.NoError(t, model.DB.Create(&facts).Error)
	record, err := s.BuildReport(ctx, "daily", start, end, 1, "regression")
	require.NoError(t, err)
	var report BusinessReport
	require.NoError(t, common.UnmarshalJsonStr(string(record.JSON), &report))
	assert.EqualValues(t, 1, report.Arrivals)
	assert.EqualValues(t, 2, report.Completed)
	assert.EqualValues(t, 1, report.ActualUsageCount)
	assert.EqualValues(t, 100, report.InputTokens)
	assert.EqualValues(t, 12, report.SettledQuota)
	assert.EqualValues(t, 3000+time.Hour.Milliseconds()-2000, report.SlotOccupiedMS)
	assert.EqualValues(t, 1, report.OpenPermits)
	require.Len(t, report.Groups, 1)
	assert.EqualValues(t, 85, report.Groups[0].Priority)
	require.NotNil(t, report.Groups[0].WaitP95MS)
	assert.GreaterOrEqual(t, *report.Groups[0].WaitP95MS, int64(1000))
	assert.Contains(t, string(record.HTML), "89.00")
	assert.Equal(t, "complete", report.DataStatus)
	_, err = s.client.Incr(ctx, s.cfg.prefix()+"telemetry_gaps").Result()
	require.NoError(t, err)
	record, err = s.BuildReport(ctx, "daily", start, end, 1, "gap regression")
	require.NoError(t, err)
	assert.Equal(t, "incomplete", record.Status)
	assert.Equal(t, 2, record.Revision)
}

func TestTelemetryReplaysPendingEventThenAcknowledgesOnlyAfterSQLCommit(t *testing.T) {
	s := queueTelemetryFixture(t)
	ctx := context.Background()
	key := s.cfg.prefix() + "events"
	require.NoError(t, s.client.XGroupCreateMkStream(ctx, key, "sql-v1", "0").Err())
	r := &Runtime{scheduler: s, epoch: "epoch"}
	e := model.QueueEventEnvelope{ID: "replay-request", EventID: "stable-event", Type: "queue_enqueued", AtMS: 1000, EnqueuedMS: 1000}
	require.NoError(t, r.append(ctx, e))
	_, err := s.client.XReadGroup(ctx, &redis.XReadGroupArgs{Group: "sql-v1", Consumer: "persist-v1", Streams: []string{key, ">"}, Count: 1, Block: -1}).Result()
	require.NoError(t, err)
	require.NoError(t, r.consume(ctx))
	var count int64
	require.NoError(t, model.DB.Model(&model.PriorityQueueEvent{}).Where("event_id = ?", e.EventID).Count(&count).Error)
	assert.EqualValues(t, 1, count)
	assert.Zero(t, s.client.XLen(ctx, key).Val())
	assert.Zero(t, s.client.XPending(ctx, key, "sql-v1").Val().Count)
	// A replay after a SQL commit but before acknowledgement is idempotent.
	require.NoError(t, r.append(ctx, e))
	require.NoError(t, r.consume(ctx))
	require.NoError(t, model.DB.Model(&model.PriorityQueueEvent{}).Where("event_id = ?", e.EventID).Count(&count).Error)
	assert.EqualValues(t, 1, count)
	assert.Zero(t, s.client.XLen(ctx, key).Val())
}

func TestTelemetryPublishesToRedisWhileSQLConnectionIsBlocked(t *testing.T) {
	s := queueTelemetryFixture(t)
	ctx := context.Background()
	r, err := StartRuntimeFor(ctx, s)
	require.NoError(t, err)
	t.Cleanup(r.Stop)
	db, err := model.DB.DB()
	require.NoError(t, err)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	before := db.Stats().WaitCount
	EmitTo(s.Pool(), model.QueueEventEnvelope{ID: "sql-blocked", Type: "queue_enqueued", EnqueuedMS: 1000})
	require.Eventually(t, func() bool { return db.Stats().WaitCount > before }, 3*time.Second, 10*time.Millisecond)
	EmitTo(s.Pool(), model.QueueEventEnvelope{ID: "published-during-sql-stall", Type: "queue_enqueued", EnqueuedMS: 2000})
	key := s.cfg.prefix() + "events"
	require.Eventually(t, func() bool { return s.client.XLen(ctx, key).Val() == 2 && r.pending.Load() == 0 }, 3*time.Second, 10*time.Millisecond)
	assert.Zero(t, r.dropped.Load())
	require.NoError(t, conn.Close())
	require.Eventually(t, func() bool { return s.client.XLen(ctx, key).Val() == 0 }, 3*time.Second, 10*time.Millisecond)
	var facts []model.PriorityQueueRequest
	require.NoError(t, model.DB.Order("id").Find(&facts).Error)
	require.Len(t, facts, 2)
	assert.Equal(t, "published-during-sql-stall", facts[0].ID)
	assert.Equal(t, "sql-blocked", facts[1].ID)
}

func TestModelRuntimeSwitchFlushesEventsWithoutReplacingAnotherModelsRuntime(t *testing.T) {
	base := queueTelemetryFixture(t)
	ctx := context.Background()
	a := modelQueueFixture(t, base, "model-A", 1, true)
	b := modelQueueFixture(t, base, "model-B", 1, true)
	for _, s := range []*Scheduler{a, b} {
		_, err := s.SyncModel(ctx)
		require.NoError(t, err)
	}
	ra, err := StartRuntimeFor(ctx, a)
	require.NoError(t, err)
	t.Cleanup(ra.Stop)
	rb, err := StartRuntimeFor(ctx, b)
	require.NoError(t, err)
	t.Cleanup(rb.Stop)
	EmitTo(a.Pool(), model.QueueEventEnvelope{ID: "request-A", Type: "queue_enqueued", EnqueuedMS: 1000})
	EmitTo(b.Pool(), model.QueueEventEnvelope{ID: "request-B", Type: "queue_enqueued", EnqueuedMS: 2000})
	cfg := a.cfg
	cfg.ModelRevision, cfg.ModelEnabled = 2, false
	next := New(cfg, a.client)
	state, err := next.SyncModel(ctx)
	require.NoError(t, err)
	require.False(t, state.ActivationPending)
	rnext, err := StartRuntimeFor(ctx, next)
	require.NoError(t, err)
	t.Cleanup(rnext.Stop)
	_, err = StartRuntimeFor(ctx, a)
	require.ErrorIs(t, err, ErrPolicyMismatch, "a stale reconciler must not replace the new runtime")
	value, exists := poolRuntimes.Load(b.Pool())
	require.True(t, exists)
	assert.Same(t, rb, value)
	rb.Stop()
	rnext.Stop()
	require.NoError(t, ra.consume(ctx))
	require.NoError(t, rb.consume(ctx))
	var facts []model.PriorityQueueRequest
	require.NoError(t, model.DB.Order("id").Find(&facts).Error)
	require.Len(t, facts, 2)
	assert.Equal(t, a.Pool(), facts[0].Pool)
	assert.Equal(t, b.Pool(), facts[1].Pool)
	assert.EqualValues(t, 1000, facts[0].EnqueuedMS)
	assert.EqualValues(t, 2000, facts[1].EnqueuedMS)
	var sessions []model.PriorityQueueTelemetrySession
	require.NoError(t, model.DB.Where("pool = ?", a.Pool()).Order("max_running").Find(&sessions).Error)
	require.Len(t, sessions, 2)
	assert.Zero(t, sessions[0].MaxRunning, "disabled generation must not report queue capacity")
	assert.Equal(t, a.cfg.MaxRunning, sessions[1].MaxRunning)
}

func TestModelReportsKeepArrivalUsageAndModelIdentityIsolated(t *testing.T) {
	base := queueTelemetryFixture(t)
	ctx := context.Background()
	a := modelQueueFixture(t, base, "model-A", 1, true)
	b := modelQueueFixture(t, base, "model-B", 1, true)
	start := time.Now().Add(-2 * time.Hour).Truncate(time.Hour)
	end := start.Add(time.Hour)
	usageA, usageB, output := int64(100), int64(900), int64(20)
	for i, s := range []*Scheduler{a, b} {
		_, err := model.EnsureQueuePolicy(s.Pool())
		require.NoError(t, err)
		require.NoError(t, s.client.Set(ctx, s.cfg.prefix()+"telemetry_epoch", "epoch", 0).Err())
		require.NoError(t, model.DB.Create(&model.PriorityQueueTelemetrySession{ID: s.Pool(), Pool: s.Pool(), Epoch: "epoch", StartedMS: start.UnixMilli(), HeartbeatMS: time.Now().UnixMilli()}).Error)
		usage := &usageA
		if i == 1 {
			usage = &usageB
		}
		require.NoError(t, model.DB.Create(&model.PriorityQueueRequest{ID: s.Pool(), Pool: s.Pool(), EnqueuedMS: start.Add(time.Second).UnixMilli(), EndMS: start.Add(time.Minute).UnixMilli(), UsageSource: "upstream", InputTokens: usage, OutputTokens: &output}).Error)
	}
	for i, s := range []*Scheduler{a, b} {
		record, err := s.BuildReport(ctx, "daily", start, end, 1, "model isolation")
		require.NoError(t, err)
		var report BusinessReport
		require.NoError(t, common.UnmarshalJsonStr(string(record.JSON), &report))
		assert.Equal(t, s.Pool(), record.Pool)
		assert.Equal(t, s.cfg.ModelName, report.ModelName)
		assert.EqualValues(t, 1, report.Arrivals)
		assert.EqualValues(t, 1, report.Completed)
		expected := usageA
		if i == 1 {
			expected = usageB
		}
		assert.Equal(t, expected, report.InputTokens)
		assert.Contains(t, string(record.HTML), s.cfg.ModelName)
	}
}
