package admission

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
)

// Runtime has a bounded metadata outbox. It never blocks relay admission on SQL.
type Runtime struct {
	scheduler *Scheduler
	outbox    chan model.QueueEventEnvelope
	dropped   atomic.Int64
	pending   atomic.Int64
	stopped   chan struct{}
	cancel    context.CancelFunc
	sessionID string
	epoch     string
	emitMu    sync.RWMutex
	closing   bool
}

var activeRuntime atomic.Pointer[Runtime]
var runtimeStart sync.Mutex
var poolRuntimes sync.Map

func StartRuntime(ctx context.Context) (*Runtime, error) {
	s, err := Current()
	if err != nil {
		return nil, err
	}
	return StartRuntimeFor(ctx, s)
}

func StartRuntimeFor(ctx context.Context, s *Scheduler) (*Runtime, error) {
	runtimeStart.Lock()
	defer runtimeStart.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.cfg.ModelName != "" {
		state, err := s.ModelStatus(ctx)
		if err != nil {
			return nil, err
		}
		if state.ActiveRevision != s.cfg.ModelRevision {
			return nil, ErrPolicyMismatch
		}
	}
	var previous *Runtime
	if value, ok := poolRuntimes.Load(s.Pool()); ok {
		r := value.(*Runtime)
		if r.scheduler.cfg.ModelRevision == s.cfg.ModelRevision && r.scheduler.cfg.ModelEnabled == s.cfg.ModelEnabled && r.scheduler.policy == s.policy {
			return r, nil
		}
		previous = r
	}
	var err error
	if _, _, err = s.SyncPolicy(ctx); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	r := &Runtime{scheduler: s, outbox: make(chan model.QueueEventEnvelope, 4096), stopped: make(chan struct{}), cancel: cancel, sessionID: uuid.NewString()}
	if err = s.client.SetNX(ctx, s.cfg.prefix()+"telemetry_epoch", uuid.NewString(), 0).Err(); err != nil {
		cancel()
		return nil, err
	}
	if r.epoch, err = s.client.Get(ctx, s.cfg.prefix()+"telemetry_epoch").Result(); err != nil {
		cancel()
		return nil, err
	}
	session := model.PriorityQueueTelemetrySession{ID: r.sessionID, Epoch: r.epoch, Pool: s.cfg.Pool, StartedMS: time.Now().UnixMilli(), HeartbeatMS: time.Now().UnixMilli(), MaxRunning: s.cfg.MaxRunning}
	if !s.Queued() {
		session.MaxRunning = 0
	}
	if err = model.DB.Create(&session).Error; err != nil {
		cancel()
		return nil, err
	}
	if err = s.client.XGroupCreateMkStream(ctx, s.cfg.prefix()+"events", "sql-v1", "0").Err(); err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		cancel()
		return nil, err
	}
	poolRuntimes.Store(s.Pool(), r)
	if s.cfg.ModelName == "" {
		activeRuntime.Store(r)
	}
	go r.run(ctx)
	if previous != nil {
		previous.Stop()
	}
	return r, nil
}

func Emit(e model.QueueEventEnvelope) {
	r := activeRuntime.Load()
	emitRuntime(r, e)
}

func EmitTo(pool string, e model.QueueEventEnvelope) {
	if pool == "" {
		Emit(e)
		return
	}
	value, ok := poolRuntimes.Load(pool)
	if !ok {
		return
	}
	if !emitRuntime(value.(*Runtime), e) {
		// A generation may have switched between the map lookup and emission.
		if next, exists := poolRuntimes.Load(pool); exists && next != value {
			emitRuntime(next.(*Runtime), e)
		}
	}
}

func emitRuntime(r *Runtime, e model.QueueEventEnvelope) bool {
	if r == nil {
		return false
	}
	r.emitMu.RLock()
	defer r.emitMu.RUnlock()
	if r.closing {
		return false
	}
	if e.ID == "" {
		return true
	}
	e.EventID = "app:" + r.sessionID + ":" + uuid.NewString()
	e.Epoch = r.epoch
	e.AtMS = time.Now().UnixMilli()
	r.pending.Add(1)
	select {
	case r.outbox <- e:
	default:
		r.pending.Add(-1)
		r.dropped.Add(1)
	}
	return true
}

func (r *Runtime) Stop() {
	r.emitMu.Lock()
	r.closing = true
	r.emitMu.Unlock()
	r.cancel()
	<-r.stopped
	activeRuntime.CompareAndSwap(r, nil)
	poolRuntimes.CompareAndDelete(r.scheduler.Pool(), r)
}

var appendEventScript = redis.NewScript(`
local n=redis.call('XLEN',KEYS[1])
if n>=200000 then return redis.error_reply('telemetry capacity exceeded') end
return redis.call('XADD',KEYS[1],'*','data',ARGV[1])`)
var acknowledgeEventScript = redis.NewScript(`
redis.call('XACK',KEYS[1],'sql-v1',ARGV[1])
return redis.call('XDEL',KEYS[1],ARGV[1])`)

func (r *Runtime) append(ctx context.Context, e model.QueueEventEnvelope) error {
	b, err := common.Marshal(e)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return appendEventScript.Run(ctx, r.scheduler.client, []string{r.scheduler.cfg.prefix() + "events"}, string(b)).Err()
}

// A stable group consumer name lets any replacement node replay pending entries.
// Concurrent duplicates are harmless: event+fact+rollup commit in one transaction.
func (r *Runtime) consume(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	key := r.scheduler.cfg.prefix() + "events"
	for _, cursor := range []string{"0", ">"} {
		streams, err := r.scheduler.client.XReadGroup(ctx, &redis.XReadGroupArgs{Group: "sql-v1", Consumer: "persist-v1", Streams: []string{key, cursor}, Count: 100, Block: -1}).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			if strings.Contains(err.Error(), "NOGROUP") {
				err = r.scheduler.client.XGroupCreateMkStream(ctx, key, "sql-v1", "0").Err()
				if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
					return err
				}
				return nil
			}
			return err
		}
		processed := false
		for _, stream := range streams {
			for _, message := range stream.Messages {
				processed = true
				var e model.QueueEventEnvelope
				raw, ok := message.Values["data"].(string)
				if !ok || common.UnmarshalJsonStr(raw, &e) != nil || e.AtMS <= 0 || len(e.ID) > 64 || len(e.Type) > 48 {
					// Do not let one malformed record poison the durable pending list.
					// Retain only a gap marker, never an untrusted raw payload.
					e = model.QueueEventEnvelope{Type: "telemetry_invalid", AtMS: time.Now().UnixMilli(), Epoch: r.epoch}
				}
				// Scheduler events receive their durable Redis stream identity here.
				if e.EventID == "" {
					e.EventID = "redis:" + r.scheduler.cfg.Pool + ":" + e.Epoch + ":" + message.ID
				}
				if err = model.PersistQueueEventContext(ctx, r.scheduler.cfg.Pool, e); err != nil {
					return err
				}
				if err = acknowledgeEventScript.Run(ctx, r.scheduler.client, []string{key}, message.ID).Err(); err != nil {
					return err
				}
			}
		}
		if processed {
			return nil
		}
	}
	return nil
}

func (r *Runtime) heartbeat(ctx context.Context, ended bool) error {
	values := map[string]any{"heartbeat_ms": time.Now().UnixMilli(), "dropped": r.dropped.Load(), "pending": r.pending.Load()}
	if ended {
		values["ended_ms"] = time.Now().UnixMilli()
	}
	return model.DB.WithContext(ctx).Model(&model.PriorityQueueTelemetrySession{}).Where("id = ?", r.sessionID).Updates(values).Error
}

// publish is independent of SQL: slow persistence must not stop the bounded
// outbox from reaching the durable Redis stream. Keep the oldest event until it
// is appended; retries use the same event identity for SQL deduplication.
func (r *Runtime) publish(ctx context.Context) {
	var held *model.QueueEventEnvelope
	defer func() {
		flush, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for flush.Err() == nil {
			if held == nil {
				select {
				case e := <-r.outbox:
					held = &e
				default:
					return
				}
			}
			if r.append(flush, *held) != nil {
				return
			}
			held = nil
			r.pending.Add(-1)
		}
	}()
	for {
		if held == nil {
			select {
			case <-ctx.Done():
				return
			case e := <-r.outbox:
				held = &e
			}
		}
		if ctx.Err() != nil {
			return
		}
		if err := r.append(ctx, *held); err == nil {
			r.pending.Add(-1)
			held = nil
			continue
		}
		timer := time.NewTimer(200 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (r *Runtime) run(ctx context.Context) {
	defer close(r.stopped)
	published := make(chan struct{})
	go func() { defer close(published); r.publish(ctx) }()
	ticker := time.NewTimer(0)
	defer ticker.Stop()
	heartbeat := time.NewTicker(5 * time.Second)
	defer heartbeat.Stop()
	var lastError time.Time
	for {
		select {
		case <-ctx.Done():
			// Stop waits for publication before recording the final pending/drop counts.
			<-published
			final, finish := context.WithTimeout(context.Background(), 2*time.Second)
			_ = r.heartbeat(final, true)
			finish()
			return
		case <-ticker.C:
			err := r.consume(ctx)
			if err != nil && ctx.Err() == nil && time.Since(lastError) > 30*time.Second {
				common.SysError("priority queue telemetry persistence delayed: " + err.Error())
				lastError = time.Now()
			}
			delay := 200 * time.Millisecond
			if err == nil && r.scheduler.client.XLen(ctx, r.scheduler.cfg.prefix()+"events").Val() > 0 {
				// Drain committed batches promptly while allowing heartbeats and shutdown.
				delay = 0
			}
			ticker.Reset(delay)
		case <-heartbeat.C:
			bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
			if _, _, err := r.scheduler.SyncPolicy(bounded); err != nil {
				common.SysError("priority queue policy reconciliation delayed: " + err.Error())
			}
			if err := r.heartbeat(bounded, false); err != nil {
				common.SysError("priority queue telemetry heartbeat delayed: " + err.Error())
			}
			cancel()
		}
	}
}

type TelemetryHealth struct {
	Backlog         int64  `json:"backlog"`
	OldestLagMS     int64  `json:"oldest_lag_ms"`
	Gaps            int64  `json:"scheduler_dropped"`
	AppDropped      int64  `json:"app_dropped"`
	AppPending      int64  `json:"app_pending"`
	UncleanSessions int64  `json:"unclean_sessions"`
	StartedMS       int64  `json:"coverage_started_ms"`
	EpochChanges    int64  `json:"epoch_changes"`
	InvalidEvents   int64  `json:"invalid_events"`
	DataStatus      string `json:"data_status"`
}

func (s *Scheduler) TelemetryHealth(ctx context.Context) (TelemetryHealth, error) {
	h := TelemetryHealth{DataStatus: "complete"}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	pipe := s.client.Pipeline()
	backlog := pipe.XLen(ctx, s.cfg.prefix()+"events")
	gaps := pipe.Get(ctx, s.cfg.prefix()+"telemetry_gaps")
	oldest := pipe.XRangeN(ctx, s.cfg.prefix()+"events", "-", "+", 1)
	epoch := pipe.Get(ctx, s.cfg.prefix()+"telemetry_epoch")
	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return h, err
	}
	h.Backlog = backlog.Val()
	h.Gaps, _ = gaps.Int64()
	if len(oldest.Val()) > 0 {
		var at int64
		_, _ = fmt.Sscan(strings.Split(oldest.Val()[0].ID, "-")[0], &at)
		h.OldestLagMS = max(0, time.Now().UnixMilli()-at)
	}
	var sessions []model.PriorityQueueTelemetrySession
	if err = model.DB.WithContext(ctx).Where("pool = ?", s.cfg.Pool).Find(&sessions).Error; err != nil {
		return h, err
	}
	now := time.Now().UnixMilli()
	for _, session := range sessions {
		if h.StartedMS == 0 || session.StartedMS < h.StartedMS {
			h.StartedMS = session.StartedMS
		}
		h.AppDropped += session.Dropped
		h.AppPending += session.Pending
		if session.Epoch != epoch.Val() {
			h.EpochChanges++
		}
		if (session.EndedMS == 0 && session.HeartbeatMS < now-20000) || (session.EndedMS > 0 && session.Pending > 0) {
			h.UncleanSessions++
		}
	}
	if err = model.DB.WithContext(ctx).Model(&model.PriorityQueueEvent{}).Where("pool = ? AND type = ?", s.cfg.Pool, "telemetry_invalid").Count(&h.InvalidEvents).Error; err != nil {
		return h, err
	}
	if h.StartedMS == 0 || h.Gaps > 0 || h.AppDropped > 0 || h.UncleanSessions > 0 || h.EpochChanges > 0 || h.InvalidEvents > 0 {
		h.DataStatus = "incomplete"
	} else if h.Backlog > 0 || h.AppPending > 0 {
		h.DataStatus = "provisional"
	}
	return h, nil
}
