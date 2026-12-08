package admission

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/upstream_pressure"
	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

//go:embed pressure.lua
var pressureSource string

//go:embed pressure_samples.lua
var pressureSamplesSource string
var pressureScript = redis.NewScript(pressureSource)
var pressureSamplesScript = redis.NewScript(pressureSamplesSource)
var pressureWorkers sync.Map
var pressureOwner = uuid.NewString()

var pressureLatencyBounds = []int64{100, 250, 500, 1000, 2000, 5000, 10000, 20000, 30000, 60000, 120000, 300000, 600000, 3600000, 86400000}

type PressureRuntime struct {
	Revision           int64  `json:"revision"`
	Epoch              string `json:"epoch"`
	ModelRevision      int64  `json:"model_revision"`
	Mode               string `json:"mode"`
	Minimum            int    `json:"minimum"`
	Cap                int    `json:"cap"`
	Guard              bool   `json:"guard"`
	ExpiresMS          int64  `json:"expires_ms"`
	Fence              int64  `json:"fence"`
	Owner              string `json:"owner"`
	LeaseUntil         int64  `json:"lease_until"`
	LastChangeMS       int64  `json:"last_change_ms"`
	HealthySinceMS     int64  `json:"healthy_since_ms"`
	Evidence           int64  `json:"evidence"`
	EvidenceAtMS       int64  `json:"evidence_at_ms"`
	OverloadEvidenceMS int64  `json:"overload_evidence_ms"`
	UnhealthyWindows   int    `json:"unhealthy_windows"`
	State              string `json:"state"`
	LastDecision       string `json:"last_decision"`
	OverrideUntilMS    int64  `json:"override_until_ms"`
}

type PressureStratum struct {
	Channel           int     `json:"channel_id"`
	Bucket            int     `json:"length_bucket"`
	Stream            bool    `json:"stream"`
	Started           int64   `json:"started"`
	Completed         int64   `json:"completed"`
	Success           int64   `json:"success"`
	Capacity429       int64   `json:"capacity_429"`
	Unknown429        int64   `json:"unknown_429"`
	Quota429          int64   `json:"quota_429"`
	Upstream5xx       int64   `json:"upstream_5xx"`
	TransportTimeout  int64   `json:"transport_timeout"`
	Errors            int64   `json:"other_errors"`
	UsageCount        int64   `json:"usage_count"`
	OutputTokens      int64   `json:"output_tokens"`
	LatencyHistogram  []int64 `json:"latency_histogram"`
	ProtocolHistogram []int64 `json:"protocol_histogram"`
	ContentHistogram  []int64 `json:"content_histogram"`
	LatencyP95        *int64  `json:"latency_p95_upper_ms"`
	ProtocolP95       *int64  `json:"protocol_p95_upper_ms"`
	ContentP95        *int64  `json:"content_p95_upper_ms"`
	LatencyP99        *int64  `json:"latency_p99_upper_ms"`
	State             string  `json:"state"`
}

type PressureWindow struct {
	Seconds      int               `json:"seconds"`
	Gaps         int64             `json:"gaps"`
	Strata       []PressureStratum `json:"strata"`
	CompletedRPS float64           `json:"success_completions_per_second"`
	OutputTPS    float64           `json:"completed_actual_output_tokens_per_second"`
}

type PressureSnapshot struct {
	Pool                string               `json:"pool"`
	AtMS                int64                `json:"at_ms"`
	ModelRevision       int64                `json:"model_revision"`
	PolicyRevision      int64                `json:"policy_revision"`
	Policy              model.PressurePolicy `json:"policy"`
	Runtime             *PressureRuntime     `json:"runtime,omitempty"`
	StaticCap           int                  `json:"static_cap"`
	EffectiveCap        int                  `json:"effective_cap"`
	Waiting             int64                `json:"waiting"`
	Running             int64                `json:"running"`
	StaleRunning        int64                `json:"stale_running"`
	OldestWaitMS        int64                `json:"oldest_wait_ms"`
	Inflight            int64                `json:"inflight"`
	OldestInflightMS    int64                `json:"oldest_inflight_ms"`
	Evidence            int64                `json:"evidence"`
	EvidenceAtMS        int64                `json:"evidence_at_ms"`
	Fresh               bool                 `json:"fresh"`
	State               string               `json:"state"`
	Reason              string               `json:"reason"`
	BelowCapWithBacklog bool                 `json:"below_cap_with_backlog,omitempty"`
	Fast                PressureWindow       `json:"fast"`
	Slow                PressureWindow       `json:"slow"`
	HistogramUpperMS    []int64              `json:"histogram_upper_ms"`
}

type pressureWorker struct {
	scheduler *Scheduler
	epoch     string
	events    chan upstream_pressure.Event
	gaps      atomic.Int64
	cancel    context.CancelFunc
	done      chan struct{}
}

func (w *pressureWorker) enqueue(e upstream_pressure.Event) {
	select {
	case w.events <- e:
	default:
		w.gaps.Add(1)
	}
}

func (w *pressureWorker) run(ctx context.Context) {
	defer close(w.done)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		var raw []byte
		select {
		case <-ctx.Done():
			return
		case e := <-w.events:
			raw, _ = common.Marshal(e)
		case <-ticker.C:
		}
		gap := w.gaps.Swap(0)
		call, cancel := context.WithTimeout(ctx, time.Second)
		if len(raw) > 0 {
			var event upstream_pressure.Event
			if common.Unmarshal(raw, &event) == nil {
				event.Epoch = w.epoch
				raw, _ = common.Marshal(event)
			}
		}
		err := pressureSamplesScript.Run(call, w.scheduler.client, []string{w.scheduler.cfg.prefix()}, pressureOwner, gap, string(raw), w.epoch).Err()
		cancel()
		if err != nil {
			w.gaps.Add(gap + 1)
		}
	}
}

func (s *Scheduler) pressureCommand(ctx context.Context, action string, args ...any) (*PressureRuntime, error) {
	values := []any{action, string(s.configJSON)}
	values = append(values, args...)
	raw, err := pressureScript.Run(ctx, s.client, []string{s.cfg.prefix()}, values...).Text()
	if err != nil {
		return nil, err
	}
	if raw == "" {
		return nil, nil
	}
	var state PressureRuntime
	if err = common.UnmarshalJsonStr(raw, &state); err != nil {
		return nil, err
	}
	return &state, nil
}

// SyncPressurePolicy leaves the SQL desired revision visible if Redis fails.
func (s *Scheduler) SyncPressurePolicy(ctx context.Context, row model.PriorityQueuePressurePolicy, decisionID string) (*PressureRuntime, error) {
	raw, err := common.Marshal(row)
	if err != nil {
		return nil, err
	}
	state, err := s.pressureCommand(ctx, "configure", string(raw), decisionID)
	if err == nil && state != nil && state.LastDecision != "" {
		err = model.DB.WithContext(ctx).Model(&model.PriorityQueuePressureDecision{}).Where("id = ? AND state = ?", state.LastDecision, "proposed").Update("state", "applied").Error
	}
	return state, err
}

// PressureStatus is read-only: no leases, cleanup, initialization or sampling.
func (s *Scheduler) PressureStatus(ctx context.Context) (*PressureSnapshot, error) {
	row, p, err := model.LoadPressurePolicy(ctx, s.Pool())
	if errors.Is(err, gorm.ErrRecordNotFound) {
		p = model.DefaultPressurePolicy(s.cfg.ModelRevision, s.cfg.MaxRunning)
	} else if err != nil {
		return nil, err
	}
	state, err := s.pressureCommand(ctx, "read")
	if err != nil {
		return nil, err
	}
	values, err := s.step(ctx, "inspect", "", "", Request{})
	if err != nil {
		return nil, err
	}
	now := values[3]
	snapshot := &PressureSnapshot{Pool: s.Pool(), AtMS: now, ModelRevision: s.cfg.ModelRevision, PolicyRevision: row.Revision, Policy: p, Runtime: state, StaticCap: s.cfg.MaxRunning, EffectiveCap: s.cfg.MaxRunning, Waiting: values[0], Running: values[1], StaleRunning: values[2], State: "unknown", HistogramUpperMS: pressureLatencyBounds}
	if state != nil && state.Guard && state.ModelRevision == s.cfg.ModelRevision {
		snapshot.EffectiveCap = min(snapshot.StaticCap, state.Minimum)
		if state.ExpiresMS > now {
			snapshot.EffectiveCap = min(snapshot.StaticCap, state.Cap)
		}
		if state.OverrideUntilMS > 0 && state.OverrideUntilMS <= now {
			snapshot.EffectiveCap = min(snapshot.EffectiveCap, state.Minimum, state.Cap)
		}
	} else if p.Mode == "enforce" {
		snapshot.EffectiveCap = min(snapshot.StaticCap, p.MinRunning)
	}
	root := s.cfg.prefix() + "pressure:" + func() string {
		if state != nil {
			return state.Epoch + ":"
		}
		return "none:"
	}()
	pipe := s.client.Pipeline()
	workers := pipe.HGetAll(ctx, root+"workers")
	inflight := pipe.ZCard(ctx, root+"inflight")
	oldest := pipe.ZRangeWithScores(ctx, root+"inflight", 0, 0)
	queueOldest := pipe.ZRange(ctx, s.cfg.prefix()+"queue", 0, 0)
	commands := make([]*redis.StringStringMapCmd, 30)
	// Closed ten-second buckets only: every evaluation has an explicit boundary.
	boundary := now / 10000 * 10000
	for i := range commands {
		commands[i] = pipe.HGetAll(ctx, root+strconv.FormatInt(boundary-int64(i+1)*10000, 10))
	}
	_, err = pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	snapshot.Inflight = inflight.Val()
	if len(oldest.Val()) > 0 {
		snapshot.OldestInflightMS = max(int64(0), now-int64(oldest.Val()[0].Score))
	}
	if len(queueOldest.Val()) > 0 {
		raw, err := s.client.HGet(ctx, s.cfg.prefix()+"meta", queueOldest.Val()[0]).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, err
		}
		var m struct {
			Enqueued int64 `json:"enqueued"`
		}
		if err == nil && common.UnmarshalJsonStr(raw, &m) == nil {
			snapshot.OldestWaitMS = max(int64(0), now-m.Enqueued)
		}
	}
	snapshot.Fresh = len(workers.Val()) > 0
	for _, value := range workers.Val() {
		last, err := strconv.ParseInt(value, 10, 64)
		if err != nil || now-last > 15000 {
			snapshot.Fresh = false
		}
	}
	snapshot.Fast = pressureAggregate(commands[:6], 60, p)
	snapshot.Slow = pressureAggregate(commands, 300, p)
	for i, command := range commands {
		fields := command.Val()
		n, _ := strconv.ParseInt(fields["evidence"], 10, 64)
		snapshot.Evidence += n
		if n > 0 {
			bucketAt := boundary - int64(i+1)*10000
			snapshot.EvidenceAtMS = max(snapshot.EvidenceAtMS, bucketAt)
		}
	}
	if snapshot.Fast.Gaps > 0 || snapshot.Slow.Gaps > 0 {
		snapshot.Fresh = false
	}
	snapshot.State, snapshot.Reason, snapshot.BelowCapWithBacklog = classifyPressure(snapshot, p)
	return snapshot, nil
}

func pressureAggregate(commands []*redis.StringStringMapCmd, seconds int, p model.PressurePolicy) PressureWindow {
	window := PressureWindow{Seconds: seconds, Strata: []PressureStratum{}}
	groups := map[string]*PressureStratum{}
	for _, command := range commands {
		for field, raw := range command.Val() {
			n, _ := strconv.ParseInt(raw, 10, 64)
			if field == "gaps" {
				window.Gaps += n
				continue
			}
			parts := strings.Split(field, ":")
			if len(parts) < 4 {
				continue
			}
			key := strings.Join(parts[:3], ":")
			g := groups[key]
			if g == nil {
				channel, _ := strconv.Atoi(parts[0])
				bucket, _ := strconv.Atoi(parts[1])
				g = &PressureStratum{Channel: channel, Bucket: bucket, Stream: parts[2] == "true", LatencyHistogram: make([]int64, 16), ProtocolHistogram: make([]int64, 16), ContentHistogram: make([]int64, 16), State: "unknown"}
				groups[key] = g
			}
			switch parts[3] {
			case "started":
				g.Started += n
			case "completed":
				g.Completed += n
			case "success":
				g.Success += n
			case "capacity_429":
				g.Capacity429 += n
			case "unknown_429":
				g.Unknown429 += n
			case "quota_429":
				g.Quota429 += n
			case "upstream_5xx":
				g.Upstream5xx += n
			case "transport_timeout":
				g.TransportTimeout += n
			case "protocol_error", "transport_error", "stream_error", "upstream_error":
				g.Errors += n
			case "output_tokens":
				g.OutputTokens += n
			case "usage_count":
				g.UsageCount += n
			case "latency", "protocol", "content":
				if len(parts) != 5 {
					continue
				}
				bin, _ := strconv.Atoi(parts[4])
				if bin < 1 || bin > 16 {
					continue
				}
				switch parts[3] {
				case "latency":
					g.LatencyHistogram[bin-1] += n
				case "protocol":
					g.ProtocolHistogram[bin-1] += n
				case "content":
					g.ContentHistogram[bin-1] += n
				}
			}
		}
	}
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		g := groups[key]
		g.LatencyP95 = pressureQuantile(g.LatencyHistogram, 95, p.MinSamples)
		g.ProtocolP95 = pressureQuantile(g.ProtocolHistogram, 95, p.MinSamples)
		g.ContentP95 = pressureQuantile(g.ContentHistogram, 95, p.MinSamples)
		g.LatencyP99 = pressureQuantile(g.LatencyHistogram, 99, 200)
		if g.Completed >= p.MinSamples {
			g.State = "healthy"
			switch {
			case g.Capacity429 >= p.Capacity429Min && float64(g.Capacity429)/float64(g.Completed) >= p.Capacity429Ratio:
				g.State = "overloaded"
			case g.Success*100 < g.Completed*99:
				g.State = "strained"
			default:
				latency := g.LatencyP95
				if g.Stream {
					latency = g.ContentP95
				}
				if latency == nil {
					g.State = "unknown"
				} else if g.Bucket >= 0 && g.Bucket < len(p.SLOMS) && p.SLOMS[g.Bucket] > 0 && *latency > p.SLOMS[g.Bucket] {
					g.State = "strained"
				}
			}
		}
		window.CompletedRPS += float64(g.Success) / float64(seconds)
		window.OutputTPS += float64(g.OutputTokens) / float64(seconds)
		window.Strata = append(window.Strata, *g)
	}
	return window
}

func pressureQuantile(hist []int64, percent int64, minimum int64) *int64 {
	var total int64
	for _, n := range hist {
		total += n
	}
	if total < minimum {
		return nil
	}
	var cumulative int64
	for i, n := range hist {
		cumulative += n
		if cumulative*100 >= total*percent {
			if i >= len(pressureLatencyBounds) {
				return nil
			}
			value := pressureLatencyBounds[i]
			return &value
		}
	}
	return nil
}

func classifyPressure(s *PressureSnapshot, p model.PressurePolicy) (string, string, bool) {
	if !s.Fresh {
		return "unknown", "sampling missing, stale worker or recent telemetry gap", false
	}
	if len(s.Fast.Strata) == 0 {
		return "unknown", "no completed samples in closed window", false
	}
	allHealthy, allOverloaded, allPressureWithBacklog := true, true, true
	belowCap := 0 < s.Running && s.Running < int64(s.EffectiveCap)
	for _, g := range s.Fast.Strata {
		state := g.State
		// Latency alone is insufficient. Compare within length/stream and require
		// both baseline regression and reserved-capacity/inflight pressure.
		latency := g.LatencyP95
		if g.Stream {
			latency = g.ContentP95
		}
		latencyPressure := state == "strained" && latency != nil &&
			g.Bucket >= 0 && g.Bucket < len(p.BaselineP95MS) && g.Bucket < len(p.SLOMS) &&
			p.BaselineP95MS[g.Bucket] > 0 && p.SLOMS[g.Bucket] > 0 &&
			*latency > 2*p.BaselineP95MS[g.Bucket] && *latency > p.SLOMS[g.Bucket] &&
			s.OldestInflightMS > p.SLOMS[g.Bucket] && s.Waiting > 0
		if latencyPressure && s.Running >= int64(s.EffectiveCap) {
			state = "overloaded"
		}
		allHealthy = allHealthy && state == "healthy"
		allOverloaded = allOverloaded && state == "overloaded"
		allPressureWithBacklog = allPressureWithBacklog && (state == "overloaded" || latencyPressure)
	}
	if allOverloaded {
		return "overloaded", "all observed channels have sufficient capacity evidence", false
	}
	if belowCap && allPressureWithBacklog {
		return "strained", "latency and backlog pressure persist while running count is below cap", true
	}
	if allHealthy {
		// Missing usage does not invent throughput. Missing content blocks healthy
		// stream status; in-flight ages prevent completed-only survivor bias.
		for _, g := range s.Fast.Strata {
			if g.Bucket >= 0 && g.Bucket < len(p.SLOMS) && p.SLOMS[g.Bucket] > 0 && s.OldestInflightMS > p.SLOMS[g.Bucket] {
				return "strained", "unfinished attempt exceeds latency target", false
			}
		}
		return "healthy", "fresh sufficient samples meet configured targets", false
	}
	return "strained", "sparse, degraded or divergent channel/length strata; hold shared capacity", false
}

// ReconcilePressure runs every five seconds. SQL is never on the request's
// sampling path; only the lease holder may persist and publish control actions.
func (s *Scheduler) ReconcilePressure(ctx context.Context) error {
	row, p, err := model.LoadPressurePolicy(ctx, s.Pool())
	if errors.Is(err, gorm.ErrRecordNotFound) {
		s.stopPressureWorker("")
		return nil
	}
	if err != nil {
		return err
	}
	if !s.Serving() || s.cfg.ModelName == "" || p.ModelRevision != s.cfg.ModelRevision {
		s.stopPressureWorker("")
		return nil
	}
	var proposed model.PriorityQueuePressureDecision
	// Recover a policy committed before a crash/Redis outage without inventing a
	// second audit operation or changing the desired epoch.
	err = model.DB.WithContext(ctx).Where("pool = ? AND policy_revision = ? AND kind = ?", s.Pool(), row.Revision, "policy").First(&proposed).Error
	if err != nil {
		return err
	}
	runtime, err := s.SyncPressurePolicy(ctx, row, proposed.ID)
	if err != nil {
		return err
	}
	if p.Mode != "off" {
		s.ensurePressureWorker(ctx, row.Epoch)
	} else {
		s.stopPressureWorker("")
	}
	runtime, err = s.pressureCommand(ctx, "lease", row.Revision, row.Epoch, pressureOwner)
	if err != nil || runtime == nil {
		return err
	}
	if runtime.LastDecision != "" {
		result := model.DB.WithContext(ctx).Model(&model.PriorityQueuePressureDecision{}).Where("id = ? AND pool = ?", runtime.LastDecision, s.Pool()).Update("state", "applied")
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return errors.New("runtime decision audit is missing")
		}
	}
	snapshot, err := s.PressureStatus(ctx)
	if err != nil {
		return err
	}
	// Persist minute snapshots for descriptive reports, using Redis time and an
	// idempotent key. Any SQL fault pauses new automatic control publications.
	raw, err := common.Marshal(snapshot)
	if err != nil {
		return err
	}
	rollup := model.PriorityQueuePressureRollup{ID: fmt.Sprintf("%s:%d:%d", s.Pool(), row.Revision, snapshot.AtMS/60000), Pool: s.Pool(), AtMS: snapshot.AtMS, PolicyRevision: row.Revision, Snapshot: string(raw)}
	if err = model.DB.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&rollup).Error; err != nil {
		return err
	}
	if p.Mode == "off" {
		return nil
	}
	next := EvaluatePressure(*runtime, *snapshot, p)
	if next.Cap == runtime.Cap && (next.Kind == "hold" || next.Kind == "observe") {
		return s.checkpointPressure(ctx, row, *runtime, next)
	}
	return s.publishPressure(ctx, row, *runtime, next, 0)
}

type pressureAction struct {
	ID                 string `json:"id"`
	Previous           string `json:"previous"`
	Owner              string `json:"owner"`
	Fence              int64  `json:"fence"`
	Cap                int    `json:"cap"`
	Kind               string `json:"kind"`
	State              string `json:"state"`
	Evidence           int64  `json:"evidence"`
	EvidenceAtMS       int64  `json:"evidence_at_ms"`
	OverloadEvidenceMS int64  `json:"overload_evidence_ms"`
	HealthySinceMS     int64  `json:"healthy_since_ms"`
	UnhealthyWindows   int    `json:"unhealthy_windows"`
	TelemetryFresh     bool   `json:"telemetry_fresh"`
	ManualOverride     bool   `json:"manual_override,omitempty"`
	DurationSeconds    int    `json:"duration_seconds"`
	Reason             string `json:"reason"`
}

// EvaluatePressure consumes each closed bucket once. The overload confirmation
// anchor is separate from the latest evidence watermark: intermediate ten-second
// buckets must not postpone the next independent sixty-second confirmation.
func EvaluatePressure(runtime PressureRuntime, s PressureSnapshot, p model.PressurePolicy) pressureAction {
	a := pressureAction{
		ID: uuid.NewString(), Previous: runtime.LastDecision, Owner: pressureOwner, Fence: runtime.Fence,
		Cap: runtime.Cap, Kind: "hold", State: s.State, Reason: s.Reason, TelemetryFresh: s.Fresh,
		Evidence: runtime.Evidence, EvidenceAtMS: runtime.EvidenceAtMS,
		OverloadEvidenceMS: runtime.OverloadEvidenceMS,
		HealthySinceMS:     runtime.HealthySinceMS, UnhealthyWindows: runtime.UnhealthyWindows,
	}
	if p.Mode != "enforce" {
		a.Kind = "observe"
	}
	fresh := s.EvidenceAtMS > runtime.EvidenceAtMS
	if fresh {
		a.Evidence = s.Evidence
		a.EvidenceAtMS = s.EvidenceAtMS
	}
	if runtime.OverrideUntilMS > s.AtMS {
		// A new fenced writer can renew the runtime of an existing audit decision.
		a.ManualOverride = true
		a.TelemetryFresh = true // Explicit manual control remains live while its controller holds the lease.
		a.State = "paused"
		a.HealthySinceMS, a.OverloadEvidenceMS, a.UnhealthyWindows = 0, 0, 0
		a.Reason = "manual override active; automatic capacity changes paused"
		return a
	}
	// Expired capacity or a finished override starts again at the safe fallback.
	// Never spend pre-expiry health evidence to expand on this same evaluation.
	if runtime.ExpiresMS <= s.AtMS || (runtime.OverrideUntilMS > 0 && runtime.OverrideUntilMS <= s.AtMS) {
		a.Cap = min(a.Cap, runtime.Minimum)
		a.HealthySinceMS, a.OverloadEvidenceMS, a.UnhealthyWindows = 0, 0, 0
		a.Reason = "runtime or manual override expired; resume from fallback with new evidence"
		return a
	}
	if !s.Fresh || s.AtMS-s.EvidenceAtMS > 60000 || (fresh && runtime.EvidenceAtMS > 0 && s.EvidenceAtMS-runtime.EvidenceAtMS > 60000) {
		a.HealthySinceMS, a.OverloadEvidenceMS, a.UnhealthyWindows = 0, 0, 0
		a.State = "unknown"
		a.Reason = "telemetry stale or evidence interrupted; restart confirmation without raising capacity"
		return a
	}
	// A backlog with sustained latency pressure may briefly have an open slot
	// between release and dispatch. Keep existing evidence for at most two fast
	// windows, but only fully overloaded samples can confirm or reduce capacity.
	if a.OverloadEvidenceMS > 0 && s.EvidenceAtMS-a.OverloadEvidenceMS >= 120000 ||
		s.State != "overloaded" && !(s.State == "strained" && s.BelowCapWithBacklog) {
		a.OverloadEvidenceMS, a.UnhealthyWindows = 0, 0
	}
	if s.State != "healthy" {
		a.HealthySinceMS = 0
	}
	if !fresh {
		return a
	}
	switch s.State {
	case "overloaded":
		if a.OverloadEvidenceMS == 0 {
			a.OverloadEvidenceMS = s.EvidenceAtMS
			a.UnhealthyWindows = 1
		} else if s.EvidenceAtMS-a.OverloadEvidenceMS >= 60000 {
			a.OverloadEvidenceMS = s.EvidenceAtMS
			a.UnhealthyWindows++
		}
		a.Reason = "overload observed; require independent 60-second confirmation and cooldown"
		if p.Mode == "enforce" && a.UnhealthyWindows >= 2 && s.AtMS-runtime.LastChangeMS >= int64(max(60, p.CooldownSeconds))*1000 {
			nextCap := min(a.Cap, max(runtime.Minimum, a.Cap*80/100))
			if nextCap < a.Cap {
				a.Cap, a.Kind = nextCap, "decrease"
				a.OverloadEvidenceMS, a.UnhealthyWindows = s.EvidenceAtMS, 1
				a.Reason = "persistent overload confirmed across disjoint 60-second windows; reduce cap by 20%"
			}
		}
	case "healthy":
		slowHealthy := len(s.Slow.Strata) > 0
		for _, g := range s.Slow.Strata {
			slowHealthy = slowHealthy && g.State == "healthy"
		}
		margin := len(s.Fast.Strata) > 0
		for _, g := range s.Fast.Strata {
			v := g.LatencyP95
			if g.Stream {
				v = g.ContentP95
			}
			if g.Bucket < 0 || g.Bucket >= len(p.SLOMS) || p.SLOMS[g.Bucket] <= 0 || v == nil || *v*5 > p.SLOMS[g.Bucket]*4 {
				margin = false
			}
		}
		if !slowHealthy || !margin {
			a.HealthySinceMS = 0
			a.Reason = "hold capacity until slow-window health and 20% latency headroom are continuous"
			return a
		}
		if a.HealthySinceMS == 0 {
			a.HealthySinceMS = s.AtMS
		}
		a.Reason = "healthy with latency headroom; await sustained health, queued demand and cooldown"
		if p.Mode == "enforce" && s.Waiting > 0 && s.AtMS-a.HealthySinceMS >= int64(p.HealthySeconds)*1000 && s.AtMS-runtime.LastChangeMS >= int64(p.CooldownSeconds)*1000 {
			nextCap := min(s.StaticCap, a.Cap+1)
			if nextCap > a.Cap {
				a.Cap, a.Kind = nextCap, "increase"
				a.HealthySinceMS = s.AtMS
				a.Reason = "sustained healthy evidence, latency headroom and queued demand; add one slot"
			}
		}
	}
	return a
}

func (s *Scheduler) publishPressure(ctx context.Context, row model.PriorityQueuePressurePolicy, runtime PressureRuntime, a pressureAction, actor int) error {
	raw, err := common.Marshal(a)
	if err != nil {
		return err
	}
	record := model.PriorityQueuePressureDecision{ID: a.ID, Pool: s.Pool(), PolicyRevision: row.Revision, ModelRevision: s.cfg.ModelRevision, Kind: a.Kind, State: "proposed", FromCap: runtime.Cap, ToCap: a.Cap, Reason: a.Reason, Evidence: string(raw), ActorID: actor, CreatedAtMS: time.Now().UnixMilli()}
	if err = model.DB.WithContext(ctx).Create(&record).Error; err != nil {
		return err
	}
	_, err = s.pressureCommand(ctx, "apply", row.Revision, row.Epoch, string(raw))
	state := "applied"
	if err != nil {
		// Redis may have applied the command while the reply was lost. Reconcile
		// by reading the idempotency marker before classifying the SQL audit.
		checkCtx, cancel := context.WithTimeout(ctx, time.Second)
		applied, checkErr := s.pressureCommand(checkCtx, "read")
		cancel()
		if checkErr == nil && applied != nil && applied.LastDecision == a.ID {
			err = nil
		} else if checkErr != nil {
			return fmt.Errorf("pressure decision outcome uncertain; audit remains proposed: %w", err)
		} else {
			state = "rejected"
		}
	}
	updateErr := model.DB.WithContext(ctx).Model(&model.PriorityQueuePressureDecision{}).Where("id = ?", a.ID).Update("state", state).Error
	if err != nil {
		return err
	}
	return updateErr
}

func (s *Scheduler) checkpointPressure(ctx context.Context, row model.PriorityQueuePressurePolicy, runtime PressureRuntime, a pressureAction) error {
	raw, err := common.Marshal(a)
	if err != nil {
		return err
	}
	_, err = s.pressureCommand(ctx, "checkpoint", row.Revision, row.Epoch, string(raw))
	return err
}

func (s *Scheduler) OverridePressure(ctx context.Context, expected int64, cap, seconds, actor int, reason string) error {
	reason = strings.TrimSpace(reason)
	if cap < 1 || cap > s.cfg.MaxRunning || seconds < 15 || seconds > 3600 || reason == "" || len(reason) > 500 {
		return errors.New("cap 1..static, duration_seconds 15..3600 and reason required")
	}
	row, _, err := model.LoadPressurePolicy(ctx, s.Pool())
	if err != nil {
		return err
	}
	if expected != row.Revision {
		return model.ErrQueueRevisionConflict
	}
	// A manual actor participates in the same fenced lease protocol, never
	// overwrites a live controller's lease or a newer policy publication.
	owner := uuid.NewString()
	runtime, err := s.pressureCommand(ctx, "manual_lease", row.Revision, row.Epoch, owner)
	if err != nil {
		return err
	}
	if runtime == nil {
		return errors.New("pressure controller lease busy; retry after ten seconds")
	}
	if cap < runtime.Minimum {
		return fmt.Errorf("override cap must be at least fallback %d", runtime.Minimum)
	}
	a := pressureAction{ID: uuid.NewString(), Previous: runtime.LastDecision, Owner: owner, Fence: runtime.Fence, Cap: cap, Kind: "override", State: "paused", Evidence: runtime.Evidence, DurationSeconds: seconds, Reason: reason}
	return s.publishPressure(ctx, row, *runtime, a, actor)
}

func stopPressureWorkers() {
	pressureWorkers.Range(func(key, value any) bool {
		upstream_pressure.Unregister(key.(string))
		w := value.(*pressureWorker)
		w.cancel()
		<-w.done
		pressureWorkers.Delete(key)
		return true
	})
}

func (s *Scheduler) ensurePressureWorker(parent context.Context, epoch string) {
	if value, ok := pressureWorkers.Load(s.Pool()); ok {
		worker := value.(*pressureWorker)
		if worker.epoch == epoch {
			return
		}
		s.stopPressureWorker(epoch)
	}
	workerCtx, cancel := context.WithCancel(parent)
	worker := &pressureWorker{scheduler: s, epoch: epoch, events: make(chan upstream_pressure.Event, 1024), cancel: cancel, done: make(chan struct{})}
	if _, loaded := pressureWorkers.LoadOrStore(s.Pool(), worker); loaded {
		cancel()
		return
	}
	upstream_pressure.Register(s.Pool(), worker.enqueue)
	go worker.run(workerCtx)
}

func (s *Scheduler) stopPressureWorker(nextEpoch string) {
	value, ok := pressureWorkers.Load(s.Pool())
	if !ok {
		return
	}
	worker := value.(*pressureWorker)
	if nextEpoch != "" && worker.epoch == nextEpoch {
		return
	}
	if pressureWorkers.CompareAndDelete(s.Pool(), worker) {
		upstream_pressure.Unregister(s.Pool())
		worker.cancel()
		<-worker.done
	}
}
