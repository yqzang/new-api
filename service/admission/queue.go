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
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
)

var (
	ErrQueueFull       = errors.New("priority queue is full")
	ErrKeyLimit        = errors.New("priority queue key or user waiting limit reached")
	ErrQueueTimeout    = errors.New("priority queue wait timed out")
	ErrPolicyMismatch  = errors.New("priority queue configuration differs between instances")
	ErrModelDraining   = errors.New("model queue configuration is draining; retry later")
	ErrLeaseLost       = errors.New("priority queue lease lost")
	ErrContextCapacity = errors.New("request exceeds model queue input character capacity")
	ErrModelBusy       = errors.New("model queue is busy")
)

//go:embed scheduler.lua
var schedulerSource string
var schedulerScript = redis.NewScript(schedulerSource)

// Scheduler holds no per-instance scheduling state. All capacity decisions are atomic in Redis.
type Scheduler struct {
	cfg                 Config
	client              *redis.Client
	configJSON          []byte
	policy              string
	pressureRequirement string
}

type Request struct {
	Priority        int
	Characters      int
	TokenID         int
	UserID          int
	ID              string
	RequestID       string
	Rank            bool
	AttemptRecorded bool
	TryOnly         bool // Atomically admit only if idle; never enqueue on busy.
}

type Progress struct {
	State           string `json:"state"`
	Position        int64  `json:"position,omitempty"`
	WaitMS          int64  `json:"wait_ms"`
	EstimatedWaitMS *int64 `json:"estimated_wait_ms,omitempty"`
	EstimateSource  string `json:"estimate_source,omitempty"`
}

type Permit struct {
	scheduler *Scheduler
	id        string
	ctx       context.Context
	cancel    context.CancelFunc
	stop      chan struct{}
	done      chan struct{}
	once      sync.Once
	Bypass    bool
	Wait      time.Duration
}

func Current() (*Scheduler, error) {
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}
	if !common.RedisEnabled || common.RDB == nil {
		return nil, errors.New("priority queue requires Redis")
	}
	return New(cfg, common.RDB), nil
}

func New(cfg Config, client *redis.Client) *Scheduler {
	data, _ := common.Marshal(cfg)
	return &Scheduler{cfg: cfg, client: client, configJSON: data, policy: cfg.fingerprint()}
}

// step is also the protocol boundary tested against Redis. Every call has a bounded I/O deadline.
func (s *Scheduler) step(ctx context.Context, action, id, parameter string, request Request) ([]int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	defaultPolicy, _ := common.Marshal(model.DefaultQueuePolicy())
	result, err := schedulerScript.Run(ctx, s.client, []string{s.cfg.prefix()}, string(s.configJSON), action, id, parameter, request.Priority, s.cfg.LengthBucket(request.Characters), request.TokenID, request.UserID, string(defaultPolicy), request.Characters, request.RequestID, strconv.FormatBool(request.Rank), strconv.FormatBool(request.AttemptRecorded), uuid.NewString(), s.pressureRequirement).Slice()
	if err != nil {
		return nil, fmt.Errorf("priority queue Redis operation: %w", err)
	}
	if len(result) != 4 {
		return nil, errors.New("invalid priority queue response")
	}
	values := make([]int64, 4)
	for i, value := range result {
		n, ok := value.(int64)
		if !ok {
			return nil, errors.New("invalid priority queue result type")
		}
		values[i] = n
	}
	return values, nil
}

func (s *Scheduler) Acquire(ctx context.Context, request Request, feedback func(Progress) error) (*Permit, error) {
	if request.Priority < 0 || request.Priority > 100 {
		return nil, errors.New("queue priority must be between 0 and 100")
	}
	id := request.ID
	if id == "" {
		id = uuid.NewString()
	}
	if request.Characters < 0 || len(request.RequestID) > 128 {
		return nil, errors.New("invalid queue metadata")
	}
	admitted := false
	outcome := "scheduler_error"
	waitCtx, cancelWait := context.WithTimeout(ctx, time.Duration(s.cfg.MaxWaitSeconds)*time.Second)
	defer cancelWait()
	// A timed-out Redis reply may already have granted a permit. Cancel cleans both states.
	defer func() {
		if !admitted {
			if ctx.Err() != nil {
				outcome = "client_cancelled"
			} else if waitCtx.Err() != nil {
				outcome = "queue_timeout"
			}
			s.cancelAdmission(id, outcome)
		}
	}()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	action := "enqueue"
	if request.TryOnly {
		action = "try_enqueue"
	}
	var lastFeedback time.Time
	for {
		if err := waitCtx.Err(); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			s.cancelAdmission(id, "queue_timeout")
			return nil, ErrQueueTimeout
		}
		request.Rank = feedback != nil && (lastFeedback.IsZero() || time.Since(lastFeedback) >= 5*time.Second)
		result, err := s.step(waitCtx, action, id, s.policy, request)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if waitCtx.Err() != nil {
				return nil, ErrQueueTimeout
			}
			return nil, err
		}
		action = "poll"
		switch result[0] {
		case -9:
			return nil, ErrContextCapacity
		case -8:
			return nil, ErrModelBusy
		case -1:
			return nil, ErrQueueFull
		case -2:
			return nil, ErrKeyLimit
		case -3:
			return nil, ErrQueueTimeout
		case -4:
			return nil, ErrPolicyMismatch
		case -6:
			return nil, ErrLeaseLost
		case -7:
			return nil, ErrModelDraining
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		progress := Progress{State: "waiting", Position: result[1], WaitMS: result[2]}
		if result[0] == 1 || result[0] == 2 {
			progress.State = "admitted"
			if feedback != nil && result[0] == 1 {
				if err := feedback(progress); err != nil {
					outcome = "client_cancelled"
					return nil, err
				}
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			permitCtx, cancel := context.WithCancel(ctx)
			permit := &Permit{Bypass: result[0] == 2, scheduler: s, id: id, ctx: permitCtx, cancel: cancel, stop: make(chan struct{}), done: make(chan struct{}), Wait: time.Duration(result[2]) * time.Millisecond}
			admitted = true
			go permit.renew()
			return permit, nil
		}
		if feedback != nil && (lastFeedback.IsZero() || time.Since(lastFeedback) >= 5*time.Second) {
			// Current position and observed slot duration yield an advisory estimate, not a countdown.
			if estimate := s.estimateWait(waitCtx, progress.Position, result[3]); progress.Position > 0 && estimate != nil {
				progress.EstimatedWaitMS = estimate
				progress.EstimateSource = "recent_slot_duration"
			}
			if err := feedback(progress); err != nil {
				outcome = "client_cancelled"
				return nil, err
			}
			lastFeedback = time.Now()
		}
		select {
		case <-waitCtx.Done():
		case <-ticker.C:
		}
	}
}

// estimateWait reads four aggregate counters, never the full statistics or request metadata.
// Position and observed occupied-slot time are advisory; new arrivals can change the estimate.
func (s *Scheduler) estimateWait(ctx context.Context, position, nowMS int64) *int64 {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	pipe := s.client.Pipeline()
	commands := make([]*redis.SliceCmd, 0, 2)
	for i := int64(0); i < 2; i++ {
		commands = append(commands, pipe.HMGet(ctx, s.cfg.prefix()+"stats:"+strconv.FormatInt(nowMS/3600000-i, 10), "service_count", "service_ms"))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil
	}
	var count, elapsed int64
	for _, command := range commands {
		values := command.Val()
		for i, value := range values {
			if value == nil {
				continue
			}
			n, err := strconv.ParseInt(fmt.Sprint(value), 10, 64)
			if err != nil {
				return nil
			}
			if i == 0 {
				count += n
			} else {
				elapsed += n
			}
		}
	}
	if count < 5 {
		return nil
	}
	estimate := ((position + int64(s.cfg.MaxRunning) - 1) / int64(s.cfg.MaxRunning)) * elapsed / count
	return &estimate
}

func (s *Scheduler) cancelAdmission(id, outcome string) {
	if _, err := s.step(context.Background(), "cancel", id, outcome, Request{}); err != nil {
		common.SysError("priority queue cancellation failed (lease cleanup will remove waiting entries): " + err.Error())
	}
}

func (p *Permit) Context() context.Context { return p.ctx }
func (p *Permit) ID() string               { return p.id }
func (p *Permit) Pool() string             { return p.scheduler.Pool() }

func (p *Permit) Release() {
	if p == nil {
		return
	}
	p.once.Do(func() {
		close(p.stop)
		<-p.done
		if _, err := p.scheduler.step(context.Background(), "release", p.id, "", Request{}); err != nil {
			common.SysError("priority queue release failed; stale running permit requires review: " + err.Error())
		}
		p.cancel()
	})
}

func (p *Permit) renew() {
	defer close(p.done)
	ticker := time.NewTicker(p.scheduler.cfg.lease() / 3)
	defer ticker.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-ticker.C:
			result, err := p.scheduler.step(context.Background(), "renew", p.id, p.scheduler.policy, Request{})
			if err != nil || result[0] != 1 {
				common.SysError("priority queue running lease lost; cancelling upstream request: " + p.id)
				p.cancel()
				return
			}
		}
	}
}

// Reclaim only removes an expired running permit. Callers must first confirm upstream work stopped.
func (s *Scheduler) Reclaim(ctx context.Context, id string) error {
	result, err := s.step(ctx, "reclaim", id, "", Request{})
	if err != nil {
		return err
	}
	if result[0] == -5 {
		return errors.New("running permit is not stale")
	}
	return nil
}

type StalePermit struct {
	ID               string `json:"id"`
	LeaseExpiredAtMS int64  `json:"lease_expired_at_ms"`
}

type WaitStat struct {
	Priority     int     `json:"priority"`
	LengthBucket int     `json:"length_bucket"`
	Outcome      string  `json:"outcome"`
	Count        int64   `json:"count"`
	WaitMS       int64   `json:"wait_ms"`
	Histogram    []int64 `json:"histogram"`
}

type Statistics struct {
	Policy           model.QueuePolicy `json:"policy"`
	Config           Config            `json:"config"`
	Waiting          int64             `json:"waiting"`
	Running          int64             `json:"running"`
	StaleRunning     int64             `json:"stale_running"`
	ServiceCount     int64             `json:"service_count"`
	ServiceMS        int64             `json:"service_ms"`
	Samples          []WaitStat        `json:"samples"`
	StalePermits     []StalePermit     `json:"stale_permits"`
	HistogramUpperMS []int64           `json:"histogram_upper_ms"`
	UpdatedAtMS      int64             `json:"updated_at_ms"`
}

func (s *Scheduler) Stats(ctx context.Context, hours int) (*Statistics, error) {
	if hours < 1 || hours > 168 {
		return nil, errors.New("hours must be between 1 and 168")
	}
	result, err := s.step(ctx, "inspect", "", s.policy, Request{})
	if err != nil {
		return nil, err
	}
	if result[0] == -4 {
		return nil, ErrPolicyMismatch
	}
	stats := &Statistics{Config: s.cfg, Waiting: result[0], Running: result[1], StaleRunning: result[2], UpdatedAtMS: result[3], Samples: []WaitStat{}, StalePermits: []StalePermit{}, HistogramUpperMS: []int64{100, 500, 1000, 2000, 5000, 10000, 30000, 60000, 120000, 300000, 600000}}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	policyRaw, policyErr := s.client.Get(ctx, s.cfg.prefix()+"dynamic_policy").Result()
	if policyErr == nil {
		_ = common.UnmarshalJsonStr(policyRaw, &stats.Policy)
	}
	pipe := s.client.Pipeline()
	commands := make([]*redis.StringStringMapCmd, 0, hours)
	for i := 0; i < hours; i++ {
		commands = append(commands, pipe.HGetAll(ctx, s.cfg.prefix()+"stats:"+strconv.FormatInt(result[3]/3600000-int64(i), 10)))
	}
	stale := pipe.ZRangeByScoreWithScores(ctx, s.cfg.prefix()+"running", &redis.ZRangeBy{Min: "-inf", Max: strconv.FormatInt(result[3], 10), Count: 100})
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	groups := map[string]*WaitStat{}
	for _, command := range commands {
		for field, value := range command.Val() {
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid priority queue statistics: %w", err)
			}
			if field == "service_count" {
				stats.ServiceCount += n
				continue
			}
			if field == "service_ms" {
				stats.ServiceMS += n
				continue
			}
			parts := strings.Split(field, ":")
			if len(parts) < 4 {
				continue
			}
			key := strings.Join(parts[:3], ":")
			group := groups[key]
			if group == nil {
				priority, err := strconv.Atoi(parts[0])
				if err != nil {
					return nil, err
				}
				bucket, err := strconv.Atoi(parts[1])
				if err != nil {
					return nil, err
				}
				group = &WaitStat{Priority: priority, LengthBucket: bucket, Outcome: parts[2], Histogram: make([]int64, 12)}
				groups[key] = group
			}
			switch parts[3] {
			case "count":
				group.Count += n
			case "wait_ms":
				group.WaitMS += n
			case "hist":
				if len(parts) == 5 {
					bin, err := strconv.Atoi(parts[4])
					if err != nil || bin < 1 || bin > 12 {
						return nil, errors.New("invalid wait histogram bin")
					}
					group.Histogram[bin-1] += n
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
		stats.Samples = append(stats.Samples, *groups[key])
	}
	for _, entry := range stale.Val() {
		stats.StalePermits = append(stats.StalePermits, StalePermit{ID: entry.Member.(string), LeaseExpiredAtMS: int64(entry.Score)})
	}
	return stats, nil
}

func (s *Scheduler) Pool() string { return s.cfg.Pool }

func (s *Scheduler) LengthBucket(characters int) int { return s.cfg.LengthBucket(characters) }
