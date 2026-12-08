package admission

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
)

// SQL owns immutable revisions; Redis owns the policy used by every decision.
var activatePolicyScript = redis.NewScript(`
local safety=redis.call('GET',KEYS[1]..'policy')
if ARGV[3]~='model' and safety and safety~=ARGV[2] then return redis.error_reply('incompatible queue safety configuration') end
if ARGV[3]~='model' and not safety then redis.call('SET',KEYS[1]..'policy',ARGV[2]) end
local raw=redis.call('GET',KEYS[1]..'dynamic_policy')
local next=cjson.decode(ARGV[1])
if raw then
 local current=cjson.decode(raw)
 if current.revision>next.revision then return current.revision end
 if current.revision==next.revision then
  if raw~=ARGV[1] then return redis.error_reply('same revision has different policy') end
  return current.revision
 end
end
redis.call('SET',KEYS[1]..'dynamic_policy',ARGV[1])
local t=redis.call('TIME')
redis.call('SET',KEYS[1]..'policy_activated_ms',t[1]*1000+math.floor(t[2]/1000))
return next.revision`)

func (s *Scheduler) ActivatePolicy(ctx context.Context, policy model.QueuePolicy) (int64, error) {
	if err := policy.Validate(); err != nil {
		return 0, err
	}
	b, err := common.Marshal(policy)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return activatePolicyScript.Run(ctx, s.client, []string{s.cfg.prefix()}, string(b), s.policy, map[bool]string{true: "model"}[s.cfg.ModelName != ""]).Int64()
}

func (s *Scheduler) SyncPolicy(ctx context.Context) (model.QueuePolicy, int64, error) {
	p, err := model.EnsureQueuePolicy(s.cfg.Pool)
	if err != nil {
		return p, 0, err
	}
	revision, err := s.ActivatePolicy(ctx, p)
	return p, revision, err
}

// One atomic, read-only snapshot. No cleanup, renewals or permit grants.
var snapshotScript = redis.NewScript(`
local p=KEYS[1]
local t=redis.call('TIME')
local entries=redis.call('HGETALL',p..'meta')
return {t[1]*1000+math.floor(t[2]/1000),redis.call('GET',p..'dynamic_policy') or '',entries,redis.call('ZRANGE',p..'running',0,-1,'WITHSCORES'),redis.call('ZRANGE',p..'expiry',0,-1,'WITHSCORES'),redis.call('GET',p..'policy') or '',redis.call('HGET',p..'model_control','active') or ''}`)

type QueueEntry struct {
	Bypass               bool    `json:"bypass,omitempty"`
	ID                   string  `json:"id"`
	State                string  `json:"state"`
	RequestID            string  `json:"request_id"`
	TokenID              int     `json:"token"`
	UserID               int     `json:"user"`
	Priority             int     `json:"priority"`
	Characters           int     `json:"characters"`
	Bucket               int     `json:"bucket"`
	Sequence             int64   `json:"sequence"`
	EnqueuedMS           int64   `json:"enqueued"`
	DeadlineMS           int64   `json:"deadline"`
	GrantedMS            int64   `json:"granted"`
	EnqueuePolicy        int64   `json:"enqueue_policy"`
	PolicyRevision       int64   `json:"policy_revision"`
	Score                float64 `json:"score"`
	BusinessContribution float64 `json:"business_contribution"`
	LengthContribution   float64 `json:"length_contribution"`
	AgingContribution    float64 `json:"aging_contribution"`
	InitialLengthScore   int     `json:"initial_length_score"`
	AgingProgress        float64 `json:"aging_progress"`
	WaitMS               int64   `json:"wait_ms"`
	Position             int     `json:"position"`
	LeaseExpired         bool    `json:"lease_expired"`
}

type Snapshot struct {
	ID           string            `json:"snapshot_id"`
	AtMS         int64             `json:"generated_at_ms"`
	Policy       model.QueuePolicy `json:"policy"`
	Compatible   bool              `json:"compatible"`
	Ready        bool              `json:"ready"`
	ActiveConfig *Config           `json:"active_config,omitempty"`
	Waiting      []QueueEntry      `json:"waiting"`
	Running      []QueueEntry      `json:"running"`
}

// Compare integer numerators just as Lua does, including exact tie breakers.
func scoreNumerator(e QueueEntry, p model.QueuePolicy, now int64) int64 {
	bucket := len(p.CharLimits)
	for i, n := range p.CharLimits {
		if e.Characters <= n {
			bucket = i
			break
		}
	}
	t := int64(p.CompensationSeconds) * 1000
	w := min(max(now-e.EnqueuedMS, 0), t)
	l := int64(p.LengthScores[bucket])
	return int64(e.Priority*p.BusinessWeight)*t + int64(p.LengthWeight)*(l*t+(100-l)*w)
}

func Evaluate(e QueueEntry, p model.QueuePolicy, now int64) QueueEntry {
	bucket := len(p.CharLimits)
	for i, n := range p.CharLimits {
		if e.Characters <= n {
			bucket = i
			break
		}
	}
	e.Bucket = bucket
	e.InitialLengthScore = p.LengthScores[bucket]
	e.WaitMS = max(0, now-e.EnqueuedMS)
	if e.GrantedMS > 0 {
		e.WaitMS = e.GrantedMS - e.EnqueuedMS
	}
	e.AgingProgress = min(float64(e.WaitMS)/float64(p.CompensationSeconds*1000), 1)
	e.BusinessContribution = float64(e.Priority*p.BusinessWeight) / 10000
	e.AgingContribution = float64(100-e.InitialLengthScore) * e.AgingProgress * float64(p.LengthWeight) / 10000
	e.LengthContribution = float64(e.InitialLengthScore*p.LengthWeight)/10000 + e.AgingContribution
	evaluationTime := now
	if e.GrantedMS > 0 {
		evaluationTime = e.GrantedMS
	}
	e.Score = float64(scoreNumerator(e, p, evaluationTime)) / float64(10000*p.CompensationSeconds*1000)
	e.PolicyRevision = p.Revision
	return e
}

func RankEntries(entries []QueueEntry, p model.QueuePolicy, now int64) []QueueEntry {
	result := make([]QueueEntry, len(entries))
	for i, e := range entries {
		result[i] = Evaluate(e, p, now)
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		x, y := scoreNumerator(a, p, now), scoreNumerator(b, p, now)
		if x != y {
			return x > y
		}
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		return a.Sequence < b.Sequence
	})
	for i := range result {
		result[i].Position = i + 1
	}
	return result
}

var snapshotCache = struct {
	sync.Mutex
	pool     string
	until    time.Time
	snapshot *Snapshot
}{}

func (s *Scheduler) Snapshot(ctx context.Context, fresh bool) (*Snapshot, error) {
	snapshotCache.Lock()
	defer snapshotCache.Unlock()
	cacheKey := fmt.Sprintf("%s%s/%d/%s/%d/%t", s.cfg.prefix(), s.client.Options().Addr, s.client.Options().DB, s.policy, s.cfg.ModelRevision, s.cfg.ModelEnabled)
	if !fresh && snapshotCache.pool == cacheKey && time.Now().Before(snapshotCache.until) {
		return snapshotCache.snapshot, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	result, err := snapshotScript.Run(ctx, s.client, []string{s.cfg.prefix()}).Slice()
	if err != nil {
		return nil, err
	}
	if len(result) != 7 {
		return nil, errors.New("invalid snapshot")
	}
	snap := &Snapshot{ID: uuid.NewString(), AtMS: result[0].(int64), Waiting: []QueueEntry{}, Running: []QueueEntry{}, Compatible: result[5].(string) == s.policy}
	snap.Policy = model.DefaultQueuePolicy()
	snap.Ready = result[1].(string) != ""
	if snap.Ready {
		if err = common.UnmarshalJsonStr(result[1].(string), &snap.Policy); err != nil {
			return nil, fmt.Errorf("active policy unavailable: %w", err)
		}
	}
	if raw := result[6].(string); raw != "" {
		var active Config
		if err = common.UnmarshalJsonStr(raw, &active); err != nil {
			return nil, err
		}
		snap.ActiveConfig = &active
	}
	if err = snap.Policy.Validate(); err != nil {
		return nil, err
	}
	running, expiry := map[string]int64{}, map[string]int64{}
	for i, index := range []int{3, 4} {
		list := result[index].([]interface{})
		target := running
		if i == 1 {
			target = expiry
		}
		for j := 0; j+1 < len(list); j += 2 {
			var n int64
			_, err = fmt.Sscan(list[j+1].(string), &n)
			if err != nil {
				return nil, err
			}
			target[list[j].(string)] = n
		}
	}
	pairs := result[2].([]interface{})
	for i := 0; i+1 < len(pairs); i += 2 {
		var e QueueEntry
		if err = common.UnmarshalJsonStr(pairs[i+1].(string), &e); err != nil {
			return nil, err
		}
		e.ID = pairs[i].(string)
		if e.State == "waiting" {
			e.LeaseExpired = expiry[e.ID] <= snap.AtMS || e.DeadlineMS <= snap.AtMS
			snap.Waiting = append(snap.Waiting, e)
		} else {
			e.LeaseExpired = running[e.ID] <= snap.AtMS
			// Admission scores belong to the policy used when the permit was
			// granted. A later publication only reorders waiting requests.
			e.WaitMS = max(0, e.GrantedMS-e.EnqueuedMS)
			snap.Running = append(snap.Running, e)
		}
	}
	// Expired waiting entries are observable, but cannot rank ahead of eligible work.
	eligible, expired := []QueueEntry{}, []QueueEntry{}
	for _, e := range snap.Waiting {
		if e.LeaseExpired {
			expired = append(expired, Evaluate(e, snap.Policy, snap.AtMS))
		} else {
			eligible = append(eligible, e)
		}
	}
	snap.Waiting = append(RankEntries(eligible, snap.Policy, snap.AtMS), expired...)
	sort.Slice(snap.Running, func(i, j int) bool { return snap.Running[i].GrantedMS < snap.Running[j].GrantedMS })
	snapshotCache.pool, snapshotCache.until, snapshotCache.snapshot = cacheKey, time.Now().Add(2*time.Second), snap
	return snap, nil
}
