package model

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// PressurePolicy is independent of the model's draining/static revision.
// Baselines and SLOs are histogram upper bounds, indexed by input character bucket.
type PressurePolicy struct {
	Mode              string  `json:"mode"`
	ModelRevision     int64   `json:"model_revision"`
	MinRunning        int     `json:"min_concurrency"`
	InitialRunning    int     `json:"initial_concurrency"`
	MinSamples        int64   `json:"min_samples"`
	Capacity429Min    int64   `json:"capacity_429_min"`
	Capacity429Ratio  float64 `json:"capacity_429_ratio"`
	CooldownSeconds   int     `json:"cooldown_seconds"`
	HealthySeconds    int     `json:"health_recovery"`
	RuntimeTTLSeconds int     `json:"runtime_ttl_seconds"`
	SLOMS             []int64 `json:"slo_ms"`
	BaselineP95MS     []int64 `json:"baseline_p95_ms"`
	HandoverMode      string  `json:"handover_mode"`
	WaitSLOMS         int64   `json:"wait_slo_ms"`
	// Explicit operator declaration of compatible public target names. Existing
	// authorization, sensitivity and selected-backend checks still apply.
	CompatibleTargets []string `json:"compatible_targets"`
}

// UnmarshalJSON accepts policy rows and API requests written before the
// concurrency terminology was adopted. New responses and persisted policies
// use only the current field names.
func (p *PressurePolicy) UnmarshalJSON(data []byte) error {
	type current PressurePolicy
	var fields map[string]any
	if err := common.Unmarshal(data, &fields); err != nil {
		return err
	}
	var decoded struct {
		current
		LegacyMinRunning     *int `json:"min_running"`
		LegacyInitialRunning *int `json:"initial_running"`
		LegacyHealthySeconds *int `json:"healthy_seconds"`
	}
	if err := common.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*p = PressurePolicy(decoded.current)
	if _, hasCurrent := fields["min_concurrency"]; !hasCurrent && decoded.LegacyMinRunning != nil {
		p.MinRunning = *decoded.LegacyMinRunning
	}
	if _, hasCurrent := fields["initial_concurrency"]; !hasCurrent && decoded.LegacyInitialRunning != nil {
		p.InitialRunning = *decoded.LegacyInitialRunning
	}
	if _, hasCurrent := fields["health_recovery"]; !hasCurrent && decoded.LegacyHealthySeconds != nil {
		p.HealthySeconds = *decoded.LegacyHealthySeconds
	}
	return nil
}

func DefaultPressurePolicy(revision int64, static int) PressurePolicy {
	return PressurePolicy{Mode: "off", ModelRevision: revision, MinRunning: 1, InitialRunning: static,
		MinSamples: 50, Capacity429Min: 5, Capacity429Ratio: 0.1, CooldownSeconds: 30,
		HealthySeconds: 60, RuntimeTTLSeconds: 30, SLOMS: make([]int64, 10), BaselineP95MS: make([]int64, 10), HandoverMode: "legacy_busy"}
}

func (p PressurePolicy) Validate(static int, revision int64) error {
	if p.Mode != "off" && p.Mode != "observe" && p.Mode != "enforce" {
		return errors.New("mode must be off, observe or enforce")
	}
	if revision < 1 || p.ModelRevision != revision {
		return errors.New("pressure policy must bind the current model_revision")
	}
	if p.MinRunning < 1 || p.InitialRunning < p.MinRunning || p.InitialRunning > static {
		return errors.New("require 1 <= min_concurrency <= initial_concurrency <= max_concurrency")
	}
	if p.MinSamples < 5 || p.MinSamples > 100000 || p.Capacity429Min < 3 || p.Capacity429Min > p.MinSamples || p.Capacity429Ratio < 0.01 || p.Capacity429Ratio > 1 {
		return errors.New("invalid pressure sample thresholds")
	}
	// NaN is not valid JSON; explicit comparisons also reject infinities in callers.
	if !(p.Capacity429Ratio >= 0.01 && p.Capacity429Ratio <= 1) {
		return errors.New("invalid capacity_429_ratio")
	}
	if p.CooldownSeconds < 30 || p.CooldownSeconds > 600 || p.HealthySeconds < 60 || p.HealthySeconds > 3600 || p.RuntimeTTLSeconds < 15 || p.RuntimeTTLSeconds > 120 {
		return errors.New("invalid pressure timing bounds")
	}
	if len(p.SLOMS) != 10 || len(p.BaselineP95MS) != 10 {
		return errors.New("slo_ms and baseline_p95_ms require ten character buckets")
	}
	for i := range p.SLOMS {
		if p.SLOMS[i] < 0 || p.SLOMS[i] > 86400000 || p.BaselineP95MS[i] < 0 || p.BaselineP95MS[i] > 86400000 {
			return errors.New("invalid latency bounds")
		}
	}
	if p.HandoverMode != "legacy_busy" && p.HandoverMode != "pressure_slo" {
		return errors.New("invalid handover_mode")
	}
	if p.WaitSLOMS < 0 || p.WaitSLOMS > 86400000 || (p.HandoverMode == "pressure_slo" && p.WaitSLOMS == 0) || len(p.CompatibleTargets) > 32 {
		return errors.New("invalid pressure handover limits")
	}
	for _, name := range p.CompatibleTargets {
		if err := ValidateQueueModelName(name); err != nil {
			return err
		}
	}
	return nil
}

type PriorityQueuePressurePolicy struct {
	Pool            string `json:"pool" gorm:"size:64;primaryKey"`
	Revision        int64  `json:"revision"`
	Epoch           string `json:"epoch" gorm:"size:36"`
	Config          string `json:"config" gorm:"type:text"`
	Guard           bool   `json:"guard"`
	FallbackRunning int    `json:"fallback_running"`
	UpdatedAtMS     int64  `json:"updated_at_ms"`
}

type PriorityQueuePressureDecision struct {
	ID             string `json:"id" gorm:"size:36;primaryKey"`
	Pool           string `json:"pool" gorm:"size:64;index:pq_pressure_time"`
	PolicyRevision int64  `json:"policy_revision"`
	ModelRevision  int64  `json:"model_revision"`
	Kind           string `json:"kind" gorm:"size:24"`
	State          string `json:"state" gorm:"size:24"`
	FromCap        int    `json:"from_cap"`
	ToCap          int    `json:"to_cap"`
	Reason         string `json:"reason" gorm:"size:500"`
	Evidence       string `json:"evidence" gorm:"type:text"`
	ActorID        int    `json:"actor_id"`
	CreatedAtMS    int64  `json:"created_at_ms" gorm:"index:pq_pressure_time"`
}

type PriorityQueuePressureRollup struct {
	ID             string `json:"id" gorm:"size:128;primaryKey"`
	Pool           string `json:"pool" gorm:"size:64;index:pq_pressure_rollup_time"`
	AtMS           int64  `json:"at_ms" gorm:"index:pq_pressure_rollup_time"`
	PolicyRevision int64  `json:"policy_revision"`
	Snapshot       string `json:"snapshot" gorm:"type:text"`
}

func LoadPressurePolicy(ctx context.Context, pool string) (PriorityQueuePressurePolicy, PressurePolicy, error) {
	var row PriorityQueuePressurePolicy
	err := DB.WithContext(ctx).Where("pool = ?", pool).First(&row).Error
	var p PressurePolicy
	if err == nil {
		err = common.UnmarshalJsonStr(row.Config, &p)
	}
	return row, p, err
}

// The proposed audit and desired policy commit together. Redis activation is
// separately fenced and may remain pending; a failed activation is never success.
func SavePressurePolicy(ctx context.Context, pool string, p PressurePolicy, static int, modelRevision, expected int64, actor int, reason string) (PriorityQueuePressurePolicy, PriorityQueuePressureDecision, error) {
	var row PriorityQueuePressurePolicy
	var decision PriorityQueuePressureDecision
	reason = strings.TrimSpace(reason)
	if expected < 0 || expected >= 1<<31 || reason == "" || len(reason) > 500 {
		return row, decision, errors.New("expected_revision and reason (1..500 bytes) required")
	}
	if err := p.Validate(static, modelRevision); err != nil {
		return row, decision, err
	}
	raw, err := common.Marshal(p)
	if err != nil {
		return row, decision, err
	}
	row = PriorityQueuePressurePolicy{Pool: pool, Revision: expected + 1, Epoch: uuid.NewString(), Config: string(raw), UpdatedAtMS: time.Now().UnixMilli()}
	decision = PriorityQueuePressureDecision{ID: uuid.NewString(), Pool: pool, PolicyRevision: row.Revision, ModelRevision: modelRevision, Kind: "policy", State: "proposed", Reason: reason, Evidence: string(raw), ActorID: actor, CreatedAtMS: row.UpdatedAtMS}
	err = DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var previous PriorityQueuePressurePolicy
		if expected > 0 {
			if err := lockForUpdate(tx).Where("pool = ?", pool).First(&previous).Error; err != nil {
				return err
			}
			if previous.Revision != expected {
				return ErrQueueRevisionConflict
			}
		}
		row.Guard = p.Mode == "enforce" || previous.Guard
		row.FallbackRunning = p.MinRunning
		if previous.Guard && previous.FallbackRunning > 0 {
			row.FallbackRunning = min(row.FallbackRunning, previous.FallbackRunning)
		}
		if expected == 0 {
			result := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row)
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return ErrQueueRevisionConflict
			}
		} else {
			result := tx.Model(&PriorityQueuePressurePolicy{}).Where("pool = ? AND revision = ?", pool, expected).Select("revision", "epoch", "config", "guard", "fallback_running", "updated_at_ms").Updates(&row)
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return ErrQueueRevisionConflict
			}
		}
		return tx.Create(&decision).Error
	})
	return row, decision, err
}
