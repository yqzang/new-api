package model

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

// QueuePolicy is immutable once published. Percentages use basis points.
type QueuePolicy struct {
	Revision            int64 `json:"revision"`
	BusinessWeight      int   `json:"business_weight"`
	LengthWeight        int   `json:"length_weight"`
	CompensationSeconds int   `json:"compensation_seconds"`
	CharLimits          []int `json:"char_limits"`
	LengthScores        []int `json:"length_scores"`
}

func DefaultQueuePolicy() QueuePolicy {
	return QueuePolicy{Revision: 1, BusinessWeight: 6000, LengthWeight: 4000, CompensationSeconds: 120,
		CharLimits:   []int{2048, 4096, 8192, 16384, 32768, 49152, 73728, 98304, 131072},
		LengthScores: []int{95, 85, 75, 65, 55, 45, 35, 25, 15, 5}}
}

func (p QueuePolicy) Validate() error {
	if p.BusinessWeight < 0 || p.LengthWeight < 0 || p.BusinessWeight+p.LengthWeight != 10000 {
		return errors.New("weights must be nonnegative basis points summing to 10000")
	}
	if p.CompensationSeconds < 1 || p.CompensationSeconds > 86400 || len(p.CharLimits) != 9 || len(p.LengthScores) != 10 {
		return errors.New("policy requires a 1..86400 second compensation window, nine limits and ten scores")
	}
	for i, n := range p.CharLimits {
		if n < 1 || n > 100000000 || (i > 0 && n <= p.CharLimits[i-1]) {
			return errors.New("character limits must increase")
		}
	}
	for i, n := range p.LengthScores {
		if n < 0 || n > 100 || (i > 0 && n > p.LengthScores[i-1]) {
			return errors.New("length scores must decrease within 0..100")
		}
	}
	return nil
}

type PriorityQueuePolicy struct {
	ID          int64  `json:"id" gorm:"primaryKey"`
	Pool        string `json:"pool" gorm:"size:64;uniqueIndex:pq_policy_revision"`
	Revision    int64  `json:"revision" gorm:"uniqueIndex:pq_policy_revision"`
	Config      string `json:"config" gorm:"type:text"`
	CreatedAtMS int64  `json:"created_at_ms"`
	ActorID     int    `json:"actor_id"`
	Reason      string `json:"reason" gorm:"size:500"`
}

type PriorityQueuePolicyOperation struct {
	ID               int64  `json:"id" gorm:"primaryKey"`
	Pool             string `json:"pool" gorm:"size:64;uniqueIndex:pq_operation"`
	OperationID      string `json:"operation_id" gorm:"size:64;uniqueIndex:pq_operation"`
	ExpectedRevision int64  `json:"expected_revision"`
	Revision         int64  `json:"revision"`
	RequestHash      string `json:"request_hash" gorm:"size:64"`
	ActorID          int    `json:"actor_id"`
	CreatedAtMS      int64  `json:"created_at_ms"`
}

type PriorityQueueEvent struct {
	EventID        string `json:"event_id" gorm:"size:160;primaryKey"`
	Pool           string `json:"pool" gorm:"size:64;index:pq_event_time"`
	AtMS           int64  `json:"at_ms" gorm:"index:pq_event_time"`
	QueueRequestID string `json:"queue_request_id" gorm:"size:64;index"`
	Type           string `json:"type" gorm:"size:48;index"`
	Payload        string `json:"payload" gorm:"type:text"`
}

type PriorityQueueRequest struct {
	ID                   string  `json:"id" gorm:"size:64;primaryKey"`
	Pool                 string  `json:"pool" gorm:"size:64;index:pq_request_time"`
	RequestID            string  `json:"request_id" gorm:"size:128"`
	TokenID              int     `json:"token_id"`
	UserID               int     `json:"user_id"`
	Priority             int     `json:"priority"`
	Characters           int     `json:"characters"`
	Bucket               int     `json:"bucket"`
	EnqueuePolicy        int64   `json:"enqueue_policy"`
	AdmitPolicy          int64   `json:"admit_policy"`
	EnqueuedMS           int64   `json:"enqueued_ms" gorm:"index:pq_request_time"`
	AdmittedMS           int64   `json:"admitted_ms"`
	EndMS                int64   `json:"end_ms" gorm:"index"`
	ReleasedMS           int64   `json:"released_ms"`
	WaitMS               int64   `json:"wait_ms"`
	Score                float64 `json:"score"`
	BusinessContribution float64 `json:"business_contribution"`
	LengthContribution   float64 `json:"length_contribution"`
	InitialLengthScore   int     `json:"initial_length_score"`
	AgingProgress        float64 `json:"aging_progress"`
	QueueOutcome         string  `json:"queue_outcome" gorm:"size:32"`
	SchedulerOutcome     string  `json:"scheduler_outcome" gorm:"size:32"`
	InferenceResult      string  `json:"inference_result" gorm:"size:32"`
	PermitStatus         string  `json:"permit_status" gorm:"size:32"`
	BillingResult        string  `json:"billing_result" gorm:"size:32"`
	UsageSource          string  `json:"usage_source" gorm:"size:32"`
	AttemptCount         int     `json:"attempt_count"`
	FirstProtocolMS      *int64  `json:"first_protocol_ms"`
	FirstContentMS       *int64  `json:"first_content_ms"`
	InputTokens          *int64  `json:"input_tokens"`
	OutputTokens         *int64  `json:"output_tokens"`
	Quota                *int64  `json:"quota"`
	Sensitivity          string  `json:"sensitivity" gorm:"type:text"`
}

// Rollups hold mergeable hourly aggregates, never averages of percentiles.
type PriorityQueueRollup struct {
	ID        string `json:"id" gorm:"size:160;primaryKey"`
	Pool      string `json:"pool" gorm:"size:64;index"`
	HourMS    int64  `json:"hour_ms" gorm:"index"`
	Priority  int    `json:"priority"`
	Bucket    int    `json:"bucket"`
	Outcome   string `json:"outcome" gorm:"size:32"`
	Count     int64  `json:"count"`
	WaitMS    int64  `json:"wait_ms"`
	Histogram string `json:"histogram" gorm:"type:text"`
}

type PriorityQueueReport struct {
	ActorID     int                `json:"actor_id"`
	Reason      string             `json:"reason" gorm:"size:500"`
	ID          int64              `json:"id" gorm:"primaryKey"`
	Pool        string             `json:"pool" gorm:"size:64;uniqueIndex:pq_report_window"`
	Period      string             `json:"period" gorm:"size:16;uniqueIndex:pq_report_window"`
	StartMS     int64              `json:"start_ms" gorm:"uniqueIndex:pq_report_window"`
	EndMS       int64              `json:"end_ms" gorm:"uniqueIndex:pq_report_window"`
	Revision    int                `json:"revision" gorm:"uniqueIndex:pq_report_window"`
	Status      string             `json:"status" gorm:"size:24;index"`
	Complete    bool               `json:"complete"`
	GeneratedMS int64              `json:"generated_ms"`
	JSON        QueueReportContent `json:"-"`
	HTML        QueueReportContent `json:"-"`
}

// MySQL TEXT is limited to 64 KiB; grouped monthly reports can be larger.
type QueueReportContent string

func (QueueReportContent) GormDataType() string { return "text" }
func (QueueReportContent) GormDBDataType(db *gorm.DB, _ *schema.Field) string {
	if db.Dialector.Name() == "mysql" {
		return "longtext"
	}
	return "text"
}

var ErrQueueRevisionConflict = errors.New("queue policy revision conflict; reload and preview again")

func EnsureQueuePolicy(pool string) (QueuePolicy, error) {
	p := DefaultQueuePolicy()
	b, err := common.Marshal(p)
	if err != nil {
		return p, err
	}
	r := PriorityQueuePolicy{Pool: pool, Revision: 1, Config: string(b), CreatedAtMS: time.Now().UnixMilli(), Reason: "initial enterprise dynamic policy"}
	if err = DB.Clauses(clause.OnConflict{DoNothing: true}).Create(&r).Error; err != nil {
		return p, err
	}
	return ActiveQueuePolicy(pool)
}

func ActiveQueuePolicy(pool string) (QueuePolicy, error) {
	var r PriorityQueuePolicy
	if err := DB.Where("pool = ?", pool).Order("revision DESC").First(&r).Error; err != nil {
		return QueuePolicy{}, err
	}
	var p QueuePolicy
	err := common.UnmarshalJsonStr(r.Config, &p)
	if err == nil {
		err = p.Validate()
	}
	return p, err
}

// The revision-1 row is a stable lock anchor. SQLite relies on transaction/CAS.
// Redis activation is retried after SQL commit; the API returns both revisions.
func PublishQueuePolicy(pool, operationID, hash, reason string, actor int, expected int64, p QueuePolicy) (QueuePolicy, error) {
	if err := p.Validate(); err != nil {
		return p, err
	}
	if len(operationID) < 8 || len(operationID) > 64 || len(reason) < 1 || len(reason) > 500 {
		return p, errors.New("operation_id (8..64) and reason (1..500) required")
	}
	var result QueuePolicy
	err := DB.Transaction(func(tx *gorm.DB) error {
		var anchor PriorityQueuePolicy
		if err := lockForUpdate(tx).Where("pool = ? AND revision = ?", pool, 1).First(&anchor).Error; err != nil {
			return err
		}
		var op PriorityQueuePolicyOperation
		err := tx.Where("pool = ? AND operation_id = ?", pool, operationID).First(&op).Error
		if err == nil {
			if op.RequestHash != hash || op.ActorID != actor {
				return errors.New("operation_id already used for a different request")
			}
			var r PriorityQueuePolicy
			if err := tx.Where("pool = ? AND revision = ?", pool, op.Revision).First(&r).Error; err != nil {
				return err
			}
			return common.UnmarshalJsonStr(r.Config, &result)
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		var head PriorityQueuePolicy
		if err := tx.Where("pool = ?", pool).Order("revision DESC").First(&head).Error; err != nil {
			return err
		}
		if head.Revision != expected {
			return ErrQueueRevisionConflict
		}
		p.Revision = expected + 1
		b, err := common.Marshal(p)
		if err != nil {
			return err
		}
		r := PriorityQueuePolicy{Pool: pool, Revision: p.Revision, Config: string(b), ActorID: actor, Reason: reason, CreatedAtMS: time.Now().UnixMilli()}
		if err = tx.Create(&r).Error; err != nil {
			return err
		}
		op = PriorityQueuePolicyOperation{Pool: pool, OperationID: operationID, ExpectedRevision: expected, Revision: p.Revision, RequestHash: hash, ActorID: actor, CreatedAtMS: r.CreatedAtMS}
		if err = tx.Create(&op).Error; err != nil {
			return err
		}
		result = p
		return nil
	})
	return result, err
}

// QueueEventEnvelope contains metadata only. Request bodies, credentials and error
// messages are intentionally excluded. Nullable usage is actual settlement data.
type QueueEventEnvelope struct {
	Sensitivity          *RequestSensitivityMetadata `json:"sensitivity,omitempty"`
	EventID              string                      `json:"event_id,omitempty"`
	Type                 string                      `json:"type"`
	AtMS                 int64                       `json:"at_ms"`
	ID                   string                      `json:"id"`
	RequestID            string                      `json:"request_id,omitempty"`
	TokenID              int                         `json:"token"`
	UserID               int                         `json:"user"`
	Priority             int                         `json:"priority"`
	Characters           int                         `json:"characters"`
	Bucket               int                         `json:"bucket"`
	EnqueuedMS           int64                       `json:"enqueued"`
	GrantedMS            int64                       `json:"granted"`
	EnqueuePolicy        int64                       `json:"enqueue_policy"`
	PolicyRevision       int64                       `json:"policy_revision"`
	WaitMS               int64                       `json:"wait_ms"`
	Score                float64                     `json:"score"`
	BusinessContribution float64                     `json:"business_contribution"`
	LengthContribution   float64                     `json:"length_contribution"`
	InitialLengthScore   int                         `json:"initial_length_score"`
	AgingProgress        float64                     `json:"aging_progress"`
	Epoch                string                      `json:"epoch,omitempty"`
	Outcome              string                      `json:"outcome,omitempty"`
	Attempt              int                         `json:"attempt,omitempty"`
	FirstProtocolMS      *int64                      `json:"first_protocol_ms,omitempty"`
	InputTokens          *int64                      `json:"input_tokens,omitempty"`
	OutputTokens         *int64                      `json:"output_tokens,omitempty"`
	Quota                *int64                      `json:"quota,omitempty"`
	BillingResult        string                      `json:"billing_result,omitempty"`
	UsageSource          string                      `json:"usage_source,omitempty"`
}

var QueueWaitHistogram = []int64{100, 500, 1000, 2000, 5000, 10000, 30000, 60000, 120000, 300000, 600000}

// PersistQueueEvent is at-least-once safe. ACK is done only after this transaction.
func PersistQueueEvent(pool string, e QueueEventEnvelope) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return PersistQueueEventContext(ctx, pool, e)
}

func PersistQueueEventContext(ctx context.Context, pool string, e QueueEventEnvelope) error {
	if e.EventID == "" || e.AtMS <= 0 || len(e.ID) > 64 {
		return errors.New("invalid telemetry event identity")
	}
	b, err := common.Marshal(e)
	if err != nil {
		return err
	}
	return DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		r := PriorityQueueEvent{EventID: e.EventID, Pool: pool, AtMS: e.AtMS, QueueRequestID: e.ID, Type: e.Type, Payload: string(b)}
		created := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&r)
		if created.Error != nil {
			return created.Error
		}
		if created.RowsAffected == 0 {
			return nil
		}
		if e.ID == "" {
			return nil
		}
		f := PriorityQueueRequest{ID: e.ID, Pool: pool}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&f).Error; err != nil {
			return err
		}
		var previous PriorityQueueRequest
		if err := lockForUpdate(tx).Where("id = ?", e.ID).First(&previous).Error; err != nil {
			return err
		}
		updates := map[string]any{}
		switch e.Type {
		case "queue_attempted":
			if previous.EnqueuedMS > 0 {
				break
			}
			updates = map[string]any{"request_id": e.RequestID, "token_id": e.TokenID, "user_id": e.UserID, "priority": e.Priority, "characters": e.Characters, "bucket": e.Bucket, "enqueued_ms": e.AtMS}
		case "queue_enqueued":
			updates = map[string]any{"enqueued_ms": e.EnqueuedMS, "enqueue_policy": e.EnqueuePolicy, "bucket": e.Bucket, "request_id": e.RequestID, "token_id": e.TokenID, "user_id": e.UserID, "priority": e.Priority, "characters": e.Characters}
		case "queue_admitted":
			if previous.SchedulerOutcome != "" {
				break
			}
			updates = map[string]any{"admitted_ms": e.GrantedMS, "admit_policy": e.PolicyRevision, "wait_ms": e.WaitMS, "score": e.Score, "business_contribution": e.BusinessContribution, "length_contribution": e.LengthContribution, "initial_length_score": e.InitialLengthScore, "aging_progress": e.AgingProgress, "queue_outcome": "admitted"}
			if previous.ReleasedMS == 0 {
				updates["permit_status"] = "running"
			}
		case "queue_local_failure":
			if previous.QueueOutcome == "" {
				updates = map[string]any{"queue_outcome": e.Outcome, "wait_ms": e.WaitMS}
			}
		case "queue_rejected", "queue_wait_ended":
			if previous.AdmittedMS == 0 && previous.SchedulerOutcome == "" {
				updates = map[string]any{"queue_outcome": e.Outcome, "wait_ms": e.WaitMS}
			}
		case "permit_released", "permit_reclaimed", "permit_cancelled":
			if e.AtMS >= previous.ReleasedMS {
				updates = map[string]any{"released_ms": e.AtMS, "permit_status": e.Type}
			}
		case "upstream_attempt_started":
			if e.Attempt > previous.AttemptCount {
				updates["attempt_count"] = e.Attempt
			}
		case "request_finished":
			updates = map[string]any{"end_ms": e.AtMS, "inference_result": e.Outcome, "first_protocol_ms": e.FirstProtocolMS}
		case "billing_settled":
			updates = map[string]any{"billing_result": e.BillingResult}
			if e.InputTokens != nil {
				updates["input_tokens"] = e.InputTokens
			}
			if e.OutputTokens != nil {
				updates["output_tokens"] = e.OutputTokens
			}
			if e.Quota != nil {
				updates["quota"] = e.Quota
			}
			if e.UsageSource != "" {
				updates["usage_source"] = e.UsageSource
			}
		}
		// Metadata can arrive after the scheduler's enqueue/terminal event.
		// Merge it independently without overwriting scheduler facts.
		if e.Type == "queue_attempted" && e.Sensitivity != nil {
			metadata, err := common.Marshal(e.Sensitivity)
			if err != nil {
				return err
			}
			updates["sensitivity"] = string(metadata)
		}
		schedulerTerminal := e.Type == "queue_admitted" || e.Type == "queue_wait_ended" || e.Type == "queue_rejected"
		if schedulerTerminal && previous.SchedulerOutcome == "" {
			updates["scheduler_outcome"] = e.Outcome
			if e.Type == "queue_admitted" {
				updates["scheduler_outcome"] = "admitted"
			}
		}
		if len(updates) > 0 {
			if err := tx.Model(&PriorityQueueRequest{}).Where("id = ?", e.ID).Updates(updates).Error; err != nil {
				return err
			}
		}
		if !schedulerTerminal {
			return nil
		}
		if previous.SchedulerOutcome != "" {
			return nil
		}
		outcome := e.Outcome
		if e.Type == "queue_admitted" {
			outcome = "admitted"
		}
		hour := e.AtMS / 3600000 * 3600000
		key := fmt.Sprintf("%s:%d:%d:%d:%s", pool, hour, e.Priority, e.Bucket, outcome)
		hist := make([]int64, len(QueueWaitHistogram)+1)
		initial, _ := common.Marshal(hist)
		roll := PriorityQueueRollup{ID: key, Pool: pool, HourMS: hour, Priority: e.Priority, Bucket: e.Bucket, Outcome: outcome, Histogram: string(initial)}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&roll).Error; err != nil {
			return err
		}
		if err := lockForUpdate(tx).First(&roll, "id = ?", key).Error; err != nil {
			return err
		}
		if err := common.UnmarshalJsonStr(roll.Histogram, &hist); err != nil {
			return err
		}
		bin := len(QueueWaitHistogram)
		for i, n := range QueueWaitHistogram {
			if e.WaitMS <= n {
				bin = i
				break
			}
		}
		hist[bin]++
		hb, err := common.Marshal(hist)
		if err != nil {
			return err
		}
		return tx.Model(&roll).Updates(map[string]any{"count": roll.Count + 1, "wait_ms": roll.WaitMS + e.WaitMS, "histogram": string(hb)}).Error
	})
}

// Process sessions make volatile outbox loss observable after an unclean exit.
type PriorityQueueTelemetrySession struct {
	ID          string `json:"id" gorm:"size:64;primaryKey"`
	Epoch       string `json:"epoch" gorm:"size:64"`
	Pool        string `json:"pool" gorm:"size:64;index"`
	StartedMS   int64  `json:"started_ms"`
	HeartbeatMS int64  `json:"heartbeat_ms"`
	EndedMS     int64  `json:"ended_ms"`
	Pending     int64  `json:"pending"`
	Dropped     int64  `json:"dropped"`
	MaxRunning  int    `json:"max_running"`
}

// Every rebuild appends a revision. The pool policy anchor serializes writers
// across masters without relying on database-specific upsert increments.
func StoreQueueReport(ctx context.Context, r *PriorityQueueReport) error {
	return DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var anchor PriorityQueuePolicy
		if err := lockForUpdate(tx).Where("pool = ? AND revision = 1", r.Pool).First(&anchor).Error; err != nil {
			return err
		}
		var previous PriorityQueueReport
		err := tx.Where("pool = ? AND period = ? AND start_ms = ? AND end_ms = ?", r.Pool, r.Period, r.StartMS, r.EndMS).Order("revision DESC").First(&previous).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		r.Revision = previous.Revision + 1
		return tx.Create(r).Error
	})
}
