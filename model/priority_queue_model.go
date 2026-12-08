package model

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Pool is a digest of namespace and the exact (case-sensitive) upstream model.
// Never use database collation or public-model pattern matching for identity.
type PriorityQueueModel struct {
	Pool                 string `json:"pool" gorm:"size:64;primaryKey"`
	Namespace            string `json:"namespace" gorm:"size:64;index"`
	NamespaceID          string `json:"-" gorm:"size:64;index"`
	ModelName            string `json:"model_name" gorm:"size:128"`
	Revision             int64  `json:"revision"`
	Enabled              bool   `json:"enabled"`
	NextModel            string `json:"next_model" gorm:"size:128"`
	NextSensitiveModel   string `json:"next_sensitive_model" gorm:"size:128"`
	MaxRunning           int    `json:"max_running"`
	MaxRunningCharacters int    `json:"max_running_characters"`
	MaxWaiting           int    `json:"max_waiting"`
	MaxWaitingPerKey     int    `json:"max_waiting_per_key"`
	MaxWaitingPerUser    int    `json:"max_waiting_per_user"`
	MaxWaitSeconds       int    `json:"max_wait_seconds"`
	UpdatedAtMS          int64  `json:"updated_at_ms"`
}

// The digest preserves exact namespace identity on case-insensitive databases.
// Its counter bounds runtime allocation even during concurrent model creation.
type PriorityQueueNamespace struct {
	ID              string `gorm:"size:64;primaryKey"`
	ConfiguredCount int
}

func QueueNamespaceID(namespace string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(namespace)))
}

type PriorityQueueModelChange struct {
	ID          int64  `json:"id" gorm:"primaryKey"`
	Pool        string `json:"pool" gorm:"size:64;uniqueIndex:pq_model_change"`
	Revision    int64  `json:"revision" gorm:"uniqueIndex:pq_model_change"`
	Config      string `json:"config" gorm:"type:text"`
	ActorID     int    `json:"actor_id"`
	Reason      string `json:"reason" gorm:"size:500"`
	CreatedAtMS int64  `json:"created_at_ms"`
}

func ModelQueuePool(namespace, name string) string {
	return fmt.Sprintf("m_%x", sha256.Sum256([]byte(namespace+"\x00"+name)))[:64]
}

func ValidateQueueModelName(name string) error {
	if name == "" || len(name) > 128 || !utf8.ValidString(name) || strings.IndexFunc(name, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return errors.New("upstream model name must be 1..128 UTF-8 bytes without whitespace or controls")
	}
	return nil
}

func (m PriorityQueueModel) Validate() error {
	if err := ValidateQueueModelName(m.ModelName); err != nil {
		return err
	}
	for _, target := range []string{m.NextModel, m.NextSensitiveModel} {
		if target != "" {
			if err := ValidateQueueModelName(target); err != nil {
				return fmt.Errorf("invalid next model: %w", err)
			}
		}
	}
	if m.MaxRunningCharacters < 0 || m.MaxRunningCharacters > 2147483647 || m.MaxRunning < 1 || m.MaxRunning > 10000 || m.MaxWaiting < 1 || m.MaxWaiting > 10000 || m.MaxWaitingPerKey < 1 || m.MaxWaitingPerKey > 10000 || m.MaxWaitingPerUser < 1 || m.MaxWaitingPerUser > 10000 || m.MaxWaitSeconds < 1 || m.MaxWaitSeconds > 86400 {
		return errors.New("invalid model queue capacity or waiting timeout")
	}
	return nil
}

func QueueModels(ctx context.Context, namespace string) ([]PriorityQueueModel, error) {
	rows := []PriorityQueueModel{}
	err := DB.WithContext(ctx).Where("namespace_id = ?", QueueNamespaceID(namespace)).Order("pool").Limit(129).Find(&rows).Error
	if err == nil && len(rows) > 128 {
		err = errors.New("at most 128 configured model queues per namespace")
	}
	return rows, err
}

// Saving desired configuration is independent of Redis availability. Redis
// activation is reconciled separately and must be reported as pending on failure.
func SaveQueueModel(ctx context.Context, namespace string, next PriorityQueueModel, expected int64, actor int, reason string) (PriorityQueueModel, error) {
	reason = strings.TrimSpace(reason)
	if expected < 0 || expected >= 1<<31 || reason == "" || len(reason) > 500 {
		return next, errors.New("expected_revision and reason (1..500 bytes) required")
	}
	if err := next.Validate(); err != nil {
		return next, err
	}
	next.Pool, next.Namespace, next.Revision = ModelQueuePool(namespace, next.ModelName), namespace, expected+1
	next.NamespaceID = QueueNamespaceID(namespace)
	next.UpdatedAtMS = time.Now().UnixMilli()
	err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if expected == 0 {
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&PriorityQueueNamespace{ID: next.NamespaceID}).Error; err != nil {
				return err
			}
			reserved := tx.Model(&PriorityQueueNamespace{}).Where("id = ? AND configured_count < ?", next.NamespaceID, 128).Update("configured_count", gorm.Expr("configured_count + 1"))
			if reserved.Error != nil {
				return reserved.Error
			}
			if reserved.RowsAffected != 1 {
				return errors.New("at most 128 configured model queues per namespace")
			}
			if err := tx.Create(&next).Error; err != nil {
				return err
			}
		} else {
			result := tx.Model(&PriorityQueueModel{}).Where("pool = ? AND revision = ?", next.Pool, expected).Select("enabled", "next_model", "next_sensitive_model", "max_running", "max_running_characters", "max_waiting", "max_waiting_per_key", "max_waiting_per_user", "max_wait_seconds", "revision", "updated_at_ms").Updates(&next)
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return ErrQueueRevisionConflict
			}
		}
		raw, err := common.Marshal(next)
		if err != nil {
			return err
		}
		return tx.Create(&PriorityQueueModelChange{Pool: next.Pool, Revision: next.Revision, Config: string(raw), ActorID: actor, Reason: reason, CreatedAtMS: next.UpdatedAtMS}).Error
	})
	if err != nil && expected == 0 {
		var existing PriorityQueueModel
		if DB.WithContext(ctx).Where("pool = ?", next.Pool).First(&existing).Error == nil {
			return next, ErrQueueRevisionConflict
		}
	}
	return next, err
}
