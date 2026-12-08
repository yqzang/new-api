package admission

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"gorm.io/gorm"
)

func Scope() string {
	if value := os.Getenv("PRIORITY_QUEUE_SCOPE"); value != "" {
		return value
	}
	return "global"
}

func ModelScheduler(cfg Config, row model.PriorityQueueModel) (*Scheduler, error) {
	if !common.RedisEnabled || common.RDB == nil {
		return nil, errors.New("priority queue requires Redis")
	}
	if err := row.Validate(); err != nil {
		return nil, err
	}
	cfg.Pool, cfg.ModelName, cfg.ModelRevision, cfg.ModelEnabled = row.Pool, row.ModelName, row.Revision, row.Enabled
	cfg.NextModel, cfg.NextSensitiveModel = row.NextModel, row.NextSensitiveModel
	cfg.MaxRunning, cfg.MaxWaiting = row.MaxRunning, row.MaxWaiting
	cfg.MaxRunningCharacters = row.MaxRunningCharacters
	cfg.MaxWaitingPerKey, cfg.MaxWaitingPerUser, cfg.MaxWaitSeconds = row.MaxWaitingPerKey, row.MaxWaitingPerUser, row.MaxWaitSeconds
	s := New(cfg, common.RDB)
	if row.Revision > 0 && row.Enabled {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		requirement, _, err := model.LoadPressurePolicy(ctx, row.Pool)
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, err
		}
		if err == nil && requirement.Guard {
			raw, marshalErr := common.Marshal(requirement)
			if marshalErr != nil {
				return nil, marshalErr
			}
			s.pressureRequirement = string(raw)
		}
	}
	return s, nil
}

func ForModel(ctx context.Context, name string) (*Scheduler, error) {
	if Scope() != "model" {
		return Current()
	}
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}
	if err = model.ValidateQueueModelName(name); err != nil {
		return nil, err
	}
	row := model.PriorityQueueModel{}
	err = model.DB.WithContext(ctx).Where("pool = ?", model.ModelQueuePool(cfg.Pool, name)).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		row = model.PriorityQueueModel{Pool: model.ModelQueuePool(cfg.Pool, name), Namespace: cfg.Pool, ModelName: name,
			MaxRunning: cfg.MaxRunning, MaxRunningCharacters: cfg.MaxRunningCharacters, MaxWaiting: cfg.MaxWaiting, MaxWaitingPerKey: cfg.MaxWaitingPerKey, MaxWaitingPerUser: cfg.MaxWaitingPerUser, MaxWaitSeconds: cfg.MaxWaitSeconds}
	} else if err != nil {
		return nil, err
	}
	s, err := ModelScheduler(cfg, row)
	if err == nil {
		err = ensureModelRuntime(s)
	}
	return s, err
}

// Management always selects an explicit pool in model mode. Historical global
// reports remain accessible by selecting the original namespace pool.
func ForPool(ctx context.Context, pool string) (*Scheduler, error) {
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}
	if pool == cfg.Pool || (pool == "" && Scope() == "global") {
		return Current()
	}
	var row model.PriorityQueueModel
	if err = model.DB.WithContext(ctx).Where("pool = ? AND namespace_id = ?", pool, model.QueueNamespaceID(cfg.Pool)).First(&row).Error; err != nil {
		return nil, errors.New("select a configured model queue")
	}
	return ModelScheduler(cfg, row)
}

func ConfiguredSchedulers(ctx context.Context) ([]*Scheduler, error) {
	s, err := Current()
	if err != nil {
		return nil, err
	}
	result := []*Scheduler{s}
	rows, err := model.QueueModels(ctx, s.cfg.Pool)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		next, err := ModelScheduler(s.cfg, row)
		if err != nil {
			return nil, err
		}
		result = append(result, next)
	}
	return result, nil
}

type ModelActivation struct {
	ActiveRevision    int64   `json:"active_revision"`
	DesiredRevision   int64   `json:"desired_revision"`
	ActivationPending bool    `json:"activation_pending"`
	ActiveConfig      *Config `json:"active_config,omitempty"`
}

// ModelStatus observes activation without cleanup, reconciliation or any writes.
func (s *Scheduler) ModelStatus(ctx context.Context) (ModelActivation, error) {
	state := ModelActivation{ActiveRevision: -1, DesiredRevision: s.cfg.ModelRevision, ActivationPending: true}
	if s.cfg.ModelName == "" {
		return ModelActivation{}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	values, err := s.client.HMGet(ctx, s.cfg.prefix()+"model_control", "active", "desired").Result()
	if err != nil {
		return state, err
	}
	if values[1] != nil {
		var desired Config
		if err = common.UnmarshalJsonStr(values[1].(string), &desired); err != nil {
			return state, err
		}
		state.DesiredRevision = max(state.DesiredRevision, desired.ModelRevision)
	}
	if values[0] != nil {
		var active Config
		if err = common.UnmarshalJsonStr(values[0].(string), &active); err != nil {
			return state, err
		}
		state.ActiveRevision, state.ActiveConfig = active.ModelRevision, &active
		state.ActivationPending = active.ModelRevision != state.DesiredRevision
	}
	return state, nil
}

func (s *Scheduler) SyncModel(ctx context.Context) (ModelActivation, error) {
	if s.cfg.ModelName == "" {
		return ModelActivation{}, nil
	}
	v, err := s.step(ctx, "configure", "", s.policy, Request{})
	if err != nil {
		return ModelActivation{}, err
	}
	if v[0] < 0 {
		return ModelActivation{}, ErrPolicyMismatch
	}
	return ModelActivation{ActiveRevision: v[0], DesiredRevision: v[1], ActivationPending: v[2] != 0}, nil
}

func (s *Scheduler) Queued() bool { return s.cfg.ModelName == "" || s.cfg.ModelEnabled }

func (s *Scheduler) PressureBinding() (modelName string, modelRevision int64, staticCap int, enabled bool) {
	return s.cfg.ModelName, s.cfg.ModelRevision, s.cfg.MaxRunning, s.cfg.ModelEnabled
}

// Defaults are part of the versioned model configuration, activated after drain.
func (s *Scheduler) HandoverTarget(sensitive bool) string {
	if s.cfg.ModelName == "" || !s.cfg.ModelEnabled {
		return ""
	}
	if sensitive {
		return s.cfg.NextSensitiveModel
	}
	return s.cfg.NextModel
}

func (s *Scheduler) Serving() bool {
	return Enabled() && s.Queued() && ((s.cfg.ModelName == "" && Scope() == "global") || (s.cfg.ModelName != "" && Scope() == "model"))
}
