package admission

import (
	"context"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
)

var modelRuntimeManager struct {
	sync.Mutex
	ctx context.Context
}

func ensureModelRuntime(s *Scheduler) error {
	modelRuntimeManager.Lock()
	ctx := modelRuntimeManager.ctx
	modelRuntimeManager.Unlock()
	if ctx == nil || s.cfg.ModelRevision == 0 {
		return nil
	}
	if value, ok := poolRuntimes.Load(s.Pool()); ok {
		cfg := value.(*Runtime).scheduler.cfg
		if cfg.ModelRevision == s.cfg.ModelRevision && cfg.ModelEnabled == s.cfg.ModelEnabled && cfg.fingerprint() == s.policy {
			return ctx.Err()
		}
	}
	return reconcileModelRuntime(ctx, s)
}

func reconcileModelRuntime(ctx context.Context, s *Scheduler) error {
	state, err := s.SyncModel(ctx)
	if err != nil {
		return err
	}
	// Never replace an active generation's telemetry runtime while it drains.
	if state.ActivationPending {
		raw, err := s.client.HGet(ctx, s.cfg.prefix()+"model_control", "active").Result()
		if err != nil {
			return err
		}
		var active Config
		if err := common.UnmarshalJsonStr(raw, &active); err != nil {
			return err
		}
		if active.ModelRevision == 0 {
			return nil
		}
		s = New(active, s.client)
	} else if state.ActiveRevision != s.cfg.ModelRevision {
		return ErrPolicyMismatch
	}
	_, err = StartRuntimeFor(ctx, s)
	return err
}

// Runtimes are bounded by the configured-model limit; arbitrary unconfigured
// models only register bypass leases and never allocate telemetry goroutines.
func StartConfiguredRuntimes(parent context.Context) (func(), error) {
	if Scope() != "model" {
		r, err := StartRuntime(parent)
		if err != nil {
			return nil, err
		}
		return r.Stop, nil
	}
	ctx, cancel := context.WithCancel(parent)
	schedulers, err := ConfiguredSchedulers(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	for _, s := range schedulers[1:] {
		if err = reconcileModelRuntime(ctx, s); err != nil {
			cancel()
			poolRuntimes.Range(func(_, value any) bool { value.(*Runtime).Stop(); return true })
			return nil, err
		}
	}
	modelRuntimeManager.Lock()
	modelRuntimeManager.ctx = ctx
	modelRuntimeManager.Unlock()
	for _, s := range schedulers[1:] {
		if err = s.ReconcilePressure(ctx); err != nil {
			common.SysError("model pressure reconciliation delayed: " + err.Error())
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				list, err := ConfiguredSchedulers(ctx)
				if err != nil {
					common.SysError("model queue reconciliation delayed: " + err.Error())
					continue
				}
				for _, s := range list[1:] {
					if err := ensureModelRuntime(s); err != nil && ctx.Err() == nil {
						common.SysError("model queue reconciliation delayed: " + err.Error())
					}
					if err := s.ReconcilePressure(ctx); err != nil && ctx.Err() == nil {
						common.SysError("model pressure reconciliation delayed: " + err.Error())
					}
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
			modelRuntimeManager.Lock()
			modelRuntimeManager.ctx = nil
			modelRuntimeManager.Unlock()
			stopPressureWorkers()
			poolRuntimes.Range(func(_, value any) bool { value.(*Runtime).Stop(); return true })
		})
	}, nil
}
