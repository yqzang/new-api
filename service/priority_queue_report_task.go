package service

import (
	"context"
	"time"

	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service/admission"
)

// One leased dispatcher enumerates missing calendar windows after restarts.
// Never creates misleading pre-instrumentation history.
type PriorityQueueReportHandler struct{}

func (PriorityQueueReportHandler) Type() string            { return "priority_queue_reports" }
func (PriorityQueueReportHandler) Enabled() bool           { return admission.Enabled() }
func (PriorityQueueReportHandler) Interval() time.Duration { return time.Minute }
func (PriorityQueueReportHandler) NewPayload() any         { return struct{}{} }
func (PriorityQueueReportHandler) Run(ctx context.Context, task *model.SystemTask, runnerID string) {
	schedulers, err := admission.ConfiguredSchedulers(ctx)
	if err != nil {
		failSystemTask(task, runnerID, err)
		return
	}
	count := 0
	now := time.Now()
	for _, s := range schedulers {
		health, err := s.TelemetryHealth(ctx)
		if err != nil {
			failSystemTask(task, runnerID, err)
			return
		}
		for _, period := range []string{"daily", "weekly", "monthly"} {
			start, end, err := admission.ReportWindow(period, time.UnixMilli(health.StartedMS))
			if err != nil {
				failSystemTask(task, runnerID, err)
				return
			}
			delay := 10 * time.Minute
			if period == "weekly" {
				delay = 20 * time.Minute
			}
			if period == "monthly" {
				delay = 30 * time.Minute
			}
			for health.StartedMS > 0 && end.Add(delay).Before(now) && count < 20 {
				var existing int64
				if err = model.DB.WithContext(ctx).Model(&model.PriorityQueueReport{}).Where("pool = ? AND period = ? AND start_ms = ? AND end_ms = ?", s.Pool(), period, start.UnixMilli(), end.UnixMilli()).Count(&existing).Error; err != nil {
					failSystemTask(task, runnerID, err)
					return
				}
				if existing == 0 {
					if _, err = s.BuildReport(ctx, period, start, end, 0, "scheduled calendar report"); err != nil {
						failSystemTask(task, runnerID, err)
						return
					}
					count++
				}
				start, end, err = admission.ReportWindow(period, end)
				if err != nil {
					failSystemTask(task, runnerID, err)
					return
				}
			}
		}
	}
	if err = model.FinishSystemTask(task.TaskID, runnerID, model.SystemTaskStatusSucceeded, map[string]int{"reports_created": count}, ""); err != nil {
		logSystemTaskLockError(ctx, task, err)
	}
}
