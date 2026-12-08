package admission

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"html/template"
	"sort"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
)

var ReportLocation = time.FixedZone("Asia/Shanghai", 8*60*60)

// ReportWindow returns local calendar boundaries; all database times are UTC ms.
func ReportWindow(period string, at time.Time) (time.Time, time.Time, error) {
	at = at.In(ReportLocation)
	start := time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0, ReportLocation)
	switch period {
	case "daily":
		return start, start.AddDate(0, 0, 1), nil
	case "weekly":
		start = start.AddDate(0, 0, -(int(start.Weekday())+6)%7)
		return start, start.AddDate(0, 0, 7), nil
	case "monthly":
		start = time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, ReportLocation)
		return start, start.AddDate(0, 1, 0), nil
	default:
		return time.Time{}, time.Time{}, errors.New("period must be daily, weekly or monthly")
	}
}

type ReportGroup struct {
	Priority                int              `json:"business_score"`
	Bucket                  int              `json:"length_bucket"`
	Policy                  int64            `json:"admit_policy"`
	Arrivals                int64            `json:"arrivals"`
	Admitted                int64            `json:"admitted"`
	Unresolved              int64            `json:"unresolved"`
	Outcomes                map[string]int64 `json:"queue_outcomes"`
	WaitHistogram           []int64          `json:"wait_histogram"`
	WaitSumMS               int64            `json:"wait_sum_ms"`
	WaitP50MS               *int64           `json:"wait_p50_upper_ms"`
	WaitP95MS               *int64           `json:"wait_p95_upper_ms"`
	WaitP99MS               *int64           `json:"wait_p99_upper_ms"`
	ScoreSum                float64          `json:"admitted_score_sum"`
	BusinessContributionSum float64          `json:"admitted_business_contribution_sum"`
	LengthContributionSum   float64          `json:"admitted_length_contribution_sum"`
	InitialLengthScoreSum   int64            `json:"admitted_initial_length_score_sum"`
	AgingProgressSum        float64          `json:"admitted_aging_progress_sum"`
	AgingSaturated          int64            `json:"admitted_aging_saturated_count"`
}

type BusinessReport struct {
	Pool               string           `json:"pool"`
	ModelName          string           `json:"model_name,omitempty"`
	Period             string           `json:"period"`
	Timezone           string           `json:"timezone"`
	StartMS            int64            `json:"start_ms"`
	EndMS              int64            `json:"end_ms"`
	GeneratedMS        int64            `json:"generated_ms"`
	DataStatus         string           `json:"data_status"`
	Health             TelemetryHealth  `json:"telemetry"`
	Arrivals           int64            `json:"arrival_cohort_count"`
	Completed          int64            `json:"completion_window_count"`
	InferenceResults   map[string]int64 `json:"completion_results"`
	BillingResults     map[string]int64 `json:"completion_billing_results"`
	ActualUsageCount   int64            `json:"completion_actual_usage_count"`
	InputTokens        int64            `json:"completion_input_tokens"`
	OutputTokens       int64            `json:"completion_output_tokens"`
	SettledQuota       int64            `json:"completion_settled_quota"`
	FirstProtocolCount int64            `json:"completion_first_protocol_count"`
	FirstContentCount  int64            `json:"completion_first_content_count"`
	SlotOccupiedMS     int64            `json:"slot_occupied_ms"`
	OpenPermits        int64            `json:"open_permits"`
	HistogramUpperMS   []int64          `json:"histogram_upper_ms"`
	Groups             []ReportGroup    `json:"arrival_groups"`
	Notes              []string         `json:"notes"`
}

// BuildReport uses batched metadata facts. Raw prompts, keys and provider errors
// never enter the report. Completed traffic and arrival cohorts stay distinct.
func (s *Scheduler) BuildReport(ctx context.Context, period string, start, end time.Time, actor int, reason string) (model.PriorityQueueReport, error) {
	var record model.PriorityQueueReport
	if end.Sub(start) <= 0 || end.Sub(start) > 32*24*time.Hour {
		return record, errors.New("invalid report window")
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	health, err := s.TelemetryHealth(ctx)
	if err != nil {
		return record, err
	}
	now := time.Now().UnixMilli()
	report := BusinessReport{Pool: s.cfg.Pool, ModelName: s.cfg.ModelName, Period: period, Timezone: "Asia/Shanghai", StartMS: start.UnixMilli(), EndMS: end.UnixMilli(), GeneratedMS: now, DataStatus: health.DataStatus, Health: health, InferenceResults: map[string]int64{}, BillingResults: map[string]int64{}, HistogramUpperMS: model.QueueWaitHistogram, Groups: []ReportGroup{}, Notes: []string{
		"Arrival cohort uses enqueued_ms; completion window uses end_ms; intervals are left-closed/right-open.",
		"Wait quantiles combine terminal queue outcomes within each group and are histogram upper bounds; null means no observations or an overflow bucket.",
		"slot_occupied_ms measures admission permits, not GPU utilization. Open permits are clipped at report generation.",
		"Actual usage coverage excludes local estimates. First protocol response is not semantic first-content TTFT.",
		"Business scores are numeric snapshots; key categories, security routing and SLO targets are unconfigured.",
		"Reports are descriptive; publishing a policy requires administrator action. Historical data before telemetry coverage cannot be reconstructed.",
	}}
	if health.StartedMS == 0 || start.UnixMilli() < health.StartedMS {
		report.DataStatus = "incomplete"
	}
	if end.UnixMilli()+5*60*1000 > now && report.DataStatus == "complete" {
		report.DataStatus = "provisional"
	}
	groups := map[string]*ReportGroup{}
	cursor := ""
	for {
		var rows []model.PriorityQueueRequest
		err = model.DB.WithContext(ctx).Where("pool = ? AND id > ?", s.cfg.Pool, cursor).Where("(enqueued_ms >= ? AND enqueued_ms < ?) OR (end_ms >= ? AND end_ms < ?) OR (admitted_ms > 0 AND admitted_ms < ? AND (released_ms = 0 OR released_ms > ?))", report.StartMS, report.EndMS, report.StartMS, report.EndMS, report.EndMS, report.StartMS).Order("id ASC").Limit(500).Find(&rows).Error
		if err != nil {
			return record, err
		}
		if len(rows) == 0 {
			break
		}
		for _, r := range rows {
			cursor = r.ID
			if r.EnqueuedMS >= report.StartMS && r.EnqueuedMS < report.EndMS {
				report.Arrivals++
				key := fmt.Sprintf("%d/%d/%d", r.Priority, r.Bucket, r.AdmitPolicy)
				g := groups[key]
				if g == nil {
					g = &ReportGroup{Priority: r.Priority, Bucket: r.Bucket, Policy: r.AdmitPolicy, Outcomes: map[string]int64{}, WaitHistogram: make([]int64, len(model.QueueWaitHistogram)+1)}
					groups[key] = g
				}
				g.Arrivals++
				g.Outcomes[r.QueueOutcome]++
				if r.QueueOutcome == "" {
					g.Unresolved++
				} else {
					if r.QueueOutcome == "admitted" {
						g.Admitted++
						g.ScoreSum += r.Score
						g.BusinessContributionSum += r.BusinessContribution
						g.LengthContributionSum += r.LengthContribution
						g.InitialLengthScoreSum += int64(r.InitialLengthScore)
						g.AgingProgressSum += r.AgingProgress
						if r.AgingProgress >= 1 {
							g.AgingSaturated++
						}
					}
					bin := len(model.QueueWaitHistogram)
					for i, n := range model.QueueWaitHistogram {
						if r.WaitMS <= n {
							bin = i
							break
						}
					}
					g.WaitHistogram[bin]++
					g.WaitSumMS += r.WaitMS
				}
			}
			if r.EndMS >= report.StartMS && r.EndMS < report.EndMS {
				report.Completed++
				report.InferenceResults[r.InferenceResult]++
				report.BillingResults[r.BillingResult]++
				if r.UsageSource == "upstream" && r.InputTokens != nil && r.OutputTokens != nil {
					report.ActualUsageCount++
					report.InputTokens += *r.InputTokens
					report.OutputTokens += *r.OutputTokens
				}
				if r.BillingResult == "settled" && r.Quota != nil {
					report.SettledQuota += *r.Quota
				}
				if r.FirstProtocolMS != nil {
					report.FirstProtocolCount++
				}
				if r.FirstContentMS != nil {
					report.FirstContentCount++
				}
			}
			if r.AdmittedMS > 0 && r.AdmittedMS < report.EndMS {
				released := r.ReleasedMS
				if released == 0 {
					released = now
					report.OpenPermits++
				}
				report.SlotOccupiedMS += max(int64(0), min(released, min(report.EndMS, now))-max(r.AdmittedMS, report.StartMS))
			}
		}
	}
	for _, g := range groups {
		count := g.Arrivals - g.Unresolved
		quantiles := []**int64{&g.WaitP50MS, &g.WaitP95MS, &g.WaitP99MS}
		for i, pct := range []int64{50, 95, 99} {
			if count == 0 {
				continue
			}
			target := (count*pct + 99) / 100
			var sum int64
			for b, n := range g.WaitHistogram {
				sum += n
				if sum >= target {
					if b < len(model.QueueWaitHistogram) {
						value := model.QueueWaitHistogram[b]
						*quantiles[i] = &value
					}
					break
				}
			}
		}
		if g.Unresolved > 0 && report.DataStatus == "complete" {
			report.DataStatus = "provisional"
		}
		report.Groups = append(report.Groups, *g)
	}
	sort.Slice(report.Groups, func(i, j int) bool {
		a, b := report.Groups[i], report.Groups[j]
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		if a.Bucket != b.Bucket {
			return a.Bucket < b.Bucket
		}
		return a.Policy < b.Policy
	})
	raw, err := common.Marshal(report)
	if err != nil {
		return record, err
	}
	var html bytes.Buffer
	if err = reportTemplate.Execute(&html, report); err != nil {
		return record, err
	}
	record = model.PriorityQueueReport{ActorID: actor, Reason: reason, Pool: s.cfg.Pool, Period: period, StartMS: report.StartMS, EndMS: report.EndMS, Status: report.DataStatus, Complete: report.DataStatus == "complete", GeneratedMS: now, JSON: model.QueueReportContent(raw), HTML: model.QueueReportContent(html.String())}
	err = model.StoreQueueReport(ctx, &record)
	return record, err
}

var reportTemplate = template.Must(template.New("queue-report").Funcs(template.FuncMap{
	"average": func(sum float64, count int64) string {
		if count == 0 {
			return "—"
		}
		return fmt.Sprintf("%.2f", sum/float64(count))
	},
	"quantile": func(value *int64) string {
		if value == nil {
			return "—"
		}
		return fmt.Sprint(*value)
	},
}).Parse(`<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>new-api Priority Queue Report</title><h1>new-api 优先队列报告 / {{.Period}}</h1>
<p>Pool: {{.Pool}} · Asia/Shanghai · [{{.StartMS}}, {{.EndMS}}) UTC ms · 生成 {{.GeneratedMS}}</p>
{{if .ModelName}}<p>Model: {{.ModelName}}</p>{{end}}
<p>数据状态: {{.DataStatus}} · 到达 {{.Arrivals}} · 完成 {{.Completed}} · 实际用量覆盖 {{.ActualUsageCount}}/{{.Completed}} · 占槽毫秒 {{.SlotOccupiedMS}} · 未释放名额 {{.OpenPermits}}</p>
<p>上游输入/输出 Token: {{.InputTokens}} / {{.OutputTokens}} · 已结算 quota: {{.SettledQuota}} · 推理结果: {{.InferenceResults}} · 结算结果: {{.BillingResults}}</p>
<p>埋点积压 {{.Health.Backlog}} · 调度丢失 {{.Health.Gaps}} · 应用丢失 {{.Health.AppDropped}} · 非正常会话 {{.Health.UncleanSessions}} · 无效事件 {{.Health.InvalidEvents}}</p>
<table border="1" cellpadding="6"><caption>到达 cohort：按业务分、长度桶、准入策略分组；等待统计包含所有已终结排队结果，单位毫秒</caption><tr><th>业务分</th><th>长度桶 (0..9)</th><th>准入策略</th><th>到达 / 准入 / 未决</th><th>排队结果</th><th>P50 / P95 / P99 上界</th><th>获准平均总分</th><th>获准平均业务 / 长度贡献</th><th>平均补偿进度 / 饱和数</th><th>等待直方图</th></tr>
{{range .Groups}}<tr><td>{{.Priority}}</td><td>{{.Bucket}}</td><td>{{.Policy}}</td><td>{{.Arrivals}} / {{.Admitted}} / {{.Unresolved}}</td><td>{{.Outcomes}}</td><td>{{quantile .WaitP50MS}} / {{quantile .WaitP95MS}} / {{quantile .WaitP99MS}}</td><td>{{average .ScoreSum .Admitted}}</td><td>{{average .BusinessContributionSum .Admitted}} / {{average .LengthContributionSum .Admitted}}</td><td>{{average .AgingProgressSum .Admitted}} / {{.AgingSaturated}}</td><td>{{.WaitHistogram}}</td></tr>{{end}}</table><p>直方图桶上界(ms): {{.HistogramUpperMS}}，最后一桶为溢出。</p><ul>{{range .Notes}}<li>{{.}}</li>{{end}}</ul></html>`))
