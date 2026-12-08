package controller

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service/admission"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

func AdminQueueOverview(c *gin.Context) {
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	snapshot, err := s.Snapshot(c.Request.Context(), false)
	if err != nil {
		queueOperationError(c, err)
		return
	}
	health, err := s.TelemetryHealth(c.Request.Context())
	if err != nil {
		queueOperationError(c, err)
		return
	}
	desired, err := model.ActiveQueuePolicy(s.Pool())
	if errors.Is(err, gorm.ErrRecordNotFound) {
		desired = model.DefaultQueuePolicy()
	} else if err != nil {
		queueOperationError(c, err)
		return
	}
	offset, _ := strconv.Atoi(c.DefaultQuery("offset", "0"))
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "50"))
	if offset < 0 || limit < 1 || limit > 50 {
		c.JSON(400, gin.H{"success": false, "message": "offset >= 0 and limit 1..50 required"})
		return
	}
	// Slice copies keep the shared two-second snapshot immutable.
	waiting := snapshot.Waiting[min(offset, len(snapshot.Waiting)):min(offset+limit, len(snapshot.Waiting))]
	running := snapshot.Running[:min(limit, len(snapshot.Running))]
	stats, err := s.Stats(c.Request.Context(), 1)
	if err != nil {
		queueOperationError(c, err)
		return
	}
	config := stats.Config
	if snapshot.ActiveConfig != nil {
		config = *snapshot.ActiveConfig
	}
	state, err := s.ModelStatus(c.Request.Context())
	if err != nil {
		queueOperationError(c, err)
		return
	}
	enabled := admission.Enabled() && ((config.ModelName == "" && admission.Scope() == "global") || (config.ModelName != "" && config.ModelEnabled && admission.Scope() == "model"))
	c.JSON(200, gin.H{"success": true, "data": gin.H{
		"enabled": enabled, "ready": snapshot.Ready, "activation": queueActivation(state), "snapshot_id": snapshot.ID, "generated_at_ms": snapshot.AtMS,
		"compatible": snapshot.Compatible, "policy": snapshot.Policy, "desired_policy": desired, "config": queueConfig(config),
		"waiting_count": len(snapshot.Waiting), "waiting": waiting, "concurrency": len(snapshot.Running), "active_requests": running,
		"running_count": len(snapshot.Running), "running": running, "telemetry": health,
	}})
}

type queuePolicyChange struct {
	Policy           model.QueuePolicy `json:"policy"`
	ExpectedRevision int64             `json:"expected_revision"`
	OperationID      string            `json:"operation_id"`
	Reason           string            `json:"reason"`
	PreviewID        string            `json:"preview_id"`
}

// Hash binds the preview to the exact proposal, actor, expected revision and reason.
func (r *queuePolicyChange) validateAndHash(actor int) (string, error) {
	r.Reason = strings.TrimSpace(r.Reason)
	if r.ExpectedRevision < 1 || len(r.OperationID) < 8 || len(r.OperationID) > 64 || len(r.Reason) < 1 || len(r.Reason) > 500 {
		return "", errors.New("expected_revision, operation_id and reason required")
	}
	r.Policy.Revision = r.ExpectedRevision + 1
	if err := r.Policy.Validate(); err != nil {
		return "", err
	}
	if !reflect.DeepEqual(r.Policy.CharLimits, model.DefaultQueuePolicy().CharLimits) {
		return "", errors.New("character thresholds require a drained coordinated upgrade")
	}
	raw, err := common.Marshal([]any{r.Policy, r.ExpectedRevision, r.OperationID, r.Reason, actor})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw)), nil
}

func AdminQueuePolicyPreview(c *gin.Context) {
	var request queuePolicyChange
	if err := c.ShouldBindJSON(&request); err != nil {
		queueOperationError(c, err)
		return
	}
	hash, err := request.validateAndHash(c.GetInt("id"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	snap, err := s.Snapshot(c.Request.Context(), true)
	if err != nil {
		queueOperationError(c, err)
		return
	}
	state, err := s.ModelStatus(c.Request.Context())
	if err != nil {
		queueOperationError(c, err)
		return
	}
	if !snap.Ready || !snap.Compatible || !s.Serving() || state.ActivationPending {
		c.JSON(409, gin.H{"success": false, "message": "model queue is not active or is draining"})
		return
	}
	desired, err := model.ActiveQueuePolicy(s.Pool())
	if err != nil {
		queueOperationError(c, err)
		return
	}
	if desired.Revision != request.ExpectedRevision || snap.Policy.Revision != request.ExpectedRevision {
		queueOperationError(c, model.ErrQueueRevisionConflict)
		return
	}
	candidates := []admission.QueueEntry{}
	for _, e := range snap.Waiting {
		if !e.LeaseExpired {
			candidates = append(candidates, e)
		}
	}
	next := admission.RankEntries(candidates, request.Policy, snap.AtMS)
	previewID := uuid.NewString()
	if err = common.RDB.Set(c.Request.Context(), "admission:{"+s.Pool()+"}:preview:"+previewID, hash, 2*time.Minute).Err(); err != nil {
		queueOperationError(c, err)
		return
	}
	c.JSON(200, gin.H{"success": true, "data": gin.H{"preview_id": previewID, "snapshot_id": snap.ID, "generated_at_ms": snap.AtMS, "current_policy": snap.Policy, "proposed_policy": request.Policy, "before": snap.Waiting[:min(50, len(snap.Waiting))], "after": next[:min(50, len(next))], "total_waiting": len(candidates), "expires_in_seconds": 120}})
}

func AdminQueuePolicyPublish(c *gin.Context) {
	var request queuePolicyChange
	if err := c.ShouldBindJSON(&request); err != nil {
		queueOperationError(c, err)
		return
	}
	hash, err := request.validateAndHash(c.GetInt("id"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	// A committed operation remains retryable even after its preview expires.
	var committed model.PriorityQueuePolicyOperation
	err = model.DB.WithContext(c.Request.Context()).Where("pool = ? AND operation_id = ?", s.Pool(), request.OperationID).First(&committed).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		queueOperationError(c, err)
		return
	}
	receipt := hash
	if errors.Is(err, gorm.ErrRecordNotFound) {
		snap, snapshotErr := s.Snapshot(c.Request.Context(), true)
		if snapshotErr != nil {
			queueOperationError(c, snapshotErr)
			return
		}
		state, stateErr := s.ModelStatus(c.Request.Context())
		if stateErr != nil {
			queueOperationError(c, stateErr)
			return
		}
		if !snap.Ready || !snap.Compatible || !s.Serving() || state.ActivationPending {
			c.JSON(409, gin.H{"success": false, "message": "model queue is not active or is draining"})
			return
		}
		receipt, err = common.RDB.Get(c.Request.Context(), "admission:{"+s.Pool()+"}:preview:"+request.PreviewID).Result()
	}
	if err != nil || receipt != hash {
		c.JSON(409, gin.H{"success": false, "message": "preview expired or proposal changed; preview again"})
		return
	}
	p, err := model.PublishQueuePolicy(s.Pool(), request.OperationID, hash, request.Reason, c.GetInt("id"), request.ExpectedRevision, request.Policy)
	if err != nil {
		queueOperationError(c, err)
		return
	}
	revision, activationErr := s.ActivatePolicy(c.Request.Context(), p)
	status := http.StatusOK
	if activationErr != nil {
		status = http.StatusAccepted
	}
	c.JSON(status, gin.H{"success": true, "data": gin.H{"desired_policy": p, "active_revision": revision, "activation_pending": activationErr != nil}})
}

func AdminQueuePolicyHistory(c *gin.Context) {
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	var rows []model.PriorityQueuePolicy
	if err = model.DB.WithContext(c.Request.Context()).Where("pool = ?", s.Pool()).Order("revision DESC").Limit(50).Find(&rows).Error; err != nil {
		queueOperationError(c, err)
		return
	}
	c.JSON(200, gin.H{"success": true, "data": rows})
}

func AdminQueueReports(c *gin.Context) {
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	var rows []model.PriorityQueueReport
	if err = model.DB.WithContext(c.Request.Context()).Omit("json", "html").Where("pool = ?", s.Pool()).Order("generated_ms DESC, id DESC").Limit(50).Find(&rows).Error; err != nil {
		queueOperationError(c, err)
		return
	}
	c.JSON(200, gin.H{"success": true, "data": rows})
}

func AdminQueueBuildReport(c *gin.Context) {
	var request struct {
		Period string `json:"period"`
		Date   string `json:"date"`
		Reason string `json:"reason"`
	}
	if err := c.ShouldBindJSON(&request); err != nil {
		queueOperationError(c, err)
		return
	}
	if len(strings.TrimSpace(request.Reason)) == 0 || len(request.Reason) > 500 {
		queueOperationError(c, errors.New("reason required (1..500)"))
		return
	}
	at, err := time.ParseInLocation("2006-01-02", request.Date, admission.ReportLocation)
	if err != nil {
		queueOperationError(c, err)
		return
	}
	if at.After(time.Now()) {
		queueOperationError(c, errors.New("future report dates are not supported"))
		return
	}
	start, end, err := admission.ReportWindow(request.Period, at)
	if err != nil {
		queueOperationError(c, err)
		return
	}
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	r, err := s.BuildReport(c.Request.Context(), request.Period, start, end, c.GetInt("id"), request.Reason)
	if err != nil {
		queueOperationError(c, err)
		return
	}
	c.JSON(200, gin.H{"success": true, "data": r})
}

func AdminQueueDownloadReport(c *gin.Context) {
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id < 1 {
		queueOperationError(c, errors.New("invalid report id"))
		return
	}
	var r model.PriorityQueueReport
	if err = model.DB.WithContext(c.Request.Context()).Where("id = ? AND pool = ?", id, s.Pool()).First(&r).Error; err != nil {
		c.JSON(404, gin.H{"success": false, "message": "report not found"})
		return
	}
	format := c.DefaultQuery("format", "json")
	if format != "json" && format != "html" {
		queueOperationError(c, errors.New("format must be json or html"))
		return
	}
	c.Header("Cache-Control", "no-store")
	c.Header("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'; sandbox")
	c.Header("X-Content-Type-Options", "nosniff")
	c.Header("Content-Disposition", fmt.Sprintf("attachment; filename=new-api-queue-%d-r%d.%s", r.ID, r.Revision, format))
	if format == "html" {
		c.Data(200, "text/html; charset=utf-8", []byte(r.HTML))
		return
	}
	c.Data(200, "application/json; charset=utf-8", []byte(r.JSON))
}

func queueOperationError(c *gin.Context, err error) {
	status := http.StatusBadRequest
	if errors.Is(err, model.ErrQueueRevisionConflict) {
		status = http.StatusConflict
	}
	c.JSON(status, gin.H{"success": false, "message": err.Error()})
}
