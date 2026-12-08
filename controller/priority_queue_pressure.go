package controller

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service/admission"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func AdminQueuePressure(c *gin.Context) {
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	snapshot, err := s.PressureStatus(c.Request.Context())
	if err != nil {
		queueOperationError(c, err)
		return
	}
	response := struct {
		*admission.PressureSnapshot
		Concurrency      int64 `json:"concurrency"`
		StaleConcurrency int64 `json:"stale_concurrency"`
	}{PressureSnapshot: snapshot, Concurrency: snapshot.Running, StaleConcurrency: snapshot.StaleRunning}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": response})
}

func AdminQueuePressureDecisions(c *gin.Context) {
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	offset, err := strconv.Atoi(c.DefaultQuery("offset", "0"))
	if err != nil || offset < 0 || offset > 1000000 {
		queueOperationError(c, errors.New("offset must be in 0..1000000"))
		return
	}
	limit, err := strconv.Atoi(c.DefaultQuery("limit", "50"))
	if err != nil || limit < 1 || limit > 100 {
		queueOperationError(c, errors.New("limit must be in 1..100"))
		return
	}
	var rows []model.PriorityQueuePressureDecision
	if err = model.DB.WithContext(c.Request.Context()).Where("pool = ?", s.Pool()).Order("created_at_ms DESC, id DESC").Offset(offset).Limit(limit).Find(&rows).Error; err != nil {
		queueOperationError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": rows})
}

func AdminSaveQueuePressurePolicy(c *gin.Context) {
	var request struct {
		ExpectedRevision int64                `json:"expected_revision"`
		Policy           model.PressurePolicy `json:"policy"`
		Reason           string               `json:"reason"`
	}
	if err := c.ShouldBindJSON(&request); err != nil {
		queueOperationError(c, err)
		return
	}
	reason := strings.TrimSpace(request.Reason)
	if len(reason) == 0 || len(reason) > 500 {
		queueOperationError(c, errors.New("reason required (1..500 bytes)"))
		return
	}
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	modelName, revision, staticCap, enabled := s.PressureBinding()
	if modelName == "" || admission.Scope() != "model" || !enabled || !s.Serving() {
		c.JSON(http.StatusConflict, gin.H{"success": false, "message": "pressure policies require an active enabled model queue"})
		return
	}
	policy := request.Policy
	row, decision, err := model.SavePressurePolicy(c.Request.Context(), s.Pool(), policy, staticCap, revision, request.ExpectedRevision, c.GetInt("id"), reason)
	if err != nil {
		queueOperationError(c, err)
		return
	}
	runtime, activationErr := s.SyncPressurePolicy(c.Request.Context(), row, decision.ID)
	status := http.StatusOK
	if activationErr != nil {
		status = http.StatusAccepted
	}
	c.JSON(status, gin.H{"success": true, "data": gin.H{"desired_policy": row, "decision": decision, "runtime": runtime, "activation_pending": activationErr != nil}})
}

func AdminOverrideQueuePressure(c *gin.Context) {
	var request struct {
		ExpectedRevision int64  `json:"expected_revision"`
		Cap              int    `json:"cap"`
		DurationSeconds  int    `json:"duration_seconds"`
		Reason           string `json:"reason"`
	}
	if err := c.ShouldBindJSON(&request); err != nil {
		queueOperationError(c, err)
		return
	}
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	modelName, _, _, enabled := s.PressureBinding()
	if modelName == "" || admission.Scope() != "model" || !enabled || !s.Serving() {
		c.JSON(http.StatusConflict, gin.H{"success": false, "message": "pressure override requires an active enabled model queue"})
		return
	}
	if err = s.OverridePressure(c.Request.Context(), request.ExpectedRevision, request.Cap, request.DurationSeconds, c.GetInt("id"), request.Reason); err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusConflict, gin.H{"success": false, "message": "configure pressure policy before applying an override"})
			return
		}
		queueOperationError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true})
}
