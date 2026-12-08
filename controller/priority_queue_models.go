package controller

import (
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service/admission"
	"github.com/gin-gonic/gin"
)

// Publish the management API names alongside the legacy names. Storage and
// scheduler payloads share their existing format across gateway nodes.
type queueConcurrency struct {
	MaxConcurrency           int `json:"max_concurrency"`
	MaxConcurrencyCharacters int `json:"max_concurrency_characters"`
}

type queueModelResponse struct {
	model.PriorityQueueModel
	queueConcurrency
}

func queueModelConfig(row model.PriorityQueueModel) queueModelResponse {
	return queueModelResponse{row, queueConcurrency{row.MaxRunning, row.MaxRunningCharacters}}
}

type queueConfigResponse struct {
	admission.Config
	queueConcurrency
}

func queueConfig(cfg admission.Config) queueConfigResponse {
	return queueConfigResponse{cfg, queueConcurrency{cfg.MaxRunning, cfg.MaxRunningCharacters}}
}

type queueActivationResponse struct {
	admission.ModelActivation
	ActiveConfig *queueConfigResponse `json:"active_config,omitempty"`
}

func queueActivation(state admission.ModelActivation) queueActivationResponse {
	response := queueActivationResponse{ModelActivation: state}
	if state.ActiveConfig != nil {
		config := queueConfig(*state.ActiveConfig)
		response.ActiveConfig = &config
	}
	return response
}

func AdminQueueModels(c *gin.Context) {
	cfg, err := admission.LoadConfig()
	if err != nil {
		queueOperationError(c, err)
		return
	}
	rows, err := model.QueueModels(c.Request.Context(), cfg.Pool)
	if err != nil {
		queueOperationError(c, err)
		return
	}
	type entry struct {
		queueModelResponse
		queueActivationResponse
		ActivationError bool `json:"activation_error"`
	}
	entries := []entry{}
	for _, row := range rows {
		e := entry{queueModelResponse: queueModelConfig(row)}
		s, err := admission.ModelScheduler(cfg, row)
		if err == nil {
			var state admission.ModelActivation
			state, err = s.ModelStatus(c.Request.Context())
			e.queueActivationResponse = queueActivation(state)
		}
		if err != nil {
			e.ActivationError, e.ActivationPending = true, true
		}
		entries = append(entries, e)
	}
	c.JSON(200, gin.H{"success": true, "data": gin.H{"scope": admission.Scope(), "enabled": admission.Enabled(), "global_pool": cfg.Pool, "defaults": queueConfig(cfg), "models": entries}})
}

func AdminQueueModelHistory(c *gin.Context) {
	s, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		queueOperationError(c, err)
		return
	}
	var rows []model.PriorityQueueModelChange
	if err = model.DB.WithContext(c.Request.Context()).Where("pool = ?", s.Pool()).Order("revision DESC").Limit(50).Find(&rows).Error; err != nil {
		queueOperationError(c, err)
		return
	}
	c.JSON(200, gin.H{"success": true, "data": rows})
}

func AdminSaveQueueModel(c *gin.Context) {
	var request struct {
		model.PriorityQueueModel
		MaxConcurrency           *int   `json:"max_concurrency"`
		MaxConcurrencyCharacters *int   `json:"max_concurrency_characters"`
		ExpectedRevision         int64  `json:"expected_revision"`
		Reason                   string `json:"reason"`
	}
	if err := c.ShouldBindJSON(&request); err != nil {
		queueOperationError(c, err)
		return
	}
	if request.MaxConcurrency != nil {
		request.MaxRunning = *request.MaxConcurrency
	}
	if request.MaxConcurrencyCharacters != nil {
		request.MaxRunningCharacters = *request.MaxConcurrencyCharacters
	}
	cfg, err := admission.LoadConfig()
	if err != nil {
		queueOperationError(c, err)
		return
	}
	row, err := model.SaveQueueModel(c.Request.Context(), cfg.Pool, request.PriorityQueueModel, request.ExpectedRevision, c.GetInt("id"), request.Reason)
	if err != nil {
		queueOperationError(c, err)
		return
	}
	state := admission.ModelActivation{DesiredRevision: row.Revision, ActivationPending: true}
	if admission.Scope() == "model" && admission.Enabled() {
		s, activationErr := admission.ModelScheduler(cfg, row)
		if activationErr == nil {
			state, activationErr = s.SyncModel(c.Request.Context())
		}
		if activationErr != nil {
			state = admission.ModelActivation{DesiredRevision: row.Revision, ActivationPending: true}
		}
	}
	status := 200
	if state.ActivationPending {
		status = 202
	}
	c.JSON(status, gin.H{"success": true, "data": gin.H{"config": queueModelConfig(row), "activation": queueActivation(state)}})
}
