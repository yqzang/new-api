package controller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/service/admission"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func modelQueueControllerFixture(t *testing.T) (*admission.Scheduler, model.PriorityQueueModel) {
	t.Helper()
	oldDB := model.DB
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	model.DB = db
	oldMainType, oldLogType := common.MainDatabaseType(), common.LogDatabaseType()
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	t.Cleanup(func() {
		model.DB = oldDB
		common.SetDatabaseTypes(oldMainType, oldLogType)
		require.NoError(t, sqlDB.Close())
	})
	require.NoError(t, db.AutoMigrate(&model.PriorityQueuePressurePolicy{}, &model.PriorityQueuePressureDecision{}, &model.PriorityQueuePressureRollup{}, &model.PriorityQueueModel{}, &model.PriorityQueueModelChange{}, &model.PriorityQueueNamespace{}, &model.PriorityQueuePolicy{}, &model.PriorityQueuePolicyOperation{}, &model.PriorityQueueTelemetrySession{}, &model.PriorityQueueEvent{}))
	admissionControllerFixture(t)
	t.Setenv("PRIORITY_QUEUE_SCOPE", "model")
	t.Setenv("PRIORITY_QUEUE_POOL", "controller-models")
	row, err := model.SaveQueueModel(context.Background(), "controller-models", model.PriorityQueueModel{
		ModelName: "backend-A", Enabled: true, MaxRunning: 1, MaxWaiting: 10,
		MaxWaitingPerKey: 3, MaxWaitingPerUser: 4, MaxWaitSeconds: 60,
	}, 0, 1, "initial binding")
	require.NoError(t, err)
	s, err := admission.ForModel(context.Background(), row.ModelName)
	require.NoError(t, err)
	return s, row
}

func TestQueueBackendMappingAndRetryBinding(t *testing.T) {
	gin.SetMode(gin.TestMode)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Set("model_mapping", `{"public-A":"alias","alias":"backend","public-B":"backend"}`)
	for _, origin := range []string{"public-A", "public-B"} {
		backend, err := queueBackendModel(c, origin, relayconstant.RelayModeChatCompletions)
		require.NoError(t, err)
		assert.Equal(t, "backend", backend)
	}
	c.Set("priority_queue_backend_model", "backend")
	c.Set("priority_queue_origin_model", "public-A")
	require.NoError(t, validateQueueRetryModel(c, relayconstant.RelayModeChatCompletions))
	c.Set("model_mapping", `{"public-A":"different-backend"}`)
	require.ErrorContains(t, validateQueueRetryModel(c, relayconstant.RelayModeChatCompletions), "different backend model")
	c.Set("model_mapping", `{"public-A":"alias","alias":"public-A"}`)
	_, err := queueBackendModel(c, "public-A", relayconstant.RelayModeChatCompletions)
	require.ErrorContains(t, err, "cycle")
}

func TestDisabledModelAdmissionDoesNotReadBodyOrEmitQueueSSE(t *testing.T) {
	_, _ = modelQueueControllerFixture(t)
	s, err := admission.ForModel(context.Background(), "unconfigured")
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("not JSON"))
	c.Request.Header.Set("X-New-API-Queue", "events")
	permit, err := awaitPriorityQueue(c, &dto.GeneralOpenAIRequest{}, s)
	require.NoError(t, err)
	defer permit.Release()
	assert.True(t, permit.Bypass)
	assert.False(t, c.Writer.Written())
	assert.Empty(t, recorder.Body.String())
	assert.Empty(t, recorder.Header().Get("X-Queue-Wait-Ms"))
	assert.Empty(t, c.GetString("priority_queue_request_id"))
	assert.False(t, c.GetBool("priority_queue_admitted"))
	assert.True(t, c.GetBool("priority_queue_managed"))
}

func TestModelQueueConcurrencyFieldNames(t *testing.T) {
	_, row := modelQueueControllerFixture(t)
	t.Setenv("PRIORITY_QUEUE_ENABLED", "false")
	router := gin.New()
	router.POST("/models", func(c *gin.Context) { c.Set("id", 1); AdminSaveQueueModel(c) })
	router.GET("/models", AdminQueueModels)
	for _, tc := range []struct {
		name     string
		capacity gin.H
		max      int
		chars    int
	}{
		{"legacy names", gin.H{"max_running": 2, "max_running_characters": 8000}, 2, 8000},
		{"concurrency names", gin.H{"max_concurrency": 3, "max_concurrency_characters": 6000}, 3, 6000},
		{"new names take precedence including zero", gin.H{"max_concurrency": 4, "max_running": 1, "max_concurrency_characters": 0, "max_running_characters": 8000}, 4, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.capacity["expected_revision"] = row.Revision
			tc.capacity["model_name"] = row.ModelName
			tc.capacity["enabled"] = row.Enabled
			tc.capacity["max_waiting"] = row.MaxWaiting
			tc.capacity["max_waiting_per_key"] = row.MaxWaitingPerKey
			tc.capacity["max_waiting_per_user"] = row.MaxWaitingPerUser
			tc.capacity["max_wait_seconds"] = row.MaxWaitSeconds
			tc.capacity["reason"] = "update capacity"
			body, err := common.Marshal(tc.capacity)
			require.NoError(t, err)
			r := httptest.NewRecorder()
			router.ServeHTTP(r, httptest.NewRequest(http.MethodPost, "/models", strings.NewReader(string(body))))
			require.Equal(t, http.StatusAccepted, r.Code, r.Body.String())
			var saved struct {
				Data struct {
					Config queueModelResponse `json:"config"`
				} `json:"data"`
			}
			require.NoError(t, common.Unmarshal(r.Body.Bytes(), &saved))
			assert.Equal(t, tc.max, saved.Data.Config.MaxConcurrency)
			assert.Equal(t, tc.chars, saved.Data.Config.MaxConcurrencyCharacters)
			rows, err := model.QueueModels(context.Background(), row.Namespace)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			row = rows[0]
			assert.Equal(t, tc.max, row.MaxRunning)
			assert.Equal(t, tc.chars, row.MaxRunningCharacters)
		})
	}
	r := httptest.NewRecorder()
	router.ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/models", nil))
	require.Equal(t, http.StatusOK, r.Code, r.Body.String())
	var listed struct {
		Data struct {
			Defaults queueConcurrency     `json:"defaults"`
			Models   []queueModelResponse `json:"models"`
		} `json:"data"`
	}
	require.NoError(t, common.Unmarshal(r.Body.Bytes(), &listed))
	assert.Positive(t, listed.Data.Defaults.MaxConcurrency)
	require.Len(t, listed.Data.Models, 1)
	assert.Equal(t, row.MaxRunning, listed.Data.Models[0].MaxConcurrency)
}

func TestModelQueueManagementReadsDoNotActivateAndShowActiveCapacityDuringDrain(t *testing.T) {
	s, row := modelQueueControllerFixture(t)
	ctx := context.Background()
	router := gin.New()
	router.GET("/models", AdminQueueModels)
	router.GET("/overview", AdminQueueOverview)
	for _, path := range []string{"/models", "/overview?pool=" + row.Pool} {
		r := httptest.NewRecorder()
		router.ServeHTTP(r, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, http.StatusOK, r.Code, r.Body.String())
	}
	keys, err := common.RDB.Keys(ctx, "*").Result()
	require.NoError(t, err)
	assert.Empty(t, keys, "management reads must not initialize Redis")
	var policies int64
	require.NoError(t, model.DB.Model(&model.PriorityQueuePolicy{}).Count(&policies).Error)
	assert.Zero(t, policies, "management reads must not initialize policies")
	permit, err := s.Acquire(ctx, admission.Request{ID: "running", Priority: 75}, nil)
	require.NoError(t, err)
	defer permit.Release()
	row.MaxRunning = 4
	_, err = model.SaveQueueModel(ctx, row.Namespace, row, row.Revision, 1, "new capacity")
	require.NoError(t, err)
	next, err := admission.ForModel(ctx, row.ModelName)
	require.NoError(t, err)
	state, err := next.SyncModel(ctx)
	require.NoError(t, err)
	require.True(t, state.ActivationPending)
	r := httptest.NewRecorder()
	router.ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/overview?pool="+row.Pool, nil))
	require.Equal(t, http.StatusOK, r.Code, r.Body.String())
	var response struct {
		Data struct {
			Config      queueConfigResponse     `json:"config"`
			Activation  queueActivationResponse `json:"activation"`
			Concurrency int                     `json:"concurrency"`
			Active      []admission.QueueEntry  `json:"active_requests"`
		} `json:"data"`
	}
	require.NoError(t, common.Unmarshal(r.Body.Bytes(), &response))
	assert.Equal(t, 1, response.Data.Config.MaxRunning)
	assert.Equal(t, 1, response.Data.Config.MaxConcurrency)
	assert.Equal(t, 1, response.Data.Concurrency)
	assert.Len(t, response.Data.Active, 1)
	assert.True(t, response.Data.Activation.ActivationPending)
	assert.EqualValues(t, 2, response.Data.Activation.DesiredRevision)
}

func TestCommittedPolicyPublishRemainsIdempotentAfterModelDisabled(t *testing.T) {
	s, row := modelQueueControllerFixture(t)
	ctx := context.Background()
	_, err := s.SyncModel(ctx)
	require.NoError(t, err)
	_, _, err = s.SyncPolicy(ctx)
	require.NoError(t, err)
	request := queuePolicyChange{Policy: model.DefaultQueuePolicy(), ExpectedRevision: 1, OperationID: "model-policy-retry", Reason: "approved model policy"}
	request.Policy.BusinessWeight, request.Policy.LengthWeight = 7000, 3000
	hash, err := request.validateAndHash(1)
	require.NoError(t, err)
	_, err = model.PublishQueuePolicy(s.Pool(), request.OperationID, hash, request.Reason, 1, request.ExpectedRevision, request.Policy)
	require.NoError(t, err)
	row.Enabled = false
	_, err = model.SaveQueueModel(ctx, row.Namespace, row, row.Revision, 1, "disable model queue")
	require.NoError(t, err)
	next, err := admission.ForModel(ctx, row.ModelName)
	require.NoError(t, err)
	state, err := next.SyncModel(ctx)
	require.NoError(t, err)
	require.False(t, state.ActivationPending)
	router := gin.New()
	router.POST("/publish", func(c *gin.Context) { c.Set("id", 1); AdminQueuePolicyPublish(c) })
	for _, test := range []struct {
		name   string
		change queuePolicyChange
		status int
	}{
		{"committed retry without preview", request, http.StatusOK},
		{"different proposal with same operation", func() queuePolicyChange { v := request; v.Reason = "different reason"; return v }(), http.StatusBadRequest},
		{"new operation on disabled model", func() queuePolicyChange { v := request; v.OperationID = "new-disabled-operation"; return v }(), http.StatusConflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			body, err := common.Marshal(test.change)
			require.NoError(t, err)
			r := httptest.NewRecorder()
			router.ServeHTTP(r, httptest.NewRequest(http.MethodPost, "/publish?pool="+row.Pool, strings.NewReader(string(body))))
			assert.Equal(t, test.status, r.Code, r.Body.String())
		})
	}
	var count int64
	require.NoError(t, model.DB.Model(&model.PriorityQueuePolicyOperation{}).Where("pool = ?", row.Pool).Count(&count).Error)
	assert.EqualValues(t, 1, count)
}
