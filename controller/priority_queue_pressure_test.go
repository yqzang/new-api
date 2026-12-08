package controller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service/admission"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPressurePolicyCanBeExplicitlyReboundAfterModelChange(t *testing.T) {
	s, queue := modelQueueControllerFixture(t)
	ctx := context.Background()
	_, err := s.SyncModel(ctx)
	require.NoError(t, err)
	policy := model.DefaultPressurePolicy(queue.Revision, queue.MaxRunning)
	row, _, err := model.SavePressurePolicy(ctx, queue.Pool, policy, queue.MaxRunning, queue.Revision, 0, 1, "initial policy")
	require.NoError(t, err)
	queue.MaxRunning = 2
	queue, err = model.SaveQueueModel(ctx, queue.Namespace, queue, queue.Revision, 1, "increase static cap")
	require.NoError(t, err)
	s, err = admission.ForModel(ctx, queue.ModelName)
	require.NoError(t, err)
	_, err = s.SyncModel(ctx)
	require.NoError(t, err)
	router := gin.New()
	router.GET("/pressure", AdminQueuePressure)
	router.PUT("/policy", func(c *gin.Context) { c.Set("id", 1); AdminSaveQueuePressurePolicy(c) })
	r := httptest.NewRecorder()
	router.ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/pressure?pool="+queue.Pool, nil))
	require.Equal(t, http.StatusOK, r.Code, r.Body.String())
	var response struct {
		Data struct {
			ModelRevision  int64 `json:"model_revision"`
			PolicyRevision int64 `json:"policy_revision"`
			Policy         struct {
				model.PressurePolicy
			} `json:"policy"`
		} `json:"data"`
	}
	require.NoError(t, common.Unmarshal(r.Body.Bytes(), &response))
	assert.Equal(t, queue.Revision, response.Data.ModelRevision)
	assert.Equal(t, row.Revision, response.Data.PolicyRevision)
	assert.Equal(t, policy.ModelRevision, response.Data.Policy.ModelRevision, "status must not rewrite the saved binding")
	assert.Equal(t, policy.MinRunning, response.Data.Policy.MinRunning)
	assert.Equal(t, policy.InitialRunning, response.Data.Policy.InitialRunning)
	assert.Equal(t, policy.HealthySeconds, response.Data.Policy.HealthySeconds)
	assert.NotContains(t, r.Body.String(), `"min_running"`)
	assert.NotContains(t, r.Body.String(), `"initial_running"`)
	assert.NotContains(t, r.Body.String(), `"healthy_seconds"`)

	for _, stale := range []bool{true, false} {
		candidate := response.Data.Policy.PressurePolicy
		candidate.MinSamples = 30
		var payload any = candidate
		if !stale {
			candidate.ModelRevision = response.Data.ModelRevision
			// Exercise the new keys with values different from the legacy ones.
			candidate.MinRunning, candidate.InitialRunning, candidate.HealthySeconds = 2, 2, 90
			payload = candidate
		}
		body, marshalErr := common.Marshal(gin.H{"expected_revision": row.Revision, "policy": payload, "reason": "tune samples and review binding"})
		require.NoError(t, marshalErr)
		r = httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPut, "/policy?pool="+queue.Pool, strings.NewReader(string(body)))
		request.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(r, request)
		stored, saved, loadErr := model.LoadPressurePolicy(ctx, queue.Pool)
		require.NoError(t, loadErr)
		var decisions int64
		require.NoError(t, model.DB.Model(&model.PriorityQueuePressureDecision{}).Where("pool = ?", queue.Pool).Count(&decisions).Error)
		if stale {
			assert.Equal(t, http.StatusBadRequest, r.Code, r.Body.String())
			assert.Contains(t, r.Body.String(), "pressure policy must bind the current model_revision")
			assert.Equal(t, row.Revision, stored.Revision)
			assert.Equal(t, policy, saved)
			assert.EqualValues(t, 1, decisions)
			continue
		}
		assert.Contains(t, []int{http.StatusOK, http.StatusAccepted}, r.Code, r.Body.String())
		assert.Equal(t, row.Revision+1, stored.Revision)
		assert.Equal(t, candidate, saved)
		assert.EqualValues(t, 2, decisions)
	}
}
