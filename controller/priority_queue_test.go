package controller

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service/admission"
	"github.com/QuantumNous/new-api/setting"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deadlineRecorder exercises Gin's response-writer unwrapping without real-time sleeps.
type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (w *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	w.deadlines = append(w.deadlines, deadline)
	return nil
}

func admissionControllerFixture(t *testing.T) *admission.Scheduler {
	t.Helper()
	t.Setenv("PRIORITY_QUEUE_ENABLED", "true")
	t.Setenv("PRIORITY_QUEUE_MAX_RUNNING", "1")
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	oldRedis, oldClient := common.RedisEnabled, common.RDB
	common.RedisEnabled, common.RDB = true, client
	t.Cleanup(func() { common.RedisEnabled, common.RDB = oldRedis, oldClient; require.NoError(t, client.Close()) })
	scheduler, err := admission.Current()
	require.NoError(t, err)
	return scheduler
}

func TestQueueSSEFramingAndWriteDeadline(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	require.NoError(t, writeQueueEvent(c, "", nil))
	assert.Equal(t, ": keep-alive\n\n", recorder.Body.String())
	assert.False(t, c.GetBool("priority_queue_events_started"))
	require.NoError(t, writeQueueEvent(c, "queue", admission.Progress{State: "waiting", Position: 2, WaitMS: 100}))
	assert.Contains(t, recorder.Body.String(), "event: queue\ndata: {\"state\":\"waiting\",\"position\":2,\"wait_ms\":100}")
	assert.True(t, c.GetBool("priority_queue_events_started"))
	require.Len(t, recorder.deadlines, 4)
	assert.False(t, recorder.deadlines[0].IsZero())
	assert.True(t, recorder.deadlines[1].IsZero())
	assert.Equal(t, "text/event-stream", recorder.Header().Get("Content-Type"))
}

func TestAdmissionStreamingOptInAndDisconnect(t *testing.T) {
	scheduler := admissionControllerFixture(t)
	active, err := scheduler.Acquire(context.Background(), admission.Request{}, nil)
	require.NoError(t, err)
	defer active.Release()
	clientCtx, cancel := context.WithCancel(context.Background())
	recorder := &disconnectQueueWriter{ResponseRecorder: httptest.NewRecorder(), cancel: cancel}
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"messages":[{"role":"user","content":"hello"}],"stream":true}`)).WithContext(clientCtx)
	c.Request.Header.Set("X-New-API-Queue", "events")
	permit, err := awaitPriorityQueue(c, &dto.GeneralOpenAIRequest{Stream: common.GetPointer(true)})
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, permit)
	assert.Contains(t, recorder.Body.String(), "event: queue")
	stats, err := scheduler.Stats(context.Background(), 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Waiting)
	assert.EqualValues(t, 1, stats.Running)
	common.CleanupBodyStorage(c)
}

type disconnectQueueWriter struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
}

func (w *disconnectQueueWriter) SetWriteDeadline(time.Time) error { return nil }

func (w *disconnectQueueWriter) Flush() { w.ResponseRecorder.Flush(); w.cancel() }

func TestQueueEventsRequireStreamAndDefaultDoesNotCommit(t *testing.T) {
	scheduler := admissionControllerFixture(t)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"messages":[]}`))
	c.Request.Header.Set("X-New-API-Queue", "events")
	_, err := awaitPriorityQueue(c, &dto.GeneralOpenAIRequest{})
	require.ErrorIs(t, err, errQueueEventsRequireStream)
	assert.Equal(t, http.StatusBadRequest, priorityQueueError(err).StatusCode)
	common.CleanupBodyStorage(c)
	c, _ = gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"messages":[],"stream":true}`))
	permit, err := awaitPriorityQueue(c, &dto.GeneralOpenAIRequest{Stream: common.GetPointer(true)})
	require.NoError(t, err)
	assert.False(t, c.Writer.Written())
	assert.Equal(t, "0", c.Writer.Header().Get("X-Queue-Wait-Ms"))
	permit.Release()
	common.CleanupBodyStorage(c)
	stats, err := scheduler.Stats(context.Background(), 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Running)
}

func TestPriorityQueueProtocolScope(t *testing.T) {
	t.Setenv("PRIORITY_QUEUE_ENABLED", "true")
	request := &dto.GeneralOpenAIRequest{}
	assert.True(t, usesPriorityQueue(request, relayconstant.RelayModeChatCompletions))
	assert.False(t, usesPriorityQueue(request, relayconstant.RelayModeEmbeddings))
	assert.False(t, usesPriorityQueue(request, relayconstant.RelayModeImagesGenerations))
	t.Setenv("PRIORITY_QUEUE_ENABLED", "false")
	assert.False(t, usesPriorityQueue(request, relayconstant.RelayModeChatCompletions))
}

func TestRelayErrorAfterQueueAdmissionRemainsReadable(t *testing.T) {
	scheduler := admissionControllerFixture(t)
	oldCount, oldSensitive := constant.CountToken, setting.CheckSensitiveEnabled
	constant.CountToken, setting.CheckSensitiveEnabled = false, false
	t.Cleanup(func() { constant.CountToken, setting.CheckSensitiveEnabled = oldCount, oldSensitive })
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"queue-unpriced-regression","messages":[{"role":"user","content":"hello"}],"stream":true}`))
	c.Request.Header.Set("X-New-API-Queue", "events")
	common.SetContextKey(c, constant.ContextKeyOriginalModel, "queue-unpriced-regression")
	c.Request.Header.Set("Content-Type", "application/json")
	common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
	common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
	Relay(c, types.RelayFormatOpenAI)
	defer common.CleanupBodyStorage(c)
	assert.Equal(t, http.StatusOK, recorder.Code, "the queue already committed SSE headers")
	assert.Contains(t, recorder.Body.String(), `"state":"admitted"`)
	assert.Contains(t, recorder.Body.String(), "event: queue_error\n")
	assert.Contains(t, recorder.Body.String(), `"status":400`)
	assert.NoError(t, c.Request.Context().Err(), "releasing the permit must not cancel error delivery")
	stats, err := scheduler.Stats(context.Background(), 1)
	require.NoError(t, err)
	assert.Zero(t, stats.Running)
}

func TestOnlyDedicatedAdminOperationChangesPriority(t *testing.T) {
	oldDB, oldLogDB, oldRedis := model.DB, model.LOG_DB, common.RedisEnabled
	t.Cleanup(func() { model.DB, model.LOG_DB, common.RedisEnabled = oldDB, oldLogDB, oldRedis })
	db := setupTokenControllerTestDB(t)
	token := model.Token{UserId: 7, Key: "queue-priority-test", Name: "before", QueuePriority: 4, UnlimitedQuota: true}
	require.NoError(t, db.Create(&token).Error)
	router := gin.New()
	router.PUT("/token", func(c *gin.Context) { c.Set("id", 7); UpdateToken(c) })
	router.PUT("/admin/:id", AdminSetTokenQueuePriority)
	recorder := httptest.NewRecorder()
	body, err := common.Marshal(map[string]any{"id": token.Id, "name": "after", "queue_priority": 100, "unlimited_quota": true})
	require.NoError(t, err)
	request := httptest.NewRequest("PUT", "/token", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(recorder, request)
	var response struct {
		Success bool `json:"success"`
	}
	require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
	require.True(t, response.Success, recorder.Body.String())
	var saved model.Token
	require.NoError(t, db.First(&saved, token.Id).Error)
	assert.Equal(t, 4, saved.QueuePriority)
	for _, body := range []string{`{}`, `{"priority":-1}`, `{"priority":101}`} {
		recorder = httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest("PUT", "/admin/1", strings.NewReader(body)))
		assert.Equal(t, http.StatusBadRequest, recorder.Code)
	}
	recorder = httptest.NewRecorder()
	router.ServeHTTP(recorder, httptest.NewRequest("PUT", "/admin/1", strings.NewReader(`{"priority":0}`)))
	require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
	require.True(t, response.Success, recorder.Body.String())
	require.NoError(t, db.First(&saved, token.Id).Error)
	assert.Zero(t, saved.QueuePriority)
}

func TestAdminSetTokenQueuePriorityJSON(t *testing.T) {
	oldDB, oldLogDB, oldRedis := model.DB, model.LOG_DB, common.RedisEnabled
	t.Cleanup(func() { model.DB, model.LOG_DB, common.RedisEnabled = oldDB, oldLogDB, oldRedis })
	db := setupTokenControllerTestDB(t)
	token := model.Token{Id: 12, UserId: 7, Key: "queue-json-secret", QueuePriority: 55}
	other := model.Token{Id: 13, UserId: 7, Key: "queue-other-secret", QueuePriority: 85}
	require.NoError(t, db.Create(&token).Error)
	require.NoError(t, db.Create(&other).Error)
	router := gin.New()
	router.PUT("/tokens/priority", AdminSetTokenQueuePriority)
	router.PUT("/tokens/:id/priority", AdminSetTokenQueuePriority)

	for _, tt := range []struct {
		name         string
		path         string
		body         string
		wantStatus   int
		wantPriority int
	}{
		{"json priority", "/tokens/priority", `{"token_id":12,"priority":75}`, 200, 75},
		{"explicit zero", "/tokens/priority", `{"token_id":12,"priority":0}`, 200, 0},
		{"maximum", "/tokens/priority", `{"token_id":12,"priority":100}`, 200, 100},
		{"missing id", "/tokens/priority", `{"priority":75}`, 400, 55},
		{"null id", "/tokens/priority", `{"token_id":null,"priority":75}`, 400, 55},
		{"zero id", "/tokens/priority", `{"token_id":0,"priority":75}`, 400, 55},
		{"negative id", "/tokens/priority", `{"token_id":-1,"priority":75}`, 400, 55},
		{"string id", "/tokens/priority", `{"token_id":"12","priority":75}`, 400, 55},
		{"missing priority", "/tokens/priority", `{"token_id":12}`, 400, 55},
		{"null priority", "/tokens/priority", `{"token_id":12,"priority":null}`, 400, 55},
		{"low priority", "/tokens/priority", `{"token_id":12,"priority":-1}`, 400, 55},
		{"high priority", "/tokens/priority", `{"token_id":12,"priority":101}`, 400, 55},
		{"malformed json", "/tokens/priority", `{"token_id":`, 400, 55},
		{"query id ignored", "/tokens/priority?token_id=12", `{"priority":75}`, 400, 55},
		{"legacy path", "/tokens/12/priority", `{"priority":75}`, 200, 75},
		{"matching ids", "/tokens/12/priority", `{"token_id":12,"priority":75}`, 200, 75},
		{"conflicting ids", "/tokens/12/priority", `{"token_id":13,"priority":75}`, 400, 55},
		{"invalid path", "/tokens/invalid/priority", `{"token_id":12,"priority":75}`, 400, 55},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, db.Model(&token).Update("queue_priority", 55).Error)
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPut, tt.path, strings.NewReader(tt.body))
			request.Header.Set("Content-Type", "application/json")
			router.ServeHTTP(recorder, request)
			require.Equal(t, tt.wantStatus, recorder.Code, recorder.Body.String())
			var response struct {
				Success bool `json:"success"`
				Data    struct {
					TokenID  int `json:"token_id"`
					Priority int `json:"priority"`
				} `json:"data"`
			}
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			assert.Equal(t, tt.wantStatus == http.StatusOK, response.Success)
			if response.Success {
				assert.Equal(t, token.Id, response.Data.TokenID)
				assert.Equal(t, tt.wantPriority, response.Data.Priority)
			}
			var saved model.Token
			require.NoError(t, db.First(&saved, token.Id).Error)
			assert.Equal(t, tt.wantPriority, saved.QueuePriority)
			var savedOther model.Token
			require.NoError(t, db.First(&savedOther, other.Id).Error)
			assert.Equal(t, 85, savedOther.QueuePriority)
			assert.NotContains(t, recorder.Body.String(), token.Key)
			assert.NotContains(t, recorder.Body.String(), other.Key)
		})
	}
}
