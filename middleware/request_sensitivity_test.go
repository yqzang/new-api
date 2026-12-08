package middleware

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSensitivityDistributorConstrainsAffinityAndChannelSelection(t *testing.T) {
	setupDashboardAuthMiddlewareTest(t)
	require.NoError(t, i18n.Init())
	oldLogDB, oldCache := model.LOG_DB, common.MemoryCacheEnabled
	t.Cleanup(func() { model.LOG_DB, common.MemoryCacheEnabled = oldLogDB, oldCache })
	t.Setenv("LOG_SQL_DSN", "")
	require.NoError(t, model.InitLogDB())
	require.NoError(t, model.DB.AutoMigrate(&model.Channel{}, &model.Ability{}))
	common.MemoryCacheEnabled = false
	require.NoError(t, service.InitDataSensitivityPolicy(`{"internal_channel_ids":[101]}`))
	t.Cleanup(func() { require.NoError(t, service.InitDataSensitivityPolicy("")) })
	for _, id := range []int{101, 102} {
		priority := int64(id)
		require.NoError(t, model.DB.Create(&model.Channel{Id: id, Type: constant.ChannelTypeOpenAI, Status: common.ChannelStatusEnabled, Key: "fixture-only", Models: "sensitivity-model", Group: "default", Priority: &priority}).Error)
		require.NoError(t, model.DB.Create(&model.Ability{ChannelId: id, Model: "sensitivity-model", Group: "default", Enabled: true, Priority: &priority}).Error)
	}
	affinity := operation_setting.GetChannelAffinitySetting()
	previous := *affinity
	t.Cleanup(func() { *affinity = previous })
	affinity.Enabled = true
	affinity.Rules = []operation_setting.ChannelAffinityRule{{Name: t.Name(), ModelRegex: []string{"^sensitivity-model$"}, KeySources: []operation_setting.ChannelAffinityKeySource{{Type: "request_header", Key: "X-Affinity-Test"}}, IncludeRuleName: true}}
	seed, _ := gin.CreateTestContext(httptest.NewRecorder())
	seed.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	seed.Request.Header.Set("X-Affinity-Test", t.Name())
	service.GetPreferredChannelByAffinity(seed, "sensitivity-model", "default")
	service.RecordChannelAffinity(seed, 102)
	t.Cleanup(func() { service.ClearCurrentChannelAffinityCache(seed) })
	preferred, found := service.GetPreferredChannelByAffinity(seed, "sensitivity-model", "default")
	require.True(t, found)
	require.Equal(t, 102, preferred)
	called := false
	router := gin.New()
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
	}, Distribute(), func(c *gin.Context) {
		called = true
		assert.Equal(t, 101, c.GetInt("channel_id"))
		assert.Empty(t, c.GetHeader(service.DataSensitivityHeader))
		c.Status(http.StatusNoContent)
	})
	request := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"sensitivity-model","messages":[]}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Affinity-Test", t.Name())
	request.Header.Set(service.DataSensitivityHeader, "sensitive")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	assert.Equal(t, http.StatusNoContent, response.Code, response.Body.String())
	assert.True(t, called)
	require.NoError(t, model.DB.Model(&model.Ability{}).Where("channel_id = ?", 101).Update("enabled", false).Error)
	called = false
	response = httptest.NewRecorder()
	request = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"sensitivity-model","messages":[]}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(service.DataSensitivityHeader, "sensitive")
	router.ServeHTTP(response, request)
	assert.Equal(t, http.StatusServiceUnavailable, response.Code, response.Body.String())
	assert.False(t, called, "no internal candidate must stop relay rather than fall back")
}

func TestSensitivityGuardRejectsExplicitExternalChannelBeforeCredentials(t *testing.T) {
	require.NoError(t, service.InitDataSensitivityPolicy(`{"internal_channel_ids":[101]}`))
	t.Cleanup(func() { require.NoError(t, service.InitDataSensitivityPolicy("")) })
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	c.Request.Header.Set(service.DataSensitivityHeader, "sensitive")
	require.Nil(t, service.ApplyRequestSensitivity(c))
	err := SetupContextForSelectedChannel(c, &model.Channel{Id: 102, Key: "external-secret"}, "model")
	require.NotNil(t, err)
	assert.Equal(t, http.StatusForbidden, err.StatusCode)
	assert.Empty(t, c.GetString("channel_key"))
	assert.Zero(t, c.GetInt("channel_id"))
}
