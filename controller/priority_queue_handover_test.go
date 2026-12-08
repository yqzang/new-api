package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/admission"
	"github.com/QuantumNous/new-api/setting"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func handoverControllerFixture(t *testing.T, next, sensitiveNext string) map[string]*admission.Scheduler {
	t.Helper()
	_, source := modelQueueControllerFixture(t)
	oldLogDB := model.LOG_DB
	t.Setenv("LOG_SQL_DSN", "")
	require.NoError(t, model.InitLogDB()) // Initialize dialect columns against the isolated SQLite database.
	t.Cleanup(func() { model.LOG_DB = oldLogDB })
	require.NoError(t, model.DB.AutoMigrate(&model.Channel{}, &model.Ability{}))
	oldCache := common.MemoryCacheEnabled
	common.MemoryCacheEnabled = false
	t.Cleanup(func() { common.MemoryCacheEnabled = oldCache })
	require.NoError(t, service.InitDataSensitivityPolicy(`{"internal_channel_ids":[1,3]}`))
	t.Cleanup(func() { require.NoError(t, service.InitDataSensitivityPolicy("")) })
	source.NextModel, source.NextSensitiveModel = next, sensitiveNext
	_, err := model.SaveQueueModel(context.Background(), source.Namespace, source, source.Revision, 1, "handover targets")
	require.NoError(t, err)
	queues := make(map[string]*admission.Scheduler)
	for i, name := range []string{"A", "B", "C"} {
		if i > 0 {
			row := source
			row.ModelName, row.NextModel, row.NextSensitiveModel = "backend-"+name, "public-A", "public-A"
			_, err = model.SaveQueueModel(context.Background(), source.Namespace, row, 0, 1, "target queue")
			require.NoError(t, err)
		}
		queues[name], err = admission.ForModel(context.Background(), "backend-"+name)
		require.NoError(t, err)
		_, err = queues[name].SyncModel(context.Background())
		require.NoError(t, err)
		mapping, err := common.Marshal(map[string]string{"public-" + name: "backend-" + name})
		require.NoError(t, err)
		channel := model.Channel{Id: i + 1, Type: constant.ChannelTypeOpenAI, Key: "isolated-test", Status: common.ChannelStatusEnabled, Models: "public-" + name, Group: "default", ModelMapping: common.GetPointer(string(mapping))}
		require.NoError(t, model.DB.Create(&channel).Error)
		require.NoError(t, model.DB.Create(&model.Ability{Group: "default", Model: "public-" + name, ChannelId: channel.Id, Enabled: true, Priority: common.GetPointer(int64(0)), Weight: 1}).Error)
	}
	return queues
}

func handoverRequestFixture(t *testing.T, writer http.ResponseWriter, path, body string, headers map[string]string, format types.RelayFormat) (*gin.Context, *relaycommon.RelayInfo) {
	t.Helper()
	c, _ := gin.CreateTestContext(writer)
	c.Request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	for key, value := range headers {
		c.Request.Header.Set(key, value)
	}
	for _, key := range []constant.ContextKey{constant.ContextKeyUserGroup, constant.ContextKeyUsingGroup, constant.ContextKeyTokenGroup} {
		common.SetContextKey(c, key, "default")
	}
	c.Set("token_id", 7)
	c.Set("id", 8)
	require.Nil(t, service.ApplyQueueRoutingHeaders(c))
	require.Nil(t, service.ApplyRequestSensitivity(c))
	var source model.Channel
	require.NoError(t, model.DB.First(&source, 1).Error)
	origin := "public-A"
	if format == types.RelayFormatOpenAIResponsesCompaction {
		origin = ratio_setting.WithCompactModelSuffix(origin)
	}
	require.Nil(t, middleware.SetupContextForSelectedChannel(c, &source, origin))
	request, err := helper.GetAndValidateRequest(c, format)
	require.NoError(t, err)
	info, err := relaycommon.GenRelayInfo(c, format, request, nil)
	require.NoError(t, err)
	t.Cleanup(func() { common.CleanupBodyStorage(c) })
	return c, info
}

func TestQueueHandoverSelectionAndBodyConsistency(t *testing.T) {
	for _, tc := range []struct {
		name, next, sensitiveNext, target string
		headers                           map[string]string
		busy                              bool
	}{
		{"header overrides default", "public-B", "public-C", "C", map[string]string{"next": "public-C"}, true},
		{"empty header uses default", "public-B", "", "B", map[string]string{"next": ""}, true},
		{"missing header uses default", "public-B", "", "B", nil, true},
		{"sensitive ignores ordinary next", "public-B", "public-C", "C", map[string]string{"next": "public-B", "sensitive": "false"}, true},
		{"canonical sensitivity uses sensitive target", "public-B", "public-C", "C", map[string]string{"X-Data-Sensitivity": "sensitive"}, true},
		{"idle source retains request", "public-B", "public-C", "A", map[string]string{"next": "public-C"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queues := handoverControllerFixture(t, tc.next, tc.sensitiveNext)
			if tc.busy {
				active, err := queues["A"].Acquire(context.Background(), admission.Request{ID: "source-running"}, nil)
				require.NoError(t, err)
				defer active.Release()
			}
			recorder := httptest.NewRecorder()
			c, info := handoverRequestFixture(t, recorder, "/v1/chat/completions", `{"model":"public-A","messages":[{"role":"user","content":"hello"}],"temperature":0,"vendor_extension":{"enabled":false}}`, tc.headers, types.RelayFormatOpenAI)
			common.SetContextKey(c, constant.ContextKeyChannelOrganization, "source-only-org")
			permit, selected, apiErr := acquireRelayQueue(c, info)
			require.Nil(t, apiErr)
			require.NotNil(t, permit)
			defer permit.Release()
			assert.Equal(t, queues[tc.target].Pool(), permit.Pool())
			assert.Equal(t, "public-"+tc.target, selected.OriginModelName, "billing identity follows the selected public model")
			assert.Equal(t, "backend-"+tc.target, c.GetString("priority_queue_backend_model"))
			storage, err := common.GetBodyStorage(c)
			require.NoError(t, err)
			raw, err := storage.Bytes()
			require.NoError(t, err)
			var body map[string]json.RawMessage
			require.NoError(t, common.Unmarshal(raw, &body))
			assert.JSONEq(t, `{"enabled":false}`, string(body["vendor_extension"]))
			assert.JSONEq(t, `0`, string(body["temperature"]))
			if tc.target != "A" {
				assert.Equal(t, "true", recorder.Header().Get("Handover"))
				assert.True(t, c.GetBool("priority_queue_handed_over"))
				assert.Empty(t, common.GetContextKeyString(c, constant.ContextKeyChannelOrganization))
				assert.JSONEq(t, `"backend-`+tc.target+`"`, string(body["model"]))
				assert.Equal(t, "public-"+tc.target, selected.Request.(*dto.GeneralOpenAIRequest).Model)
			}
			permit.Release()
			for name, queue := range queues {
				stats, err := queue.Stats(context.Background(), 1)
				require.NoError(t, err)
				assert.Zero(t, stats.Waiting)
				expected := int64(0)
				if name == "A" && tc.busy {
					expected = 1
				}
				assert.Equal(t, expected, stats.Running, "source probe and released target must not leak leases")
			}
		})
	}
}

func TestQueueHandoverUsesTargetBillingGroup(t *testing.T) {
	savedPrices := ratio_setting.ModelPrice2JSONString()
	savedGroups := ratio_setting.GroupRatio2JSONString()
	savedSpecialGroups := ratio_setting.GroupGroupRatio2JSONString()
	savedUsableGroups := setting.UserUsableGroups2JSONString()
	t.Cleanup(func() {
		require.NoError(t, ratio_setting.UpdateModelPriceByJSONString(savedPrices))
		require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(savedGroups))
		require.NoError(t, ratio_setting.UpdateGroupGroupRatioByJSONString(savedSpecialGroups))
		require.NoError(t, setting.UpdateUserUsableGroupsByJSONString(savedUsableGroups))
	})
	require.NoError(t, ratio_setting.UpdateModelPriceByJSONString(`{"public-B":0.04,"public-C":0.06}`))
	require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(`{"default":2,"vip":3}`))
	require.NoError(t, ratio_setting.UpdateGroupGroupRatioByJSONString(`{"staff":{"default":1.25}}`))
	require.NoError(t, setting.UpdateUserUsableGroupsByJSONString(`{"default":"Default","vip":"VIP"}`))

	for _, tc := range []struct {
		name, tokenGroup, sourceGroup, targetGroup, userGroup string
		wantQuota                                             int
		sensitive, playground                                 bool
	}{
		{"fixed default group", "default", "default", "default", "default", 40000, false, false},
		{"fixed nondefault group", "vip", "vip", "vip", "default", 60000, false, false},
		{"auto restarts selection for target", "auto", "auto", "vip", "default", 60000, false, false},
		{"auto skips unavailable target group", "auto", "auto", "default", "default", 40000, false, false},
		{"playground retains selected group", "auto", "vip", "vip", "default", 60000, false, true},
		{"special user group ratio", "default", "default", "default", "staff", 25000, false, false},
		{"sensitive handover is priced", "default", "default", "default", "default", 60000, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queues := handoverControllerFixture(t, "public-B", "public-C")
			target := "B"
			headers := map[string]string{}
			if tc.sensitive {
				target = "C"
				headers["sensitive"] = "true"
			}
			if tc.targetGroup != "default" {
				require.NoError(t, model.DB.Model(&model.Channel{}).Where("id = ?", 2).Update("group", tc.targetGroup).Error)
				require.NoError(t, model.DB.Model(&model.Ability{}).Where("channel_id = ?", 2).Update("group", tc.targetGroup).Error)
			}
			active, err := queues["A"].Acquire(context.Background(), admission.Request{ID: "billing-source-running"}, nil)
			require.NoError(t, err)
			defer active.Release()
			c, info := handoverRequestFixture(t, httptest.NewRecorder(), "/v1/chat/completions", `{"model":"public-A","messages":[{"role":"user","content":"hello"}]}`, headers, types.RelayFormatOpenAI)
			common.SetContextKey(c, constant.ContextKeyUserGroup, tc.userGroup)
			common.SetContextKey(c, constant.ContextKeyTokenGroup, tc.tokenGroup)
			common.SetContextKey(c, constant.ContextKeyUsingGroup, tc.sourceGroup)
			common.SetContextKey(c, constant.ContextKeyAutoGroup, "default")
			common.SetContextKey(c, constant.ContextKeyAutoGroupIndex, 1)
			common.SetContextKey(c, constant.ContextKeyAutoGroupRetryIndex, 2)
			common.SetContextKey(c, constant.ContextKeyTokenAutoGroups, []string{"vip", "default"})
			info.UserGroup, info.TokenGroup, info.UsingGroup = tc.userGroup, tc.tokenGroup, tc.sourceGroup
			info.IsPlayground = tc.playground

			permit, selected, apiErr := acquireRelayQueue(c, info)
			require.Nil(t, apiErr)
			require.NotNil(t, permit)
			defer permit.Release()
			assert.Equal(t, queues[target].Pool(), permit.Pool())
			assert.Equal(t, tc.targetGroup, selected.UsingGroup, "handover must pass the actual selected group to billing")
			require.NotPanics(t, func() {
				price, err := helper.ModelPriceHelper(c, selected, 100, &types.TokenCountMeta{})
				require.NoError(t, err)
				assert.Equal(t, tc.wantQuota, price.QuotaToPreConsume)
				assert.Equal(t, tc.userGroup == "staff", price.GroupRatioInfo.HasSpecialRatio)
			})
			assert.Equal(t, tc.targetGroup, selected.UsingGroup)
		})
	}
}

func TestQueueHandoverWaitsWithoutFurtherTransfer(t *testing.T) {
	for _, tc := range []struct {
		name, next, sensitiveNext, waiting string
		headers                            map[string]string
		fixed                              bool
	}{
		{"no target", "", "", "A", nil, false},
		{"sensitive without sensitive target", "public-B", "", "A", map[string]string{"sensitive": "true", "next": "public-B"}, false},
		{"incoming handover marker", "public-B", "", "A", map[string]string{"handover": "false"}, false},
		{"explicit channel stays fixed", "public-B", "", "A", nil, true},
		{"same model stays", "public-A", "", "A", nil, false},
		{"busy target cannot return to source", "public-B", "", "B", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queues := handoverControllerFixture(t, tc.next, tc.sensitiveNext)
			for _, name := range []string{"A", "B"} {
				active, err := queues[name].Acquire(context.Background(), admission.Request{ID: "existing-" + name}, nil)
				require.NoError(t, err)
				defer active.Release()
			}
			clientCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			recorder := &disconnectQueueWriter{ResponseRecorder: httptest.NewRecorder(), cancel: cancel}
			c, info := handoverRequestFixture(t, recorder, "/v1/chat/completions", `{"model":"public-A","messages":[{"role":"user","content":"hello"}],"stream":true}`, tc.headers, types.RelayFormatOpenAI)
			c.Request = c.Request.WithContext(clientCtx)
			c.Request.Header.Set("X-New-API-Queue", "events")
			if tc.fixed {
				common.SetContextKey(c, constant.ContextKeyTokenSpecificChannelId, "1")
			}
			permit, _, apiErr := acquireRelayQueue(c, info)
			require.NotNil(t, apiErr)
			assert.ErrorIs(t, apiErr, context.Canceled)
			assert.Nil(t, permit)
			assert.Equal(t, queues[tc.waiting].Pool(), c.GetString("priority_queue_pool"))
			assert.Contains(t, recorder.Body.String(), `"state":"waiting"`)
			for _, name := range []string{"A", "B"} {
				stats, err := queues[name].Stats(context.Background(), 1)
				require.NoError(t, err)
				assert.Zero(t, stats.Waiting, "disconnect cleans up only this request")
				assert.EqualValues(t, 1, stats.Running)
			}
		})
	}
}

func TestQueueHandoverRechecksModelGroupAndSensitiveChannelAccess(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		forbidden bool
		group     string
		headers   map[string]string
	}{
		{"key forbids target", http.StatusForbidden, true, "default", nil},
		{"target unavailable to group", http.StatusServiceUnavailable, false, "other", nil},
		{"sensitive target has only external channel", http.StatusServiceUnavailable, false, "default", map[string]string{"sensitive": "true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queues := handoverControllerFixture(t, "public-B", "public-B")
			active, err := queues["A"].Acquire(context.Background(), admission.Request{ID: "running"}, nil)
			require.NoError(t, err)
			defer active.Release()
			c, info := handoverRequestFixture(t, httptest.NewRecorder(), "/v1/chat/completions", `{"model":"public-A","messages":[{"role":"user","content":"hello"}]}`, tc.headers, types.RelayFormatOpenAI)
			info.TokenGroup = tc.group
			if tc.forbidden {
				common.SetContextKey(c, constant.ContextKeyTokenModelLimitEnabled, true)
				common.SetContextKey(c, constant.ContextKeyTokenModelLimit, map[string]bool{"public-A": true})
			}
			permit, _, apiErr := acquireRelayQueue(c, info)
			require.NotNil(t, apiErr)
			assert.Equal(t, tc.status, apiErr.StatusCode)
			assert.Nil(t, permit)
			assert.False(t, c.Writer.Written(), "busy source must not start SSE before target validation")
			stats, err := queues["A"].Stats(context.Background(), 1)
			require.NoError(t, err)
			assert.EqualValues(t, 1, stats.Running)
			assert.Zero(t, stats.Waiting)
		})
	}
}

func TestQueueHandoverPreservesGeminiOperationAndCompactModelIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, path, body string
		format           types.RelayFormat
	}{
		{"Gemini stream", "/v1beta/models/public-A:streamGenerateContent?alt=sse&trace=kept", `{"contents":[{"parts":[{"text":"hello"}]}]}`, types.RelayFormatGemini},
		{"Responses compact", "/v1/responses/compact", `{"model":"public-A","input":"hello"}`, types.RelayFormatOpenAIResponsesCompaction},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queues := handoverControllerFixture(t, "public-B", "")
			if tc.format == types.RelayFormatOpenAIResponsesCompaction {
				require.NoError(t, model.DB.Create(&model.Ability{Group: "default", Model: ratio_setting.WithCompactModelSuffix("public-B"), ChannelId: 2, Enabled: true, Priority: common.GetPointer(int64(0)), Weight: 1}).Error)
			}
			active, err := queues["A"].Acquire(context.Background(), admission.Request{ID: "running"}, nil)
			require.NoError(t, err)
			defer active.Release()
			c, info := handoverRequestFixture(t, httptest.NewRecorder(), tc.path, tc.body, nil, tc.format)
			original := c.Request
			permit, selected, apiErr := acquireRelayQueue(c, info)
			require.Nil(t, apiErr)
			require.NotNil(t, permit)
			defer permit.Release()
			assert.Equal(t, "backend-B", c.GetString("priority_queue_backend_model"))
			if tc.format == types.RelayFormatGemini {
				assert.Equal(t, "/v1beta/models/public-B:streamGenerateContent?alt=sse&trace=kept", c.Request.URL.RequestURI())
				assert.Equal(t, c.Request.URL.RequestURI(), c.Request.RequestURI)
				assert.Equal(t, tc.path, original.URL.RequestURI(), "request cloning preserves source URL")
				assert.True(t, selected.IsStream)
				assert.Equal(t, "public-B", selected.OriginModelName)
			} else {
				assert.Equal(t, ratio_setting.WithCompactModelSuffix("public-B"), selected.OriginModelName)
			}
		})
	}
}
