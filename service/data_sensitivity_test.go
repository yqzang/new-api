package service

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sensitivityPolicyFixture(t *testing.T, policy string) {
	t.Helper()
	previous := activeDataSensitivityPolicy.Load()
	t.Cleanup(func() { activeDataSensitivityPolicy.Store(previous) })
	require.NoError(t, InitDataSensitivityPolicy(policy))
}

func sensitivityRequest(tokenID, priority int, header string) *gin.Context {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"internal-model","messages":[{"role":"user","content":"合同正文"}]}`))
	c.Set("token_id", tokenID)
	c.Set("token_queue_priority", priority)
	if header != "" {
		c.Request.Header.Set(DataSensitivityHeader, header)
	}
	return c
}

func TestRequestSensitivityAuthorizationAndClassification(t *testing.T) {
	for _, tc := range []struct {
		name, header, effective, source string
		tokenID, base, priority         int
		strict, internal, boost, locked bool
	}{
		{name: "declaration cannot grant priority", header: "sensitive", tokenID: 6, base: 55, priority: 55, effective: "sensitive", source: "header", internal: true},
		{name: "authorized elevation", header: "sensitive", tokenID: 7, base: 55, priority: 85, effective: "sensitive", source: "header", internal: true, boost: true},
		{name: "low score is not a punishment lock", header: "sensitive", tokenID: 7, base: 5, priority: 85, effective: "sensitive", source: "header", internal: true, boost: true},
		{name: "leadership score preserved", header: "sensitive", tokenID: 7, base: 95, priority: 95, effective: "sensitive", source: "header", internal: true},
		{name: "operator lock preserved", header: "sensitive", tokenID: 8, base: 5, priority: 5, effective: "sensitive", source: "header", internal: true, locked: true},
		{name: "forced sensitive cannot be downgraded", header: "non_sensitive", tokenID: 9, base: 75, priority: 85, effective: "sensitive", source: "token_policy", internal: true, boost: true},
		{name: "forced sensitive without header", tokenID: 9, base: 75, priority: 85, effective: "sensitive", source: "token_policy", internal: true, boost: true},
		{name: "legacy request", tokenID: 7, base: 55, priority: 55, effective: "unknown", source: "unverified"},
		{name: "non sensitive is not a detection verdict", header: "non_sensitive", tokenID: 7, base: 55, priority: 55, effective: "unknown", source: "unverified"},
		{name: "unknown under strict policy", header: "unknown", tokenID: 7, base: 55, priority: 55, effective: "unknown", source: "unverified", strict: true, internal: true},
		{name: "case and whitespace", header: " SENSITIVE ", tokenID: 7, base: 55, priority: 85, effective: "sensitive", source: "header", internal: true, boost: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy, err := common.Marshal(map[string]any{"internal_channel_ids": []int{101}, "priority_token_ids": []int{7, 8, 9}, "sensitive_token_ids": []int{9}, "priority_locked_token_ids": []int{8}, "enforce_unknown": tc.strict})
			require.NoError(t, err)
			sensitivityPolicyFixture(t, string(policy))
			c := sensitivityRequest(tc.tokenID, tc.base, tc.header)
			require.Nil(t, ApplyRequestSensitivity(c))
			m := RequestSensitivityMetadata(c)
			require.NotNil(t, m)
			assert.Equal(t, tc.effective, m.Effective)
			assert.Equal(t, tc.source, m.Source)
			assert.Equal(t, tc.internal, m.InternalOnly)
			assert.Equal(t, tc.boost, m.BoostApplied)
			assert.Equal(t, tc.locked, m.PriorityLocked)
			assert.Equal(t, tc.base, m.BasePriority)
			assert.Equal(t, tc.priority, QueueBusinessPriority(c))
			assert.Equal(t, tc.base, c.GetInt("token_queue_priority"), "stored token score must remain unchanged")
			assert.Empty(t, c.Request.Header.Get(DataSensitivityHeader))
			body, err := io.ReadAll(c.Request.Body)
			require.NoError(t, err)
			assert.Equal(t, `{"model":"internal-model","messages":[{"role":"user","content":"合同正文"}]}`, string(body))
			if tc.internal {
				assert.Equal(t, []int{101}, SensitivityAllowedChannelIDs(c))
			} else {
				assert.Nil(t, SensitivityAllowedChannelIDs(c))
			}
		})
	}
}

func TestRequestSensitivityRejectsInvalidDeclarationsAndUnsupportedRoutes(t *testing.T) {
	for _, tc := range []struct {
		name, policy, method, path string
		header                     http.Header
		status                     int
	}{
		{name: "invalid value", header: http.Header{DataSensitivityHeader: {"true"}}, status: 400},
		{name: "empty value", header: http.Header{DataSensitivityHeader: {" "}}, status: 400},
		{name: "duplicate", header: http.Header{DataSensitivityHeader: {"sensitive", "sensitive"}}, status: 400},
		{name: "combined values", header: http.Header{DataSensitivityHeader: {"sensitive, non_sensitive"}}, status: 400},
		{name: "mixed casing duplicate", header: http.Header{DataSensitivityHeader: {"sensitive"}, "x-data-sensitivity": {"unknown"}}, status: 400},
		{name: "missing internal configuration", header: http.Header{DataSensitivityHeader: {"sensitive"}}, status: 503},
		{name: "async task refused", policy: `{"internal_channel_ids":[101]}`, path: "/v1/videos", header: http.Header{DataSensitivityHeader: {"sensitive"}}, status: 403},
		{name: "realtime refused", policy: `{"internal_channel_ids":[101]}`, method: "GET", path: "/v1/realtime", header: http.Header{DataSensitivityHeader: {"sensitive"}}, status: 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sensitivityPolicyFixture(t, tc.policy)
			c := sensitivityRequest(7, 55, "")
			c.Request.Header = tc.header
			if tc.path != "" {
				c.Request.URL.Path = tc.path
			}
			if tc.method != "" {
				c.Request.Method = tc.method
			}
			err := ApplyRequestSensitivity(c)
			require.NotNil(t, err)
			assert.Equal(t, tc.status, err.StatusCode)
			assert.Same(t, err, ApplyRequestSensitivity(c), "reapplying a rejected decision must fail closed")
			assert.Empty(t, c.Request.Header)
			assert.NotNil(t, SensitivityAllowedChannelIDs(c))
			assert.Empty(t, SensitivityAllowedChannelIDs(c))
			require.NotNil(t, ValidateSensitiveChannel(c, 101))
		})
	}
}

func TestRequestSensitivitySnapshotSurvivesPolicyChangesAndRetries(t *testing.T) {
	sensitivityPolicyFixture(t, `{"internal_channel_ids":[101],"priority_token_ids":[7]}`)
	c := sensitivityRequest(7, 55, "sensitive")
	require.Nil(t, ApplyRequestSensitivity(c))
	before := RequestSensitivityMetadata(c)
	ids := SensitivityAllowedChannelIDs(c)
	ids[0] = 102
	copy := RequestSensitivityMetadata(c)
	copy.EffectivePriority = 100
	require.NoError(t, InitDataSensitivityPolicy(`{"internal_channel_ids":[102],"sensitive_priority":89}`))
	require.Nil(t, ApplyRequestSensitivity(c))
	assert.Equal(t, before, RequestSensitivityMetadata(c))
	assert.Equal(t, []int{101}, SensitivityAllowedChannelIDs(c))
	require.Nil(t, ValidateSensitiveChannel(c, 101))
	require.NotNil(t, ValidateSensitiveChannel(c, 102))
	next := sensitivityRequest(7, 55, "sensitive")
	require.Nil(t, ApplyRequestSensitivity(next))
	assert.Equal(t, 55, QueueBusinessPriority(next))
	assert.Equal(t, []int{102}, SensitivityAllowedChannelIDs(next))
	assert.NotEqual(t, before.PolicyRevision, RequestSensitivityMetadata(next).PolicyRevision)
}

func TestSensitivityPolicyRejectsInvalidConfigurationWithoutPublishing(t *testing.T) {
	sensitivityPolicyFixture(t, `{"internal_channel_ids":[101],"priority_token_ids":[7]}`)
	for _, raw := range []string{
		`[]`, `null`, `{`, `{"unexpected":true}`, `{"internal_channel_ids":null}`,
		`{"sensitive_priority":79}`, `{"sensitive_priority":90}`, `{"sensitive_priority":"85"}`,
		`{"internal_channel_ids":[0]}`, `{"internal_channel_ids":[-1]}`, `{"internal_channel_ids":[101,101]}`,
		`{"priority_token_ids":[7]}`, `{"sensitive_token_ids":[7]}`, `{"enforce_unknown":true}`,
	} {
		t.Run(raw, func(t *testing.T) {
			require.Error(t, InitDataSensitivityPolicy(raw))
			c := sensitivityRequest(7, 55, "sensitive")
			require.Nil(t, ApplyRequestSensitivity(c))
			assert.Equal(t, 85, QueueBusinessPriority(c))
			assert.Equal(t, []int{101}, SensitivityAllowedChannelIDs(c))
		})
	}
}

func TestSensitiveSelectionFiltersBeforePriorityAndAcrossAutoGroups(t *testing.T) {
	for _, cached := range []bool{false, true} {
		name := "database"
		if cached {
			name = "cache"
		}
		t.Run(name, func(t *testing.T) {
			db := setupChannelSelectAutoGroupsTest(t)
			oldLogDB := model.LOG_DB
			oldMainType, oldLogType := common.MainDatabaseType(), common.LogDatabaseType()
			t.Cleanup(func() {
				model.LOG_DB = oldLogDB
				common.SetDatabaseTypes(oldMainType, oldLogType)
			})
			t.Setenv("LOG_SQL_DSN", "")
			common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
			require.NoError(t, model.InitLogDB()) // Initialize dialect column names against this in-memory DB.
			const modelName = "sensitivity-routing-model"
			for _, channel := range []struct {
				id, priority int
				group        string
			}{{3101, 20, "vip"}, {3102, 10, "vip"}, {3103, 99, "vip"}, {3104, 99, "default"}} {
				createChannelSelectAutoGroupsChannel(t, db, channel.id, channel.group, modelName)
				require.NoError(t, db.Model(&model.Channel{}).Where("id = ?", channel.id).Update("priority", channel.priority).Error)
				require.NoError(t, db.Model(&model.Ability{}).Where("channel_id = ?", channel.id).Update("priority", channel.priority).Error)
			}
			model.InitChannelCache()
			common.MemoryCacheEnabled = cached
			sensitivityPolicyFixture(t, `{"internal_channel_ids":[3101,3102]}`)
			c := sensitivityRequest(7, 55, "sensitive")
			require.Nil(t, ApplyRequestSensitivity(c))
			for retry, want := range []int{3101, 3102, 3102} {
				channel, _, err := CacheGetRandomSatisfiedChannel(&RetryParam{Ctx: c, TokenGroup: "vip", ModelName: modelName, RequestPath: c.Request.URL.Path, Retry: &retry})
				require.NoError(t, err)
				require.NotNil(t, channel)
				assert.Equal(t, want, channel.Id)
			}
			common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
			common.SetContextKey(c, constant.ContextKeyTokenAutoGroups, []string{"default", "vip"})
			channel, group, err := CacheGetRandomSatisfiedChannel(&RetryParam{Ctx: c, TokenGroup: "auto", ModelName: modelName, Retry: common.GetPointer(1)})
			require.NoError(t, err)
			require.NotNil(t, channel)
			assert.Equal(t, 3101, channel.Id)
			assert.Equal(t, "vip", group)
			legacy := sensitivityRequest(7, 55, "")
			require.Nil(t, ApplyRequestSensitivity(legacy))
			channel, _, err = CacheGetRandomSatisfiedChannel(&RetryParam{Ctx: legacy, TokenGroup: "vip", ModelName: modelName})
			require.NoError(t, err)
			require.NotNil(t, channel)
			assert.Equal(t, 3103, channel.Id, "legacy routing remains unrestricted")
			for _, ids := range [][]int{{}, {99999}} {
				channel, err = model.GetRandomSatisfiedChannel("vip", modelName, 1, nil, ids)
				require.NoError(t, err)
				assert.Nil(t, channel, "no eligible channels must never fall back to an external channel")
			}
		})
	}
}
