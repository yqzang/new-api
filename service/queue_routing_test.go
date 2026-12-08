package service

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueueRoutingHeadersAreValidatedAndConsumed(t *testing.T) {
	for _, tc := range []struct {
		name     string
		next     []string
		handover string
		invalid  bool
	}{
		{name: "absent"},
		{name: "empty defaults", next: []string{""}},
		{name: "exact gateway name", next: []string{"provider/Model-B:latest"}},
		{name: "repeated next", next: []string{"A", "B"}, invalid: true},
		{name: "whitespace", next: []string{" B"}, invalid: true},
		{name: "control", next: []string{"B\n"}, invalid: true},
		{name: "UTF8 bytes", next: []string{strings.Repeat("模", 43)}, invalid: true},
		{name: "handover prevents rerouting", handover: "true"},
		{name: "nonempty false also restricts", handover: "false"},
		{name: "empty handover", handover: " "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			c.Request.Header["nExT"] = tc.next
			c.Request.Header["hAnDoVeR"] = []string{tc.handover}
			err := ApplyQueueRoutingHeaders(c)
			if tc.invalid {
				require.NotNil(t, err)
				assert.Equal(t, http.StatusBadRequest, err.StatusCode)
			} else {
				require.Nil(t, err)
				if len(tc.next) == 1 {
					assert.Equal(t, tc.next[0], c.GetString("priority_queue_next"))
				}
				assert.Equal(t, strings.TrimSpace(tc.handover) != "", c.GetBool("priority_queue_handed_over"))
			}
			assert.NotContains(t, c.Request.Header, "nExT")
			assert.NotContains(t, c.Request.Header, "hAnDoVeR")
		})
	}
}

func TestSensitiveAliasCannotDowngradeInternalRoutingOrGrantPriority(t *testing.T) {
	sensitivityPolicyFixture(t, `{"internal_channel_ids":[101]}`)
	for _, value := range []string{"true", "false", "1", " ", ""} {
		t.Run(value, func(t *testing.T) {
			c := sensitivityRequest(7, 55, "non_sensitive")
			c.Request.Header["sEnSiTiVe"] = []string{value}
			require.Nil(t, ApplyRequestSensitivity(c))
			metadata := RequestSensitivityMetadata(c)
			require.NotNil(t, metadata)
			assert.Equal(t, strings.TrimSpace(value) != "", metadata.InternalOnly)
			assert.Equal(t, 55, QueueBusinessPriority(c))
			assert.NotContains(t, c.Request.Header, "sEnSiTiVe")
			assert.Empty(t, c.Request.Header.Get(DataSensitivityHeader))
		})
	}
}
