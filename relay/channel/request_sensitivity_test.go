package channel

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSensitiveUpstreamGuardAndControlHeaderRemoval(t *testing.T) {
	require.NoError(t, service.InitDataSensitivityPolicy(`{"internal_channel_ids":[101]}`))
	t.Cleanup(func() { require.NoError(t, service.InitDataSensitivityPolicy("")) })
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		for name := range r.Header {
			assert.False(t, service.IsGatewayRoutingHeader(name), "upstream received control header %s", name)
		}
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Equal(t, "unchanged input", string(body))
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(upstream.Close)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	c.Request.Header.Set(service.DataSensitivityHeader, "sensitive")
	require.Nil(t, service.ApplyRequestSensitivity(c))
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{}}
	c.Set("channel_id", 102)
	req, err := http.NewRequest("POST", upstream.URL, strings.NewReader("unchanged input"))
	require.NoError(t, err)
	response, err := doRequest(c, req, info)
	require.Error(t, err)
	assert.Nil(t, response)
	assert.Zero(t, calls.Load(), "disallowed channels must be rejected before network access")
	c.Set("channel_id", 101)
	req.Header["x-data-sensitivity"] = []string{"sensitive"}
	req.Header.Set(service.DataSensitivityHeader, "sensitive")
	req.Header["sEnSiTiVe"] = []string{"true"}
	req.Header.Set("Next", "another-model")
	req.Header.Set("Handover", "true")
	response, err = doRequest(c, req, info)
	require.NoError(t, err)
	require.NotNil(t, response)
	require.NoError(t, response.Body.Close())
	assert.Equal(t, http.StatusNoContent, response.StatusCode)
	assert.EqualValues(t, 1, calls.Load())
}

func TestSensitivityHeaderExcludedFromWildcardAndRegexPassthrough(t *testing.T) {
	for _, rule := range []string{"*", "regex:.*"} {
		t.Run(rule, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
			c.Request.Header.Set(service.DataSensitivityHeader, "sensitive")
			c.Request.Header.Set("Sensitive", "true")
			c.Request.Header.Set("Next", "another-model")
			c.Request.Header.Set("Handover", "true")
			c.Request.Header.Set("X-Trace-Id", "trace-test")
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{HeadersOverride: map[string]any{rule: ""}}}
			headers, err := processHeaderOverride(info, c)
			require.NoError(t, err)
			assert.Equal(t, "trace-test", headers["x-trace-id"])
			for name := range headers {
				assert.False(t, service.IsGatewayRoutingHeader(name))
			}
		})
	}
}
