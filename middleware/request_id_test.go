package middleware

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRequestIdLogsArrivalBeforeHandler(t *testing.T) {
	const clientID = "1234567890abcdef1234567890abcdef"
	for _, tc := range []struct {
		name     string
		config   string
		clientID string
		logged   bool
	}{
		{name: "enabled", config: "true", clientID: clientID, logged: true},
		{name: "disabled", config: "false", clientID: clientID},
		{name: "invalid", config: "true", clientID: clientID[:31] + "g"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("LOG_CLIENT_REQUEST_ARRIVAL", tc.config)
			var logs bytes.Buffer
			writer := gin.DefaultWriter
			gin.DefaultWriter = &logs
			t.Cleanup(func() { gin.DefaultWriter = writer })
			router := gin.New()
			router.Use(RequestId())
			router.POST("/v1/chat/completions", func(c *gin.Context) {
				id := c.GetString(common.RequestIdKey)
				require.NotEmpty(t, id)
				assert.NotEqual(t, tc.clientID, id)
				if tc.logged {
					assert.Contains(t, logs.String(), "client_request_arrival "+tc.clientID+" "+id)
					assert.NotContains(t, logs.String(), "body-placeholder")
					assert.NotContains(t, logs.String(), "credential-placeholder")
				} else {
					assert.NotContains(t, logs.String(), "client_request_arrival")
				}
				c.Status(http.StatusUnauthorized)
			})
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString("body-placeholder"))
			req.Header.Set("X-Client-Logical-Request-Id", tc.clientID)
			req.Header.Set("Authorization", "Bearer credential-placeholder")
			res := httptest.NewRecorder()
			router.ServeHTTP(res, req)
			assert.Equal(t, http.StatusUnauthorized, res.Code)
			assert.NotEmpty(t, res.Header().Get(common.RequestIdKey))
		})
	}
}
