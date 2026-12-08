package service

import (
	"errors"
	"net/http"
	"strings"

	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/gin-gonic/gin"
)

// Gateway control headers are consumed before selecting a channel and stripped
// again at the HTTP boundary, including values injected by channel overrides.
func IsGatewayRoutingHeader(name string) bool {
	return strings.EqualFold(name, DataSensitivityHeader) || strings.EqualFold(name, "sensitive") || strings.EqualFold(name, "next") || strings.EqualFold(name, "handover")
}

func ApplyQueueRoutingHeaders(c *gin.Context) *types.NewAPIError {
	var next []string
	for name, values := range c.Request.Header {
		switch {
		case strings.EqualFold(name, "next"):
			next = append(next, values...)
			delete(c.Request.Header, name)
		case strings.EqualFold(name, "handover"):
			for _, value := range values {
				if strings.TrimSpace(value) != "" {
					c.Set("priority_queue_handed_over", true)
				}
			}
			delete(c.Request.Header, name)
		}
	}
	if len(next) > 1 || (len(next) == 1 && next[0] != "" && model.ValidateQueueModelName(next[0]) != nil) {
		return types.NewErrorWithStatusCode(errors.New("next requires one exact model name or an empty value"), types.ErrorCodeInvalidRequest, http.StatusBadRequest, types.ErrOptionWithSkipRetry())
	}
	if len(next) == 1 {
		c.Set("priority_queue_next", next[0])
	}
	return nil
}

// Kept under admin_info so non-admin consumption logs do not disclose routing.
func AppendQueueHandoverAdminInfo(c *gin.Context, other *model.LogOther) {
	if value, ok := c.Get("priority_queue_handover"); ok {
		other.SetAdmin("queue_handover", value)
	}
}
