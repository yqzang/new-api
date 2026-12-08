package middleware

import (
	"context"
	"encoding/hex"

	"github.com/QuantumNous/new-api/common"
	"github.com/gin-gonic/gin"
)

func RequestId() func(c *gin.Context) {
	logArrival := common.GetEnvOrDefaultBool("LOG_CLIENT_REQUEST_ARRIVAL", false)
	return func(c *gin.Context) {
		id := common.NewRequestId()
		c.Set(common.RequestIdKey, id)
		ctx := context.WithValue(c.Request.Context(), common.RequestIdKey, id)
		c.Request = c.Request.WithContext(ctx)
		c.Header(common.RequestIdKey, id)
		if logArrival {
			clientID := c.GetHeader("X-Client-Logical-Request-Id")
			var decoded [16]byte
			if len(clientID) == hex.EncodedLen(len(decoded)) {
				if _, err := hex.Decode(decoded[:], []byte(clientID)); err == nil {
					common.SysLog("client_request_arrival " + clientID + " " + id)
				}
			}
		}
		c.Next()
	}
}
