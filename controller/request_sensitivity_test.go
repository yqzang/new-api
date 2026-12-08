package controller

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSensitiveAdmissionUsesAuthorizedRequestPriority(t *testing.T) {
	scheduler := admissionControllerFixture(t)
	require.NoError(t, service.InitDataSensitivityPolicy(`{"internal_channel_ids":[101],"priority_token_ids":[7]}`))
	t.Cleanup(func() { require.NoError(t, service.InitDataSensitivityPolicy("")) })
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"messages":[{"role":"user","content":"合同"}]}`))
	c.Request.Header.Set(service.DataSensitivityHeader, "sensitive")
	c.Set("token_id", 7)
	c.Set("token_queue_priority", 55)
	require.Nil(t, service.ApplyRequestSensitivity(c))
	permit, err := awaitPriorityQueue(c, &dto.GeneralOpenAIRequest{})
	require.NoError(t, err)
	t.Cleanup(func() { permit.Release(); common.CleanupBodyStorage(c) })
	stats, err := scheduler.Stats(context.Background(), 1)
	require.NoError(t, err)
	require.Len(t, stats.Samples, 1)
	assert.Equal(t, 85, stats.Samples[0].Priority)
	assert.Equal(t, "admitted", stats.Samples[0].Outcome)
	assert.EqualValues(t, 1, stats.Samples[0].Count)
	assert.Equal(t, 55, c.GetInt("token_queue_priority"))
}
