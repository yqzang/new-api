package upstream_pressure

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAttemptClassifiesCapacityQuotaAndProtocolResults(t *testing.T) {
	var events []Event
	Register("test-pressure", func(event Event) { events = append(events, event) })
	t.Cleanup(func() { Unregister("test-pressure") })

	for _, tc := range []struct {
		name    string
		status  int
		payload string
		want    string
	}{
		{name: "ambiguous http rate limit", status: 429, want: "unknown_429"},
		{name: "capacity protocol error", status: 200, payload: `{"error":{"code":"capacity_exceeded"}}`, want: "capacity_429"},
		{name: "quota protocol error", status: 200, payload: `{"error":{"code":"insufficient_quota"}}`, want: "quota_429"},
		{name: "stream error", status: 200, payload: `{"type":"response.failed"}`, want: "protocol_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := Begin("test-pressure", 12, 3, true)
			require.NotNil(t, a)
			a.Headers(tc.status)
			if tc.payload != "" {
				a.Protocol(tc.payload)
			}
			a.Finish("success")
			a.Finish("transport_error")
			got := events[len(events)-1]
			assert.Equal(t, "finish", got.Kind)
			assert.Equal(t, tc.want, got.Outcome)
			assert.Equal(t, 12, got.Channel)
			assert.Equal(t, 3, got.Bucket)
		})
	}
	assert.Len(t, events, 8, "one start and one idempotent finish event per attempt")
}

func TestAttemptDoesNotRetainOrEmitWithoutSink(t *testing.T) {
	assert.Nil(t, Begin("unregistered", 1, 1, false))
	var events []Event
	Register("privacy", func(event Event) { events = append(events, event) })
	t.Cleanup(func() { Unregister("privacy") })
	a := Begin("privacy", 1, 1, false)
	require.NotNil(t, a)
	a.Usage(8)
	a.Finish("success")
	assert.Len(t, events, 2)
	assert.EqualValues(t, 8, *events[1].OutputTokens)
}
