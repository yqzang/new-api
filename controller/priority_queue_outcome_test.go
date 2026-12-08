package controller

import (
	"context"
	"errors"
	"testing"

	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/stretchr/testify/assert"
)

func TestQueueInferenceOutcomeDistinguishesLateCloseFromInterruptedDelivery(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		attempted            bool
		stream               *relaycommon.StreamStatus
		relayErr             *types.NewAPIError
		clientErr, permitErr error
		want                 string
	}{
		{name: "completed stream then client closes", attempted: true, stream: &relaycommon.StreamStatus{EndReason: relaycommon.StreamEndReasonDone}, clientErr: context.Canceled, want: "success"},
		{name: "completed nonstream then client closes", attempted: true, clientErr: context.Canceled, want: "success"},
		{name: "client interrupts stream", attempted: true, stream: &relaycommon.StreamStatus{EndReason: relaycommon.StreamEndReasonClientGone}, clientErr: context.Canceled, want: "client_cancelled"},
		{name: "soft stream error", attempted: true, stream: &relaycommon.StreamStatus{EndReason: relaycommon.StreamEndReasonDone, ErrorCount: 1}, want: "stream_error"},
		{name: "upstream timeout", attempted: true, stream: &relaycommon.StreamStatus{EndReason: relaycommon.StreamEndReasonTimeout}, want: "stream_error"},
		{name: "local rejection", want: "local_error"},
		{name: "upstream failure", attempted: true, relayErr: types.NewError(errors.New("upstream unavailable"), types.ErrorCodeDoRequestFailed), want: "upstream_error"},
		{name: "lease lost before completion", attempted: true, stream: &relaycommon.StreamStatus{}, permitErr: context.Canceled, want: "lease_lost"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, queueInferenceOutcome(tc.relayErr, tc.attempted, tc.stream, tc.clientErr, tc.permitErr))
		})
	}
}
