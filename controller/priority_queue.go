package controller

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/admission"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// Text-generation protocols participate; other relay protocols remain unchanged.
func usesPriorityQueue(request dto.Request, mode int) bool {
	if !admission.Enabled() {
		return false
	}
	switch request.(type) {
	case *dto.GeneralOpenAIRequest:
		return mode == relayconstant.RelayModeChatCompletions || mode == relayconstant.RelayModeCompletions
	case *dto.ClaudeRequest, *dto.OpenAIResponsesRequest, *dto.OpenAIResponsesCompactionRequest, *dto.GeminiChatRequest:
		return true
	default:
		return false
	}
}

var errQueueEventsRequireStream = errors.New("queue events require a streaming request")

func awaitPriorityQueue(c *gin.Context, request dto.Request, selected ...*admission.Scheduler) (permit *admission.Permit, err error) {
	var scheduler *admission.Scheduler
	if len(selected) > 0 {
		scheduler = selected[0]
	} else {
		scheduler, err = admission.Current()
	}
	if err != nil {
		return nil, err
	}
	return acquirePriorityQueue(c, request, scheduler, false)
}

func acquirePriorityQueue(c *gin.Context, request dto.Request, scheduler *admission.Scheduler, tryOnly bool) (permit *admission.Permit, err error) {
	c.Set("priority_queue_pool", scheduler.Pool())
	id := uuid.NewString()
	if !scheduler.Queued() {
		permit, err = scheduler.Acquire(c.Request.Context(), admission.Request{ID: id}, nil)
		if err != nil {
			return nil, err
		}
		c.Request = c.Request.WithContext(permit.Context())
		c.Set("priority_queue_managed", true)
		return permit, nil
	}
	c.Set("priority_queue_request_id", id)
	e := model.QueueEventEnvelope{ID: id, RequestID: c.GetString(common.RequestIdKey), Type: "queue_attempted", Priority: service.QueueBusinessPriority(c), TokenID: c.GetInt("token_id"), UserID: c.GetInt("id"), Bucket: -1, Sensitivity: service.RequestSensitivityMetadata(c)}
	admission.EmitTo(scheduler.Pool(), e)
	defer func() {
		if err != nil {
			e.Type = "queue_local_failure"
			e.Outcome = "scheduler_error"
			if errors.Is(err, admission.ErrModelBusy) {
				e.Outcome = "handover"
			}
			if errors.Is(err, admission.ErrQueueFull) {
				e.Outcome = "queue_full"
			}
			if errors.Is(err, admission.ErrKeyLimit) {
				e.Outcome = "key_or_user_limit"
			}
			if errors.Is(err, admission.ErrQueueTimeout) {
				e.Outcome = "queue_timeout"
			}
			if c.Request.Context().Err() != nil {
				e.Outcome = "client_cancelled"
			}
			admission.EmitTo(scheduler.Pool(), e)
		}
	}()
	storage, err := common.GetBodyStorage(c)
	if err != nil {
		return nil, err
	}
	release, err := scheduler.Reserve(storage.Size())
	if err != nil {
		return nil, err
	}
	defer release()
	reader, err := storage.NewReader()
	if err != nil {
		return nil, err
	}
	characters, err := admission.CountInputCharacters(reader)
	_ = reader.Close()
	if err != nil {
		return nil, err
	}
	c.Set("priority_queue_length_bucket", scheduler.LengthBucket(characters))
	var feedback func(admission.Progress) error
	events := c.GetHeader("X-New-API-Queue") == "events"
	if events && !request.IsStream(c.Request) {
		return nil, errQueueEventsRequireStream
	}
	if request.IsStream(c.Request) {
		started := time.Now()
		feedback = func(progress admission.Progress) error {
			if events {
				return writeQueueEvent(c, "queue", progress)
			}
			// Standard clients receive only SSE comments, after a real wait. No custom JSON events.
			if progress.State == "admitted" || time.Since(started) < 5*time.Second {
				return nil
			}
			return writeQueueEvent(c, "", nil)
		}
	}
	permit, err = scheduler.Acquire(c.Request.Context(), admission.Request{ID: id, RequestID: e.RequestID, AttemptRecorded: true, TryOnly: tryOnly, Priority: e.Priority, Characters: characters, TokenID: c.GetInt("token_id"), UserID: c.GetInt("id")}, feedback)
	if err != nil {
		return nil, err
	}
	c.Request = c.Request.WithContext(permit.Context())
	c.Set("priority_queue_managed", true)
	c.Set("priority_queue_admitted", true)
	c.Set("priority_queue_wait_ms", permit.Wait.Milliseconds())
	if !c.Writer.Written() {
		c.Header("X-Queue-Wait-Ms", strconv.FormatInt(permit.Wait.Milliseconds(), 10))
	}
	return permit, nil
}

// Queue events and heartbeats are written synchronously by the relay goroutine.
// Once it hands over to the provider's stream writer no queue writer remains.
func writeQueueEvent(c *gin.Context, event string, value any) error {
	var data []byte
	var err error
	if value != nil {
		data, err = common.Marshal(value)
		if err != nil {
			return err
		}
	}
	if err := c.Request.Context().Err(); err != nil {
		return err
	}
	controller := http.NewResponseController(c.Writer)
	if err := controller.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	defer controller.SetWriteDeadline(time.Time{})
	writer := helper.SetEventStreamHeaders(c)
	c.Set("priority_queue_stream_started", true)
	if event == "queue" {
		c.Set("priority_queue_events_started", true)
	}
	frame := ": keep-alive\n\n"
	if value != nil {
		frame = "data: " + string(data) + "\n\n"
		if event != "" {
			frame = "event: " + event + "\n" + frame
		}
	}
	if _, err = writer.WriteString(frame); err != nil {
		return err
	}
	return controller.Flush()
}

func priorityQueueError(err error) *types.NewAPIError {
	status := http.StatusServiceUnavailable
	if errors.Is(err, admission.ErrContextCapacity) {
		status = http.StatusRequestEntityTooLarge
	}
	if errors.Is(err, errQueueEventsRequireStream) {
		status = http.StatusBadRequest
	}
	if errors.Is(err, admission.ErrQueueFull) || errors.Is(err, admission.ErrKeyLimit) || errors.Is(err, admission.ErrQueueTimeout) {
		status = http.StatusTooManyRequests
	}
	return types.NewErrorWithStatusCode(err, types.ErrorCodeGetChannelFailed, status, types.ErrOptionWithSkipRetry())
}

type queuePriorityRequest struct {
	TokenID  *int `json:"token_id"`
	Priority *int `json:"priority" binding:"required,gte=0,lte=100"`
}

func AdminSetTokenQueuePriority(c *gin.Context) {
	var request queuePriorityRequest
	if err := c.ShouldBindJSON(&request); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": err.Error()})
		return
	}
	tokenID := 0
	if request.TokenID != nil {
		tokenID = *request.TokenID
	}
	// Keep the path-based API compatible, but reject conflicting identities.
	if pathID := c.Param("id"); pathID != "" {
		id, err := strconv.Atoi(pathID)
		if err != nil || id <= 0 || (request.TokenID != nil && tokenID != id) {
			c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "invalid or conflicting token id"})
			return
		}
		tokenID = id
	}
	if tokenID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "invalid token id"})
		return
	}
	token := model.Token{Id: tokenID}
	if err := token.UpdateQueuePriority(*request.Priority); err != nil {
		common.ApiError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true, "data": gin.H{"token_id": token.Id, "priority": token.QueuePriority}})
}

func AdminGetPriorityQueueStats(c *gin.Context) {
	scheduler, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		common.ApiError(c, err)
		return
	}
	hours, err := strconv.Atoi(c.DefaultQuery("hours", "24"))
	if err != nil || hours < 1 || hours > 168 {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "hours must be between 1 and 168"})
		return
	}
	stats, err := scheduler.Stats(c.Request.Context(), hours)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	response := struct {
		*admission.Statistics
		Config           queueConfigResponse `json:"config"`
		Concurrency      int64               `json:"concurrency"`
		StaleConcurrency int64               `json:"stale_concurrency"`
	}{stats, queueConfig(stats.Config), stats.Running, stats.StaleRunning}
	c.JSON(http.StatusOK, gin.H{"success": true, "enabled": admission.Enabled(), "data": response})
}

func AdminReclaimQueuePermit(c *gin.Context) {
	var request struct {
		ConfirmedStopped bool `json:"confirmed_upstream_stopped" binding:"required"`
	}
	if err := c.ShouldBindJSON(&request); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "confirm upstream execution has stopped before reclaiming capacity"})
		return
	}
	scheduler, err := admission.ForPool(c.Request.Context(), c.Query("pool"))
	if err != nil {
		common.ApiError(c, err)
		return
	}
	if err := scheduler.Reclaim(c.Request.Context(), c.Param("id")); err != nil {
		common.ApiError(c, err)
		return
	}
	common.SysLog("priority queue stale permit reclaimed by administrator: " + c.Param("id"))
	c.JSON(http.StatusOK, gin.H{"success": true})
}

// Resolve on a fresh metadata object: mapping must not mutate the real request,
// billing identity or shared ChannelMeta before the provider adaptor runs.
func queueBackendModel(c *gin.Context, origin string, mode int) (string, error) {
	preview := &relaycommon.RelayInfo{OriginModelName: origin, RelayMode: mode, ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: origin}}
	if err := helper.ModelMappedHelper(c, preview, nil); err != nil {
		return "", err
	}
	if err := model.ValidateQueueModelName(preview.UpstreamModelName); err != nil {
		return "", err
	}
	return preview.UpstreamModelName, nil
}

func validateQueueRetryModel(c *gin.Context, mode int) error {
	bound := c.GetString("priority_queue_backend_model")
	if bound == "" {
		return nil
	}
	current, err := queueBackendModel(c, c.GetString("priority_queue_origin_model"), mode)
	if err != nil {
		return err
	}
	if current != bound {
		return errors.New("retry resolves to a different backend model; submit a new request for model admission")
	}
	return nil
}

// A completed relay stays successful even if the client closes its connection
// while post-response accounting finishes. StreamStatus records interruption
// during delivery; the context alone cannot distinguish that from a later close.
func queueInferenceOutcome(relayErr *types.NewAPIError, attempted bool, stream *relaycommon.StreamStatus, clientErr, permitErr error) string {
	if attempted && relayErr == nil && stream.IsNormalEnd() && !stream.HasErrors() {
		return "success"
	}
	if clientErr != nil {
		return "client_cancelled"
	}
	if permitErr != nil {
		return "lease_lost"
	}
	if stream != nil && (!stream.IsNormalEnd() || stream.HasErrors()) {
		return "stream_error"
	}
	if !attempted {
		return "local_error"
	}
	return "upstream_error"
}
