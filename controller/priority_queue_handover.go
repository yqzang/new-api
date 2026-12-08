package controller

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/middleware"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/admission"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	"github.com/gin-gonic/gin"
)

// Admission and congestion detection share one Redis operation. A busy source
// leaves no lease behind; only the final model owns a permit across retries.
func acquireRelayQueue(c *gin.Context, info *relaycommon.RelayInfo) (*admission.Permit, *relaycommon.RelayInfo, *types.NewAPIError) {
	var scheduler *admission.Scheduler
	var err error
	backend := ""
	if admission.Scope() == "model" {
		backend, err = queueBackendModel(c, info.OriginModelName, info.RelayMode)
		if err == nil {
			c.Set("priority_queue_backend_model", backend)
			c.Set("priority_queue_origin_model", info.OriginModelName)
			scheduler, err = admission.ForModel(c.Request.Context(), backend)
		}
	} else {
		scheduler, err = admission.Current()
	}
	if err != nil {
		return nil, info, priorityQueueError(err)
	}
	target := ""
	_, fixedChannel := common.GetContextKey(c, constant.ContextKeyTokenSpecificChannelId)
	if admission.Scope() == "model" && scheduler.Queued() && !c.GetBool("priority_queue_handed_over") && !fixedChannel {
		sensitive := service.RequestSensitivityMetadata(c)
		if sensitive != nil && (sensitive.Effective == "sensitive" || sensitive.InternalOnly) {
			target = scheduler.HandoverTarget(true)
		} else {
			target = c.GetString("priority_queue_next")
			if target == "" {
				target = scheduler.HandoverTarget(false)
			}
		}
		if info.RelayMode == relayconstant.RelayModeResponsesCompact && target != "" {
			target = ratio_setting.WithCompactModelSuffix(target)
		}
	}
	if target == info.OriginModelName {
		target = ""
	}
	permit, err := acquirePriorityQueue(c, info.Request, scheduler, target != "")
	if !errors.Is(err, admission.ErrModelBusy) {
		if err != nil {
			return nil, info, priorityQueueError(err)
		}
		return permit, info, nil
	}

	// A handover is a new routing decision, with exactly the same model/group
	// permissions and sensitivity restrictions as a direct client request.
	c.Set("priority_queue_handed_over", true)
	audit := map[string]interface{}{
		"source_model": info.OriginModelName, "source_backend": backend,
		"source_pool": scheduler.Pool(), "source_attempt_id": c.GetString("priority_queue_request_id"),
		"target_model": target, "state": "selecting",
	}
	c.Set("priority_queue_handover", audit)
	if common.GetContextKeyBool(c, constant.ContextKeyTokenModelLimitEnabled) {
		value, _ := common.GetContextKey(c, constant.ContextKeyTokenModelLimit)
		limits, _ := value.(map[string]bool)
		if _, allowed := limits[ratio_setting.FormatMatchingModelName(target)]; !allowed {
			audit["state"] = "model_forbidden"
			return nil, info, types.NewErrorWithStatusCode(errors.New("handover model is not allowed by this API key"), types.ErrorCodeAccessDenied, http.StatusForbidden, types.ErrOptionWithSkipRetry())
		}
	}

	// Clone the URL as well as the request: Gemini identifies its model in the
	// path. Preserve its operation and query, including streaming options.
	c.Request = c.Request.Clone(c.Request.Context())
	if info.RelayFormat == types.RelayFormatGemini {
		path := c.Request.URL.Path
		start := strings.Index(path, "/models/")
		if start < 0 {
			return nil, info, priorityQueueError(errors.New("invalid Gemini model path for handover"))
		}
		start += len("/models/")
		end := strings.LastIndex(path[start:], ":")
		if end < 0 {
			return nil, info, priorityQueueError(errors.New("missing Gemini operation for handover"))
		}
		c.Request.URL.Path = path[:start] + target + path[start+end:]
		c.Request.URL.RawPath = ""
		c.Request.RequestURI = c.Request.URL.RequestURI()
	}
	service.ResetChannelAffinityContext(c)
	for _, key := range []string{string(constant.ContextKeyAutoGroup), string(constant.ContextKeyAutoGroupIndex), string(constant.ContextKeyAutoGroupRetryIndex)} {
		c.Set(key, nil)
	}
	// The playground may have selected another permitted group. Preserve that
	// decision; otherwise retain the token's auto-group selection semantics.
	group := info.TokenGroup
	if info.IsPlayground {
		group = info.UsingGroup
	}
	channel, selectedGroup, selectErr := service.CacheGetRandomSatisfiedChannel(&service.RetryParam{
		Ctx: c, TokenGroup: group, ModelName: target, RequestPath: c.Request.URL.Path, Retry: common.GetPointer(0),
	})
	if selectErr != nil || channel == nil {
		audit["state"] = "target_unavailable"
		return nil, info, priorityQueueError(errors.New("no permitted channel is available for the handover model"))
	}
	common.SetContextKey(c, constant.ContextKeyUsingGroup, selectedGroup)
	for _, key := range []string{string(constant.ContextKeyChannelOrganization), "api_version", "region", "plugin", "bot_id"} {
		c.Set(key, nil)
	}
	if setupErr := middleware.SetupContextForSelectedChannel(c, channel, target); setupErr != nil {
		audit["state"] = "target_rejected"
		return nil, info, setupErr
	}
	targetBackend, err := queueBackendModel(c, target, info.RelayMode)
	if err != nil {
		return nil, info, priorityQueueError(err)
	}
	targetQueue, err := admission.ForModel(c.Request.Context(), targetBackend)
	if err != nil {
		return nil, info, priorityQueueError(err)
	}
	// Passthrough adaptors read cached bytes rather than the parsed DTO. Rewrite
	// only the model field there; retain unknown provider-specific parameters.
	if info.RelayFormat != types.RelayFormatGemini {
		if err = rewriteHandoverBody(c, targetBackend, targetQueue); err != nil {
			return nil, info, priorityQueueError(err)
		}
	}
	info.Request.SetModelName(target)
	nextInfo, err := relaycommon.GenRelayInfo(c, info.RelayFormat, info.Request, nil)
	if err != nil {
		return nil, info, types.NewError(err, types.ErrorCodeGenRelayInfoFailed, types.ErrOptionWithSkipRetry())
	}
	c.Set("priority_queue_backend_model", targetBackend)
	c.Set("priority_queue_origin_model", target)
	audit["target_backend"], audit["target_pool"], audit["state"] = targetBackend, targetQueue.Pool(), "waiting"
	c.Header("Handover", "true")
	permit, err = acquirePriorityQueue(c, info.Request, targetQueue, false)
	if err != nil {
		audit["state"] = "admission_failed"
		return nil, nextInfo, priorityQueueError(err)
	}
	audit["state"] = "admitted"
	return permit, nextInfo, nil
}

func rewriteHandoverBody(c *gin.Context, backend string, scheduler *admission.Scheduler) error {
	storage, err := common.GetBodyStorage(c)
	if err != nil {
		return err
	}
	release, err := scheduler.Reserve(storage.Size())
	if err != nil {
		return err
	}
	defer release()
	raw, err := storage.Bytes()
	if err != nil {
		return err
	}
	var body map[string]json.RawMessage
	if err = common.Unmarshal(raw, &body); err != nil {
		return err
	}
	if body == nil {
		return errors.New("handover requires a JSON object body")
	}
	body["model"], err = common.Marshal(backend)
	if err != nil {
		return err
	}
	raw, err = common.Marshal(body)
	if err != nil {
		return err
	}
	replacement, err := common.CreateBodyStorage(raw)
	if err != nil {
		return err
	}
	common.CleanupBodyStorage(c)
	c.Set(common.KeyRequestBody, nil)
	c.Set(common.KeyBodyStorage, replacement)
	c.Request.Body = io.NopCloser(replacement)
	c.Request.ContentLength = replacement.Size()
	c.Request.GetBody = nil
	c.Request.Header.Del("Content-Length")
	return nil
}
