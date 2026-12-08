package service

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/gin-gonic/gin"
)

const DataSensitivityHeader = "X-Data-Sensitivity"
const requestSensitivityKey = "request_data_sensitivity"

// This deployment policy is supplied by the operator, never by a relay client.
// IDs are database IDs, not API key strings. A low queue score is not a lock.
type dataSensitivityPolicy struct {
	InternalChannelIDs     []int `json:"internal_channel_ids"`
	PriorityTokenIDs       []int `json:"priority_token_ids"`
	SensitiveTokenIDs      []int `json:"sensitive_token_ids"`
	PriorityLockedTokenIDs []int `json:"priority_locked_token_ids"`
	SensitivePriority      int   `json:"sensitive_priority"`
	EnforceUnknown         bool  `json:"enforce_unknown"`
	revision               string
}

type requestSensitivity struct {
	policy   *dataSensitivityPolicy
	metadata model.RequestSensitivityMetadata
	err      *types.NewAPIError
}

var activeDataSensitivityPolicy atomic.Pointer[dataSensitivityPolicy]
var defaultDataSensitivityPolicy = &dataSensitivityPolicy{SensitivePriority: 85, revision: "unconfigured"}

// InitDataSensitivityPolicy validates the complete policy before publishing an
// immutable snapshot. Production calls this once, before accepting requests.
func InitDataSensitivityPolicy(raw string) error {
	p := &dataSensitivityPolicy{SensitivePriority: 85}
	raw = strings.TrimSpace(raw)
	if raw != "" {
		if len(raw) > 65536 || !strings.HasPrefix(raw, "{") {
			return errors.New("DATA_SENSITIVITY_POLICY must be a JSON object of at most 64 KiB")
		}
		var fields map[string]any
		if err := common.UnmarshalJsonStr(raw, &fields); err != nil {
			return errors.New("invalid DATA_SENSITIVITY_POLICY JSON")
		}
		for key, value := range fields {
			switch key {
			case "internal_channel_ids", "priority_token_ids", "sensitive_token_ids", "priority_locked_token_ids", "sensitive_priority", "enforce_unknown":
			default:
				return fmt.Errorf("unknown DATA_SENSITIVITY_POLICY field: %s", key)
			}
			if value == nil {
				return fmt.Errorf("DATA_SENSITIVITY_POLICY field %s must not be null", key)
			}
		}
		if err := common.UnmarshalJsonStr(raw, p); err != nil {
			return errors.New("invalid DATA_SENSITIVITY_POLICY field type")
		}
	}
	if p.SensitivePriority < 80 || p.SensitivePriority > 89 {
		return errors.New("sensitive_priority must be between 80 and 89")
	}
	for _, ids := range [][]int{p.InternalChannelIDs, p.PriorityTokenIDs, p.SensitiveTokenIDs, p.PriorityLockedTokenIDs} {
		if len(ids) > 1000 {
			return errors.New("sensitivity policy ID lists must contain at most 1000 IDs")
		}
		slices.Sort(ids)
		for i, id := range ids {
			if id <= 0 || (i > 0 && ids[i-1] == id) {
				return errors.New("sensitivity policy IDs must be positive and unique within each list")
			}
		}
	}
	if len(p.InternalChannelIDs) == 0 && (len(p.PriorityTokenIDs) > 0 || len(p.SensitiveTokenIDs) > 0 || p.EnforceUnknown) {
		return errors.New("an internal channel allowlist is required by the sensitivity policy")
	}
	b, err := common.Marshal(p)
	if err != nil {
		return err
	}
	p.revision = fmt.Sprintf("%x", sha256.Sum256(b))
	activeDataSensitivityPolicy.Store(p)
	return nil
}

// ApplyRequestSensitivity runs after authentication and before channel selection.
// Client declarations restrict routing, but only server-authorized token IDs can
// receive an elevation. Neither the token row nor its cached score is changed.
func ApplyRequestSensitivity(c *gin.Context) (policyErr *types.NewAPIError) {
	if value, exists := c.Get(requestSensitivityKey); exists {
		return value.(*requestSensitivity).err
	}
	decision := &requestSensitivity{}
	defer func() {
		decision.err = policyErr
		c.Set(requestSensitivityKey, decision)
	}()
	var values []string
	aliasSensitive := false
	for name, v := range c.Request.Header {
		if strings.EqualFold(name, "sensitive") {
			for _, value := range v {
				aliasSensitive = aliasSensitive || strings.TrimSpace(value) != ""
			}
			delete(c.Request.Header, name)
		}
		if strings.EqualFold(name, DataSensitivityHeader) {
			values = append(values, v...)
			delete(c.Request.Header, name) // Consume control headers; do not relay them.
		}
	}
	declared := "unknown"
	if len(values) > 0 {
		if len(values) != 1 {
			return types.NewErrorWithStatusCode(errors.New("X-Data-Sensitivity requires exactly one value"), types.ErrorCodeInvalidRequest, http.StatusBadRequest, types.ErrOptionWithSkipRetry())
		}
		declared = strings.ToLower(strings.TrimSpace(values[0]))
		switch declared {
		case "sensitive", "non_sensitive", "unknown":
		default:
			return types.NewErrorWithStatusCode(errors.New("X-Data-Sensitivity must be sensitive, non_sensitive or unknown"), types.ErrorCodeInvalidRequest, http.StatusBadRequest, types.ErrOptionWithSkipRetry())
		}
	}
	// Any nonempty legacy sensitive marker restricts routing; even "false"
	// cannot override an internal-only declaration or grant priority by itself.
	if aliasSensitive {
		declared = "sensitive"
	}
	p := activeDataSensitivityPolicy.Load()
	if p == nil {
		p = defaultDataSensitivityPolicy
	}
	id := c.GetInt("token_id")
	basePriority := c.GetInt("token_queue_priority")
	m := model.RequestSensitivityMetadata{
		Declared: declared, Effective: "unknown", Source: "unverified", PolicyRevision: p.revision,
		BasePriority: basePriority, EffectivePriority: basePriority,
		PriorityAuthorized: id > 0 && slices.Contains(p.PriorityTokenIDs, id),
		PriorityLocked:     id > 0 && slices.Contains(p.PriorityLockedTokenIDs, id),
	}
	if declared == "sensitive" {
		m.Effective, m.Source = "sensitive", "header"
	}
	if id > 0 && slices.Contains(p.SensitiveTokenIDs, id) {
		m.Effective, m.Source = "sensitive", "token_policy"
	}
	m.InternalOnly = m.Effective == "sensitive" || p.EnforceUnknown
	if m.Effective == "sensitive" && m.PriorityAuthorized && !m.PriorityLocked && basePriority < p.SensitivePriority {
		m.EffectivePriority = p.SensitivePriority
		m.BoostApplied = true
	}
	decision.policy, decision.metadata = p, m
	if !m.InternalOnly {
		return nil
	}
	// Limit this policy to the supported generation endpoints. This constrains
	// gateway channel selection, not media fetches or tools within a request.
	path := c.Request.URL.Path
	supported := false
	if c.Request.Method == http.MethodPost {
		switch path {
		case "/v1/chat/completions", "/v1/completions", "/v1/messages", "/v1/responses", "/v1/responses/compact", "/pg/chat/completions":
			supported = true
		default:
			supported = (strings.HasPrefix(path, "/v1beta/models/") || strings.HasPrefix(path, "/v1/models/")) &&
				(strings.HasSuffix(path, ":generateContent") || strings.HasSuffix(path, ":streamGenerateContent"))
		}
	}
	if !supported {
		return types.NewErrorWithStatusCode(errors.New("data sensitivity policy is not supported for this endpoint"), types.ErrorCodeAccessDenied, http.StatusForbidden, types.ErrOptionWithSkipRetry())
	}
	if len(p.InternalChannelIDs) == 0 {
		return types.NewErrorWithStatusCode(errors.New("no internal channels configured for data sensitivity policy"), types.ErrorCodeGetChannelFailed, http.StatusServiceUnavailable, types.ErrOptionWithSkipRetry())
	}
	return nil
}

// RequestSensitivityMetadata returns a copy so callers cannot change the policy
// decision retained across affinity selection and retries.
func RequestSensitivityMetadata(c *gin.Context) *model.RequestSensitivityMetadata {
	if c == nil {
		return nil
	}
	value, _ := c.Get(requestSensitivityKey)
	if d, ok := value.(*requestSensitivity); ok && d.metadata.Declared != "" {
		m := d.metadata
		return &m
	}
	return nil
}

func QueueBusinessPriority(c *gin.Context) int {
	if m := RequestSensitivityMetadata(c); m != nil {
		return m.EffectivePriority
	}
	return c.GetInt("token_queue_priority")
}

// nil means unrestricted; a non-nil empty slice denies every channel.
func SensitivityAllowedChannelIDs(c *gin.Context) []int {
	if c == nil {
		return nil
	}
	value, _ := c.Get(requestSensitivityKey)
	if d, ok := value.(*requestSensitivity); ok {
		if d.err != nil {
			return []int{}
		}
		if d.metadata.InternalOnly {
			return append([]int{}, d.policy.InternalChannelIDs...)
		}
	}
	return nil
}

func ValidateSensitiveChannel(c *gin.Context, channelID int) *types.NewAPIError {
	ids := SensitivityAllowedChannelIDs(c)
	if ids != nil && !slices.Contains(ids, channelID) {
		return types.NewErrorWithStatusCode(errors.New("channel is not allowed by data sensitivity policy"), types.ErrorCodeAccessDenied, http.StatusForbidden, types.ErrOptionWithSkipRetry())
	}
	return nil
}

func AppendSensitivityAdminInfo(c *gin.Context, adminInfo map[string]interface{}) {
	if m := RequestSensitivityMetadata(c); m != nil {
		adminInfo["data_sensitivity"] = m
	}
}

// Audit refusals before queue admission as well as completed marked requests.
// This line contains only fixed labels, numeric IDs and policy/priority metadata.
func LogRequestSensitivity(c *gin.Context) {
	m := RequestSensitivityMetadata(c)
	if m == nil || (m.Declared == "unknown" && !m.InternalOnly) {
		return
	}
	b, err := common.Marshal(m)
	if err == nil {
		logger.LogInfo(c, fmt.Sprintf("data_sensitivity token_id=%d channel_id=%d status=%d metadata=%s", c.GetInt("token_id"), c.GetInt("channel_id"), c.Writer.Status(), b))
	}
}
