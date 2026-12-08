package model

// RequestSensitivityMetadata is an admission/routing decision, not a content
// detector verdict. non_sensitive declarations remain effectively unknown.
type RequestSensitivityMetadata struct {
	Declared           string `json:"declared"`
	Effective          string `json:"effective"`
	Source             string `json:"source"`
	InternalOnly       bool   `json:"internal_only"`
	PolicyRevision     string `json:"policy_revision"`
	BasePriority       int    `json:"base_priority"`
	EffectivePriority  int    `json:"effective_priority"`
	PriorityAuthorized bool   `json:"priority_authorized"`
	PriorityLocked     bool   `json:"priority_locked"`
	BoostApplied       bool   `json:"boost_applied"`
}
