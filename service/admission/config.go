package admission

import (
	"crypto/sha256"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
)

// Config is deliberately independent of the admin UI and upstream relay settings.
// Nodes sharing a pool must use the same policy; Redis rejects mismatched policies.
type Config struct {
	ModelName            string `json:"model_name,omitempty"`
	ModelRevision        int64  `json:"model_revision,omitempty"`
	ModelEnabled         bool   `json:"model_enabled,omitempty"`
	NextModel            string `json:"next_model,omitempty"`
	NextSensitiveModel   string `json:"next_sensitive_model,omitempty"`
	Pool                 string `json:"pool"`
	MaxRunning           int    `json:"max_running"`
	MaxRunningCharacters int    `json:"max_running_characters,omitempty"`
	MaxWaiting           int    `json:"max_waiting"`
	MaxWaitingPerKey     int    `json:"max_waiting_per_key"`
	MaxWaitingPerUser    int    `json:"max_waiting_per_user"`
	MaxLocalWaiting      int    `json:"max_local_waiting"`
	MaxLocalBodyMB       int    `json:"max_local_body_mb"`
	MaxWaitSeconds       int    `json:"max_wait_seconds"`
	LeaseSeconds         int    `json:"lease_seconds"`
	AgingSeconds         int    `json:"-"`
	KeyWeight            int    `json:"-"`
	LengthWeight         int    `json:"-"`
	RetentionDays        int    `json:"retention_days"`
	CharLimits           []int  `json:"-"`
}

func Enabled() bool {
	value := os.Getenv("PRIORITY_QUEUE_ENABLED")
	enabled, err := strconv.ParseBool(value)
	// Invalid nonempty values enter validation and fail closed rather than bypassing admission.
	return enabled || (value != "" && err != nil)
}

var poolPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func LoadConfig() (Config, error) {
	cfg := Config{Pool: os.Getenv("PRIORITY_QUEUE_POOL"), MaxRunning: 16, MaxWaiting: 1000,
		MaxWaitingPerKey: 32, MaxWaitingPerUser: 64, MaxLocalWaiting: 128, MaxLocalBodyMB: 64,
		MaxWaitSeconds: 300, LeaseSeconds: 30, AgingSeconds: 5, KeyWeight: 10, LengthWeight: 1,
		RetentionDays: 90, CharLimits: []int{2048, 4096, 8192, 16384, 32768, 49152, 73728, 98304, 131072}}
	if cfg.Pool == "" {
		cfg.Pool = "default"
	}
	if !poolPattern.MatchString(cfg.Pool) {
		return cfg, fmt.Errorf("invalid PRIORITY_QUEUE_POOL")
	}
	if scope := Scope(); scope != "global" && scope != "model" {
		return cfg, fmt.Errorf("PRIORITY_QUEUE_SCOPE must be global or model")
	}
	for _, name := range []string{"AGING_SECONDS", "KEY_WEIGHT", "LENGTH_WEIGHT", "CHAR_LIMITS"} {
		if os.Getenv("PRIORITY_QUEUE_"+name) != "" {
			return cfg, fmt.Errorf("PRIORITY_QUEUE_%s is obsolete; use the versioned dynamic policy", name)
		}
	}
	if value := os.Getenv("PRIORITY_QUEUE_ENABLED"); value != "" {
		if _, err := strconv.ParseBool(value); err != nil {
			return cfg, fmt.Errorf("invalid PRIORITY_QUEUE_ENABLED: %w", err)
		}
	}
	fields := []struct {
		name     string
		target   *int
		min, max int
	}{
		{"MAX_RUNNING_CHARACTERS", &cfg.MaxRunningCharacters, 0, 2147483647},
		{"MAX_RUNNING", &cfg.MaxRunning, 1, 10000}, {"MAX_WAITING", &cfg.MaxWaiting, 1, 10000},
		{"MAX_WAITING_PER_KEY", &cfg.MaxWaitingPerKey, 1, 10000}, {"MAX_WAITING_PER_USER", &cfg.MaxWaitingPerUser, 1, 10000},
		{"MAX_LOCAL_WAITING", &cfg.MaxLocalWaiting, 1, 10000}, {"MAX_LOCAL_BODY_MB", &cfg.MaxLocalBodyMB, 1, 1048576},
		{"MAX_WAIT_SECONDS", &cfg.MaxWaitSeconds, 1, 86400}, {"LEASE_SECONDS", &cfg.LeaseSeconds, 6, 3600},
		{"RETENTION_DAYS", &cfg.RetentionDays, 1, 365},
	}
	for _, field := range fields {
		name := "PRIORITY_QUEUE_" + field.name
		if value := os.Getenv(name); value != "" {
			n, err := strconv.Atoi(value)
			if err != nil || n < field.min || n > field.max {
				return cfg, fmt.Errorf("%s must be in [%d, %d]", name, field.min, field.max)
			}
			*field.target = n
		}
	}
	return cfg, nil
}

func (c Config) LengthBucket(characters int) int {
	for i, limit := range c.CharLimits {
		if characters <= limit {
			return i
		}
	}
	return len(c.CharLimits)
}

func (c Config) prefix() string { return "admission:{" + c.Pool + "}:" }

func (c Config) fingerprint() string {
	// Local resource limits do not change global scheduling policy.
	c.MaxLocalWaiting, c.MaxLocalBodyMB = 0, 0
	// Dynamic policy is independently versioned and never invalidates permits.
	c.AgingSeconds, c.KeyWeight, c.LengthWeight, c.CharLimits = 0, 0, 0, nil
	c.ModelRevision, c.ModelEnabled = 0, false
	data, _ := common.Marshal(c)
	return fmt.Sprintf("v2:%x", sha256.Sum256(data))
}

func (c Config) lease() time.Duration { return time.Duration(c.LeaseSeconds) * time.Second }
