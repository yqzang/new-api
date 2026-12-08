// Package upstream_pressure measures actual HTTP attempts without retaining
// prompts, credentials, URLs or provider error messages. A missing sink is off.
package upstream_pressure

import (
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/tidwall/gjson"
)

type Event struct {
	ID           string `json:"id"`
	Epoch        string `json:"epoch,omitempty"`
	Kind         string `json:"kind"`
	Channel      int    `json:"channel"`
	Bucket       int    `json:"bucket"`
	Stream       bool   `json:"stream"`
	Status       int    `json:"status"`
	Outcome      string `json:"outcome"`
	LatencyMS    int64  `json:"latency_ms"`
	ProtocolMS   *int64 `json:"protocol_ms,omitempty"`
	ContentMS    *int64 `json:"content_ms,omitempty"`
	OutputTokens *int64 `json:"output_tokens,omitempty"`
}

type Sink func(Event)

var sinks sync.Map

func Register(pool string, sink Sink) { sinks.Store(pool, sink) }
func Unregister(pool string)          { sinks.Delete(pool) }

type Attempt struct {
	mu             sync.Mutex
	sink           Sink
	event          Event
	start          time.Time
	done           bool
	protocolFailed bool
	capacity429    bool
	quota429       bool
}

func Begin(pool string, channel, bucket int, stream bool) *Attempt {
	value, ok := sinks.Load(pool)
	if !ok {
		return nil
	}
	a := &Attempt{sink: value.(Sink), start: time.Now(), event: Event{ID: uuid.NewString(), Channel: channel, Bucket: bucket, Stream: stream, Kind: "start"}}
	a.sink(a.event)
	return a
}

func (a *Attempt) Headers(status int) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.event.Status = status
	// An HTTP 429 alone does not distinguish quota from compute saturation.
}

// Protocol observes bounded SSE JSON already parsed by the relay scanner.
// Only recognized semantic output counts as content; role/usage/pings do not.
func (a *Attempt) Protocol(data string) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.done {
		return
	}
	elapsed := time.Since(a.start).Milliseconds()
	if a.event.ProtocolMS == nil {
		a.event.ProtocolMS = &elapsed
	}
	j := gjson.Parse(data)
	if j.Get("error").Exists() || j.Get("type").String() == "error" || j.Get("type").String() == "response.failed" {
		a.protocolFailed = true
		code := j.Get("error.code").String()
		typ := j.Get("error.type").String()
		a.capacity429 = code == "server_overloaded" || code == "overloaded_error" || typ == "overloaded_error" || code == "capacity_exceeded"
		a.quota429 = code == "insufficient_quota" || code == "quota_exceeded" || typ == "insufficient_quota"
	}
	content := j.Get("choices.0.delta.content").String() != "" || j.Get("choices.0.text").String() != "" || j.Get("delta.text").String() != "" || j.Get("delta.partial_json").String() != "" || j.Get("candidates.0.content.parts.0.text").String() != ""
	for _, tool := range j.Get("choices.0.delta.tool_calls").Array() {
		if tool.Get("function.name").String() != "" || tool.Get("function.arguments").String() != "" {
			content = true
		}
	}
	typ := j.Get("type").String()
	if (typ == "response.output_text.delta" || typ == "response.function_call_arguments.delta") && j.Get("delta").String() != "" {
		content = true
	}
	if content && a.event.ContentMS == nil {
		a.event.ContentMS = &elapsed
	}
	if usage := j.Get("usage.completion_tokens"); usage.Exists() && usage.Int() >= 0 {
		v := usage.Int()
		a.event.OutputTokens = &v
	}
	if usage := j.Get("usage.output_tokens"); usage.Exists() && usage.Int() >= 0 {
		v := usage.Int()
		a.event.OutputTokens = &v
	}
}

func (a *Attempt) Usage(tokens int64) {
	if a == nil || tokens < 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.event.OutputTokens = &tokens
}

// Finish is idempotent. The controller supplies final protocol/client outcome;
// transport failures use the same path and cannot be counted twice.
func (a *Attempt) Finish(outcome string) {
	if a == nil {
		return
	}
	a.mu.Lock()
	if a.done {
		a.mu.Unlock()
		return
	}
	a.done = true
	a.event.Kind = "finish"
	a.event.LatencyMS = time.Since(a.start).Milliseconds()
	switch {
	case outcome == "client_cancelled":
		a.event.Outcome = "client_cancelled"
	case a.quota429:
		a.event.Outcome = "quota_429"
	case a.capacity429:
		a.event.Outcome = "capacity_429"
	case a.event.Status == 429:
		a.event.Outcome = "unknown_429"
	case a.event.Status >= 500:
		a.event.Outcome = "upstream_5xx"
	case outcome == "transport_timeout":
		a.event.Outcome = outcome
	case a.protocolFailed:
		a.event.Outcome = "protocol_error"
	case outcome != "success":
		a.event.Outcome = outcome
	case a.event.Status < 200 || a.event.Status >= 300:
		a.event.Outcome = "upstream_4xx"
	default:
		a.event.Outcome = "success"
	}
	e := a.event
	a.mu.Unlock()
	a.sink(e)
}
