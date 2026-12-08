package admission

import (
	"fmt"
	"io"
	"sync"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
)

// CountInputCharacters measures decoded user text, history and tool definitions.
// It deliberately does not invoke the billing tokenizer or include binary media.
func CountInputCharacters(reader io.Reader) (int, error) {
	var body map[string]any
	if err := common.DecodeJson(reader, &body); err != nil {
		return 0, fmt.Errorf("queue input: %w", err)
	}
	total := 0
	for _, key := range []string{"messages", "prompt", "prefix", "suffix", "input", "instruction", "instructions", "system", "tools", "functions", "contents", "systemInstruction", "system_instruction"} {
		total += inputCharacters(body[key])
	}
	return total, nil
}

func inputCharacters(value any) int {
	switch value := value.(type) {
	case string:
		return utf8.RuneCountInString(value)
	case []any:
		total := 0
		for _, item := range value {
			total += inputCharacters(item)
		}
		return total
	case map[string]any:
		total := 0
		for key, item := range value {
			switch key {
			case "role", "type", "id", "tool_call_id", "mimeType", "mime_type", "image_url", "imageUrl", "file_url", "file_id", "inlineData", "inline_data", "fileData", "file_data", "source", "image", "video_url", "input_audio":
				continue
			}
			total += inputCharacters(item)
		}
		return total
	default:
		return 0
	}
}

var localWaiters struct {
	sync.Mutex
	count int
	bytes int64
}

// Reserve bounds resident waiting requests per gateway even when Redis is down.
// The body budget includes disk-backed payloads because parsed DTOs remain resident.
func (s *Scheduler) Reserve(bytes int64) (func(), error) {
	localWaiters.Lock()
	defer localWaiters.Unlock()
	if bytes < 0 || localWaiters.count >= s.cfg.MaxLocalWaiting || bytes > int64(s.cfg.MaxLocalBodyMB)*1024*1024-localWaiters.bytes {
		return nil, ErrQueueFull
	}
	localWaiters.count++
	localWaiters.bytes += bytes
	var once sync.Once
	return func() {
		once.Do(func() {
			localWaiters.Lock()
			defer localWaiters.Unlock()
			localWaiters.count--
			localWaiters.bytes -= bytes
		})
	}, nil
}
