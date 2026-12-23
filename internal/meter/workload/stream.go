package workload

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
)

type streamResult struct {
	Success bool
	TTFT    *float64
	TPOT    *float64
	Tokens  uint64
}

func forwardStream(input io.Reader, output io.Writer, flush func(), start time.Time) (streamResult, error) {
	var out streamResult
	reader := &io.LimitedReader{R: input, N: (32 << 20) + 1}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	usageSeen, done := false, false
	for scanner.Scan() {
		line := scanner.Text()
		if _, err := io.WriteString(output, line+"\n"); err != nil {
			return out, err
		}
		flush()
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "[DONE]" {
			done = true
			break
		}
		var chunk struct {
			Error json.RawMessage `json:"error"`
			Usage *struct {
				CompletionTokens *uint64 `json:"completion_tokens"`
			} `json:"usage"`
			Choices []struct {
				Text  string `json:"text"`
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			return out, err
		}
		if len(chunk.Error) > 0 && string(chunk.Error) != "null" {
			return out, fmt.Errorf("upstream inference stream error")
		}
		if chunk.Usage != nil {
			if chunk.Usage.CompletionTokens == nil {
				return out, fmt.Errorf("stream usage lacks output token count")
			}
			out.Tokens, usageSeen = *chunk.Usage.CompletionTokens, true
		}
		if len(chunk.Choices) > 0 && (chunk.Choices[0].Text != "" || chunk.Choices[0].Delta.Content != "") &&
			out.TTFT == nil {
			value := time.Since(start).Seconds() * 1000
			out.TTFT = &value
		}
	}
	if err := scanner.Err(); err != nil {
		return out, err
	}
	if !done || !usageSeen || out.TTFT == nil || out.Tokens == 0 || reader.N <= 0 {
		return out, fmt.Errorf("incomplete stream or missing streaming usage")
	}
	if out.Tokens > 1 {
		value := (time.Since(start).Seconds()*1000 - *out.TTFT) / float64(out.Tokens-1)
		out.TPOT = &value
	}
	out.Success = true
	return out, nil
}
