package ledger

import (
	"math"
	"math/bits"

	"github.com/fluxgate/fluxgate/internal/adapter"
)

type Price struct {
	PromptMicrosPer1K     int64 `yaml:"prompt_micros_per_1k"`
	CompletionMicrosPer1K int64 `yaml:"completion_micros_per_1k"`
}

type Pricing struct {
	Default          Price            `yaml:"default"`
	Models           map[string]Price `yaml:"models"`
	DefaultMaxTokens int64            `yaml:"default_max_tokens"`
}

func (p Pricing) Validate() error {
	valid := func(x Price) bool { return x.PromptMicrosPer1K >= 0 && x.CompletionMicrosPer1K >= 0 }
	if !valid(p.Default) || p.DefaultMaxTokens <= 0 || p.DefaultMaxTokens > 1e10 {
		return ErrInvalid
	}
	for name, x := range p.Models {
		if name == "" || !valid(x) {
			return ErrInvalid
		}
	}
	return nil
}

// Cost rounds once per request, upwards to a whole micro. Use a wide
// intermediate so even a malicious token count cannot wrap a debit negative.
func (p Pricing) Cost(model string, prompt, completion int64) int64 {
	price, ok := p.Models[model]
	if !ok {
		price = p.Default
	}
	a, b := bits.Mul64(uint64(max(0, prompt)), uint64(price.PromptMicrosPer1K))
	c, d := bits.Mul64(uint64(max(0, completion)), uint64(price.CompletionMicrosPer1K))
	lo, carry := bits.Add64(b, d, 0)
	hi := a + c + carry
	if hi >= 1000 {
		return math.MaxInt64
	}
	q, r := bits.Div64(hi, lo, 1000)
	if q >= math.MaxInt64 {
		return math.MaxInt64
	}
	if r > 0 {
		q++
	}
	return int64(q)
}

func (p Pricing) Estimate(req *adapter.ChatRequest) (tokens, micros int64, err error) {
	completion := p.DefaultMaxTokens
	if req.MaxTokens != nil {
		completion = int64(*req.MaxTokens)
	}
	if completion <= 0 || completion > 1e10 {
		return 0, 0, ErrInvalid
	}
	prompt := EstimatePromptTokens(req)
	return prompt + completion, p.Cost(req.Model, prompt, completion), nil
}

func EstimatePromptTokens(req *adapter.ChatRequest) int64 {
	var prompt int64
	for _, msg := range req.Messages {
		// One token per four JSON bytes, plus one framing token per message.
		prompt += 1 + int64((len(msg.Role)+len(msg.Content)+len(msg.Extra)+3)/4)
	}
	return prompt
}

// Use subtraction before division to avoid overflow at MaxInt64.
func EstimateCompletionTokens(outputBytes int64) int64 {
	if outputBytes <= 0 {
		return 0
	}
	return 1 + (outputBytes-1)/4
}
