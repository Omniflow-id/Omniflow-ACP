package acp

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// FallbackResult captures the outcome of running a prompt through FallbackRouter.
type FallbackResult struct {
	AdapterName string
	SessionID   string
	Text        string
	Events      []Event
	Usage       *Usage
	Attempts    []FallbackAttempt
}

// FallbackAttempt records one adapter attempt made by FallbackRouter.
type FallbackAttempt struct {
	AdapterName string `json:"adapter"`
	Error       *Error `json:"error,omitempty"`
}

// FallbackRouter tries a prioritized list of adapters from a Registry until one
// succeeds, falling back automatically on retriable failures (unavailable,
// auth failure, timeout, or runtime errors).
type FallbackRouter struct {
	registry       *Registry
	order          []string
	shouldFallback func(err error) bool
}

// NewFallbackRouter creates a router over reg trying adapterNames in order.
func NewFallbackRouter(reg *Registry, adapterNames ...string) *FallbackRouter {
	return &FallbackRouter{
		registry:       reg,
		order:          append([]string(nil), adapterNames...),
		shouldFallback: defaultShouldFallback,
	}
}

// WithFallbackPredicate overrides when the router advances to the next adapter.
func (r *FallbackRouter) WithFallbackPredicate(fn func(err error) bool) *FallbackRouter {
	if fn != nil {
		r.shouldFallback = fn
	}
	return r
}

func defaultShouldFallback(err error) bool {
	if err == nil {
		return false
	}
	// Do not mask caller-side invalid requests.
	if errors.Is(err, ErrInvalidRequest) {
		return false
	}
	return true
}

// Execute tries each configured adapter in order, returning the first successful
// completion along with the full attempt trail.
func (r *FallbackRouter) Execute(ctx context.Context, opts SessionOptions, req Request) (*FallbackResult, error) {
	if r.registry == nil || len(r.order) == 0 {
		return nil, NewError(CodeInvalidRequest, "fallback router requires a registry and at least one adapter", ErrInvalidRequest)
	}

	var attempts []FallbackAttempt
	var lastErr error

	for _, name := range r.order {
		if ctx.Err() != nil {
			return nil, NewError(CodeTimeout, "fallback router context canceled", ErrTimeout)
		}

		ad, err := r.registry.Get(name)
		if err != nil {
			lastErr = err
			attempts = append(attempts, FallbackAttempt{AdapterName: name, Error: ErrorFromErr(err)})
			if !r.shouldFallback(err) {
				return nil, err
			}
			continue
		}

		attemptOpts := opts
		attemptOpts.Ephemeral = true
		sess, err := ad.InitSession(ctx, attemptOpts)
		if err != nil {
			lastErr = err
			attempts = append(attempts, FallbackAttempt{AdapterName: name, Error: ErrorFromErr(err)})
			if !r.shouldFallback(err) {
				return nil, err
			}
			continue
		}

		ch, err := ad.SendPrompt(ctx, sess, req)
		if err != nil {
			_ = ad.CloseSession(context.Background(), sess.ID)
			lastErr = err
			attempts = append(attempts, FallbackAttempt{AdapterName: name, Error: ErrorFromErr(err)})
			if !r.shouldFallback(err) {
				return nil, err
			}
			continue
		}

		var (
			events    []Event
			textBuf   strings.Builder
			usage     *Usage
			streamErr error
		)
		for ev := range ch {
			events = append(events, ev)
			switch ev.Type {
			case EventMessageDelta:
				textBuf.WriteString(ev.Text)
			case EventSessionCompleted:
				if ev.Usage != nil {
					usage = ev.Usage
				}
			case EventError:
				if ev.Error != nil {
					streamErr = ev.Error
				} else {
					streamErr = NewError(CodeInternal, "adapter emitted error event", nil)
				}
			}
		}
		_ = ad.CloseSession(context.Background(), sess.ID)

		if streamErr != nil {
			lastErr = streamErr
			attempts = append(attempts, FallbackAttempt{AdapterName: name, Error: ErrorFromErr(streamErr)})
			if !r.shouldFallback(streamErr) {
				return nil, streamErr
			}
			continue
		}

		attempts = append(attempts, FallbackAttempt{AdapterName: name})
		return &FallbackResult{
			AdapterName: ad.Name(),
			SessionID:   sess.ID,
			Text:        textBuf.String(),
			Events:      events,
			Usage:       usage,
			Attempts:    attempts,
		}, nil
	}

	if lastErr == nil {
		lastErr = NewError(CodeAdapterUnavailable, "no adapters succeeded", ErrAdapterUnavailable)
	}
	return nil, fmt.Errorf("all %d adapters failed (last error: %w)", len(r.order), lastErr)
}
