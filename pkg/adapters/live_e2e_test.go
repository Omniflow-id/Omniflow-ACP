package adapters_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
)

// livePrompt is a short, read-only prompt used to probe a real local agent.
const livePrompt = "Reply with exactly one word: PONG"

// liveExcluded lists adapter names that are not meaningful for a live smoke
// test: the in-memory mock and BYOK HTTP adapters that need paid API keys.
var liveExcluded = map[string]bool{
	"mock":             true,
	"openai-compat":    true,
	"anthropic-compat": true,
}

// TestLiveAdaptersSmoke is an opt-in live smoke test. It is skipped unless
// ACP_LIVE=1 so that the default `go test ./...` run stays fully offline and
// never calls a paid API.
//
// Usage:
//
//	ACP_LIVE=1 go test -v ./pkg/adapters -run TestLiveAdaptersSmoke
//	ACP_LIVE=1 ACP_LIVE_ADAPTERS=agy-acp,opencode-acp go test -v ./pkg/adapters -run TestLiveAdaptersSmoke
func TestLiveAdaptersSmoke(t *testing.T) {
	if os.Getenv("ACP_LIVE") != "1" {
		t.Skip("set ACP_LIVE=1 to run live adapter smoke tests")
	}

	reg := adapters.DefaultRegistry()

	names := selectLiveAdapters(t, reg)
	if len(names) == 0 {
		t.Skip("no live adapters available on this machine")
	}

	const liveTimeout = 45 * time.Second
	for _, name := range names {
		name := name
		t.Run(name, func(t *testing.T) {
			ad, err := reg.Get(name)
			if err != nil {
				t.Fatalf("Get(%q): %v", name, err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), liveTimeout)
			defer cancel()

			sess, err := ad.InitSession(ctx, acp.SessionOptions{WorkDir: "."})
			if err != nil {
				t.Fatalf("InitSession: %v", err)
			}
			defer func() { _ = ad.CloseSession(context.Background(), sess.ID) }()

			ch, err := ad.SendPrompt(ctx, sess, acp.Request{Prompt: livePrompt})
			if err != nil {
				t.Fatalf("SendPrompt: %v", err)
			}

			var (
				deltas    int
				completed int
				streamErr *acp.Error
			)
			for ev := range ch {
				switch ev.Type {
				case acp.EventMessageDelta:
					if strings.TrimSpace(ev.Text) != "" {
						deltas++
					}
				case acp.EventSessionCompleted:
					completed++
				case acp.EventError:
					streamErr = ev.Error
				}
			}

			if streamErr != nil {
				t.Fatalf("stream error [%s]: %s", streamErr.Code, streamErr.Message)
			}
			if deltas < 1 {
				t.Fatalf("expected at least 1 non-empty message.delta, got %d", deltas)
			}
			if completed != 1 {
				t.Fatalf("expected exactly 1 session.completed, got %d", completed)
			}
		})
	}
}

// selectLiveAdapters resolves the list of adapters to smoke-test. When
// ACP_LIVE_ADAPTERS is set it is honored verbatim (trimmed, de-duplicated);
// otherwise every available adapter except the excluded set is used.
func selectLiveAdapters(t *testing.T, reg *acp.Registry) []string {
	t.Helper()

	if raw := strings.TrimSpace(os.Getenv("ACP_LIVE_ADAPTERS")); raw != "" {
		var names []string
		seen := make(map[string]bool)
		for _, part := range strings.Split(raw, ",") {
			name := strings.TrimSpace(part)
			if name == "" || seen[name] {
				continue
			}
			seen[name] = true
			names = append(names, name)
		}
		return names
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var available []string
	for _, info := range reg.List() {
		if liveExcluded[info.Name] {
			continue
		}
		ad, err := reg.Get(info.Name)
		if err != nil {
			continue
		}
		if ad.Doctor(ctx).Available {
			available = append(available, info.Name)
		}
	}
	return available
}
