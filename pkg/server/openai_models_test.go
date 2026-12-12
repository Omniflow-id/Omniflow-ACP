package server_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/server"
)

type modelListAdapter struct {
	acp.Adapter
	name         string
	capabilities acp.Capabilities
	unavailable  bool
	probes       *atomic.Int32
}

func (a modelListAdapter) Name() string                   { return a.name }
func (a modelListAdapter) Capabilities() acp.Capabilities { return a.capabilities }
func (a modelListAdapter) Doctor(context.Context) acp.HealthStatus {
	if a.probes != nil {
		a.probes.Add(1)
	}
	return acp.HealthStatus{Adapter: a.name, Available: !a.unavailable}
}

func TestOpenAIModelsWithOptionalDetails(t *testing.T) {
	registry := acp.NewRegistry()
	// Only registry and Doctor methods are implemented, so listing cannot start an agent.
	registry.MustRegister(modelListAdapter{
		name: "cli-agent", capabilities: acp.Capabilities{Transport: acp.TransportCLI},
	})
	registry.MustRegister(modelListAdapter{
		name: "chat-agent",
		capabilities: acp.Capabilities{
			Transport: acp.TransportACPStdio, SupportsStreaming: true, SupportsChatOnly: true,
		},
	})
	registry.MustRegister(modelListAdapter{name: "missing-agent", unavailable: true})
	options, err := server.WithOpenAIChatModes(registry, "temporary", []string{"chat-agent=chat"})
	if err != nil {
		t.Fatal(err)
	}
	gateway := server.New(registry, options)

	for _, tc := range []struct {
		name, query, want string
	}{
		{"standard", "", `{"object":"list","data":[
			{"id":"chat-agent","object":"model","created":0,"owned_by":"omniflow-acp"},
			{"id":"cli-agent","object":"model","created":0,"owned_by":"omniflow-acp"}
		]}`},
		{"detailed", "?details=true", `{"object":"list","data":[
			{"id":"chat-agent","object":"model","created":0,"owned_by":"omniflow-acp",
			 "omniflow":{"transport":"acp-stdio","mode":"chat","supported_modes":["agent","temporary","chat"],"streaming":true}},
			{"id":"cli-agent","object":"model","created":0,"owned_by":"omniflow-acp",
			 "omniflow":{"transport":"cli","mode":"temporary","supported_modes":["agent","temporary"],"streaming":false}}
		]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			gateway.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/models"+tc.query, nil))
			var got, want any
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(tc.want), &want); err != nil {
				t.Fatal(err)
			}
			if w.Code != http.StatusOK || !reflect.DeepEqual(got, want) {
				t.Fatalf("unexpected model list: %d %s", w.Code, w.Body)
			}
		})
	}
}

// Probing spawns a process per CLI agent, so repeated listings reuse one probe.
func TestOpenAIModelsReuseAvailabilityProbe(t *testing.T) {
	var probes atomic.Int32
	registry := acp.NewRegistry()
	registry.MustRegister(modelListAdapter{name: "cli-agent", probes: &probes})
	gateway := server.New(registry)
	for range 3 {
		w := httptest.NewRecorder()
		gateway.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET /v1/models = %d: %s", w.Code, w.Body)
		}
	}
	if got := probes.Load(); got != 1 {
		t.Fatalf("availability probes = %d, want 1", got)
	}
}
