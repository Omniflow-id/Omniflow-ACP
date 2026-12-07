package server_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/server"
)

type modelListAdapter struct {
	acp.Adapter
	name         string
	capabilities acp.Capabilities
}

func (a modelListAdapter) Name() string                   { return a.name }
func (a modelListAdapter) Capabilities() acp.Capabilities { return a.capabilities }

func TestOpenAIModelsWithOptionalDetails(t *testing.T) {
	registry := acp.NewRegistry()
	// Only registry methods are implemented, so listing cannot start or probe an agent.
	registry.MustRegister(modelListAdapter{
		name: "cli-agent", capabilities: acp.Capabilities{Transport: acp.TransportCLI},
	})
	registry.MustRegister(modelListAdapter{
		name: "chat-agent",
		capabilities: acp.Capabilities{
			Transport: acp.TransportACPStdio, SupportsStreaming: true, SupportsChatOnly: true,
		},
	})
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
