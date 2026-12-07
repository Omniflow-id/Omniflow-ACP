package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/server"
)

func TestCommandCodeChatOnlyWire(t *testing.T) {
	if os.Getenv("ACP_LIVE") != "1" {
		t.Skip("set ACP_LIVE=1 to check the installed Command Code against a local upstream")
	}
	if _, err := exec.LookPath("cmd"); err != nil {
		t.Skip("Command Code is unavailable")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	if err := os.Mkdir(filepath.Join(home, ".commandcode"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".commandcode", "AGENTS.md"), []byte("fixture private user context"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, disableMod := range []bool{false, true} {
		name := "chat payload"
		if disableMod {
			name = "missing mod fails before upstream"
		}
		t.Run(name, func(t *testing.T) {
			captured := make(chan []byte, 8)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/generate" {
					http.NotFound(w, r)
					return
				}
				var body json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				captured <- body
				http.Error(w, "fixture stops before inference", http.StatusBadRequest)
			}))
			defer upstream.Close()
			t.Setenv("COMMANDCODE_SANDBOX", "true")
			t.Setenv("COMMANDCODE_API_URL", upstream.URL)
			t.Setenv("COMMAND_CODE_API_KEY", "fixture-key")

			reg := acp.NewRegistry()
			if disableMod {
				reg.MustRegister(adapters.NewCommandCodeACPAdapter(adapters.WithACPArgs("--safe-mode", "acp")))
			} else {
				reg.MustRegister(adapters.NewCommandCodeACPAdapter())
			}
			modes, err := server.WithOpenAIChatModes(reg, "chat", nil)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			body := `{"model":"commandcode-acp","messages":[{"role":"system","content":"fixture system"},{"role":"user","content":"first"},{"role":"assistant","content":"prior"},{"role":"user","content":"/model"}]}`
			req := httptest.NewRequest(http.MethodPost, openAIChatPath, strings.NewReader(body)).WithContext(ctx)
			w := httptest.NewRecorder()
			server.New(reg, modes).ServeHTTP(w, req)
			if w.Code != http.StatusBadGateway {
				t.Fatalf("expected upstream or setup failure, got %d: %s", w.Code, w.Body)
			}
			if disableMod {
				if len(captured) != 0 || !strings.Contains(w.Body.String(), "unsupported_capability") {
					t.Fatalf("gateway did not fail closed when the mod was disabled: %s", w.Body)
				}
				return
			}
			select {
			case raw := <-captured:
				assertCommandCodeChatPayload(t, raw)
			default:
				t.Fatalf("no model request captured: %s", w.Body)
			}
		})
	}
}

func assertCommandCodeChatPayload(t *testing.T, raw []byte) {
	t.Helper()
	var body struct {
		Memory any
		Taste  any
		Skills any
		Config struct {
			WorkingDir string
			IsGitRepo  bool
		}
		Params struct {
			System   string
			Tools    []json.RawMessage
			Messages []struct {
				Role    string
				Content []struct{ Text string }
			}
		}
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	if body.Memory != nil || body.Taste != nil || body.Skills != nil || body.Config.IsGitRepo ||
		!strings.HasPrefix(filepath.Base(body.Config.WorkingDir), "acp-chat-") ||
		body.Params.System != "fixture system" || len(body.Params.Tools) != 0 ||
		bytes.Contains(raw, []byte("fixture private user context")) {
		t.Fatal("model request contained agent context, tools, or the wrong system prompt")
	}

	var got []acp.ChatMessage
	for _, message := range body.Params.Messages {
		if len(message.Content) != 1 {
			t.Fatalf("unexpected message content: %+v", message.Content)
		}
		got = append(got, acp.ChatMessage{Role: message.Role, Content: message.Content[0].Text})
	}
	want := []acp.ChatMessage{{Role: "user", Content: "first"}, {Role: "assistant", Content: "prior"}, {Role: "user", Content: "/model"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected model messages: %+v", got)
	}
	if _, err := os.Stat(body.Config.WorkingDir); !os.IsNotExist(err) {
		t.Fatalf("workspace survived request: %v", err)
	}
}
