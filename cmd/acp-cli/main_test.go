package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"go/parser"
	"go/token"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
)

func TestCLIVersion(t *testing.T) {
	previous := releaseVersion
	t.Cleanup(func() { releaseVersion = previous })
	releaseVersion = "v0.2.2"

	var out, stderr bytes.Buffer
	code := runCLI(t.Context(), []string{"--version"}, acp.NewRegistry(), &out, &stderr)
	if code != 0 || out.String() != "v0.2.2\n" || stderr.Len() != 0 {
		t.Fatalf("--version returned exit %d, stdout %q, stderr %q", code, out.String(), stderr.String())
	}
}

func TestCLIVersionFromBuildInfo(t *testing.T) {
	info := &debug.BuildInfo{Main: debug.Module{Version: "v0.2.2", Sum: "h1:fixture"}}
	if got := cliVersion("", info); got != "v0.2.2" {
		t.Errorf("tagged module version = %q, want v0.2.2", got)
	}
	if got := cliVersion("v0.3.0", info); got != "v0.3.0" {
		t.Errorf("stamped release version = %q, want v0.3.0", got)
	}
	info.Main = debug.Module{Version: "v0.2.1+dirty"}
	if got := cliVersion("", info); got != "dev" {
		t.Errorf("unversioned local build = %q, want dev", got)
	}
	if got := cliVersion("", nil); got != "dev" {
		t.Errorf("missing build information = %q, want dev", got)
	}
}

func TestCLIAdaptersAndDoctorJSON(t *testing.T) {
	reg := adapters.DefaultRegistry()

	t.Run("adapters_json", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"adapters", "--json"}, reg, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit code = %d, stderr=%s", code, errBuf.String())
		}
		var infos []acp.AdapterInfo
		if err := json.Unmarshal(out.Bytes(), &infos); err != nil {
			t.Fatalf("invalid JSON from adapters --json: %v\n%s", err, out.String())
		}
		if len(infos) != 24 {
			t.Fatalf("expected 24 adapters, got %d", len(infos))
		}
	})

	t.Run("doctor_json", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"doctor", "--json"}, reg, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit code = %d, stderr=%s", code, errBuf.String())
		}
		var statuses []acp.HealthStatus
		if err := json.Unmarshal(out.Bytes(), &statuses); err != nil {
			t.Fatalf("invalid JSON from doctor --json: %v\n%s", err, out.String())
		}
		if len(statuses) != 24 {
			t.Fatalf("expected 24 health statuses, got %d", len(statuses))
		}
	})

	t.Run("doctor_available_only", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"doctor", "--available-only", "--json"}, reg, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit code = %d, stderr=%s", code, errBuf.String())
		}
		var statuses []acp.HealthStatus
		if err := json.Unmarshal(out.Bytes(), &statuses); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if len(statuses) == 0 {
			t.Fatalf("expected at least mock adapter to be available")
		}
		for _, st := range statuses {
			if !st.Available {
				t.Errorf("unavailable adapter %q leaked into --available-only", st.Adapter)
			}
		}
	})

	t.Run("models_mock_json", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"models", "--adapter", "mock", "--json"}, reg, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit code = %d, stderr=%s", code, errBuf.String())
		}
		var models []acp.ModelInfo
		if err := json.Unmarshal(out.Bytes(), &models); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if len(models) != 2 {
			t.Fatalf("expected 2 mock models, got %d", len(models))
		}
	})

	t.Run("compare_mock_and_missing", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"compare", "--adapters", "mock,missing", "--json", "halo"}, reg, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit code = %d, stderr=%s", code, errBuf.String())
		}
		var items []compareItem
		if err := json.Unmarshal(out.Bytes(), &items); err != nil {
			t.Fatalf("invalid JSON: %v\n%s", err, out.String())
		}
		if len(items) != 2 || !items[0].OK || items[1].OK {
			t.Fatalf("unexpected compare results: %+v", items)
		}
	})
}

func TestCLIRunAndInspectMock(t *testing.T) {
	reg := adapters.DefaultRegistry()

	t.Run("run_mock_ndjson", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"run", "--adapter", "mock", "--json", "halo"}, reg, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit code = %d, stderr=%s", code, errBuf.String())
		}
		scanner := bufio.NewScanner(&out)
		var count int
		var sawCompleted bool
		for scanner.Scan() {
			var ev acp.Event
			if err := json.Unmarshal(scanner.Bytes(), &ev); err != nil {
				t.Fatalf("invalid NDJSON line: %v (%s)", err, scanner.Text())
			}
			count++
			if ev.Type == acp.EventSessionCompleted {
				sawCompleted = true
			}
		}
		if count == 0 || !sawCompleted {
			t.Fatalf("expected events ending with session.completed, count=%d", count)
		}
	})

	t.Run("run_mock_yolo_skips_approval", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"run", "--adapter", "mock", "--yolo", "--json", "tool"}, reg, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit code = %d, stderr=%s", code, errBuf.String())
		}
		if strings.Contains(out.String(), string(acp.EventToolApprovalRequired)) {
			t.Fatalf("expected --yolo to skip tool.approval_required, got: %s", out.String())
		}
	})

	t.Run("run_mock_timeout", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"run", "--adapter", "mock", "--timeout", "40ms", "--json", "slow"}, reg, &out, &errBuf)
		if code == 0 {
			t.Fatalf("expected non-zero exit code on timeout")
		}
		if !strings.Contains(out.String(), string(acp.CodeTimeout)) {
			t.Fatalf("expected timeout error code in JSON output, got: %s", out.String())
		}
	})

	t.Run("run_unknown_adapter", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"run", "--adapter", "unknown", "hi"}, reg, &out, &errBuf)
		if code == 0 {
			t.Fatalf("expected non-zero exit code for unknown adapter")
		}
		if !strings.Contains(errBuf.String(), string(acp.CodeAdapterUnavailable)) {
			t.Fatalf("expected adapter_unavailable on stderr, got: %s", errBuf.String())
		}
	})

	t.Run("inspect_mock_valid_ndjson", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"inspect", "--adapter", "mock", "halo"}, reg, &out, &errBuf)
		if code != 0 {
			t.Fatalf("exit code = %d, stderr=%s", code, errBuf.String())
		}
		scanner := bufio.NewScanner(&out)
		var sawReq, sawEv, sawSummary bool
		for scanner.Scan() {
			var m map[string]any
			if err := json.Unmarshal(scanner.Bytes(), &m); err != nil {
				t.Fatalf("invalid inspect NDJSON line: %v", err)
			}
			switch m["direction"] {
			case "request":
				sawReq = true
			case "event":
				sawEv = true
			case "summary":
				sawSummary = true
			}
		}
		if !sawReq || !sawEv || !sawSummary {
			t.Fatalf("inspect missing sections: req=%v ev=%v summary=%v", sawReq, sawEv, sawSummary)
		}
	})
}

func TestNoDirectExecImportInCLI(t *testing.T) {
	matches, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, file := range matches {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(fset, file, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, imp := range parsed.Imports {
			if strings.Trim(imp.Path.Value, `"`) == "os/exec" {
				t.Errorf("%s must not import os/exec directly (ACP-CLI-003)", file)
			}
		}
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type serveTrackAdapter struct {
	acp.Adapter
	closed chan string
}

func (a *serveTrackAdapter) CloseSession(ctx context.Context, id string) error {
	err := a.Adapter.CloseSession(ctx, id)
	select {
	case a.closed <- id:
	default:
	}
	return err
}

func startTestServe(t *testing.T, reg *acp.Registry, args ...string) (baseURL string, client *http.Client, stop func() (int, string, string)) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	client = &http.Client{Transport: &http.Transport{}}

	pr, pw := io.Pipe()
	var stdoutBuf, stderrBuf syncBuffer
	urlCh := make(chan string, 1)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		scanner := bufio.NewScanner(pr)
		sentURL := false
		for scanner.Scan() {
			line := scanner.Text()
			_, _ = stdoutBuf.Write([]byte(line + "\n"))
			if !sentURL {
				if _, addr, ok := strings.Cut(line, "listening on "); ok {
					sentURL = true
					urlCh <- strings.TrimSpace(addr)
				}
			}
		}
	}()

	exitCh := make(chan int, 1)
	fullArgs := append([]string{"serve", "--addr", "127.0.0.1:0"}, args...)
	go func() {
		code := runCLI(ctx, fullArgs, reg, pw, &stderrBuf)
		_ = pw.Close()
		exitCh <- code
	}()

	select {
	case url := <-urlCh:
		return url, client, func() (int, string, string) {
			client.CloseIdleConnections()
			cancel()
			var code int
			select {
			case code = <-exitCh:
			case <-time.After(3 * time.Second):
				t.Fatal("cmdServe did not exit cleanly after context cancel")
			}
			<-readDone
			return code, stdoutBuf.String(), stderrBuf.String()
		}
	case code := <-exitCh:
		client.CloseIdleConnections()
		cancel()
		<-readDone
		t.Fatalf("cmdServe exited prematurely with code %d: stdout=%q stderr=%q", code, stdoutBuf.String(), stderrBuf.String())
		return "", nil, nil
	case <-time.After(3 * time.Second):
		client.CloseIdleConnections()
		cancel()
		t.Fatal("timed out waiting for cmdServe to start listening")
		return "", nil, nil
	}
}

func TestCLIServeHardening(t *testing.T) {
	t.Run("defaults_no_cors_and_clean_shutdown", func(t *testing.T) {
		t.Setenv("ACP_SERVE_TOKEN", "")
		closedCh := make(chan string, 1)
		reg := acp.NewRegistry()
		reg.MustRegister(&serveTrackAdapter{
			Adapter: adapters.NewMockAdapter(1 * time.Millisecond),
			closed:  closedCh,
		})

		baseURL, client, stop := startTestServe(t, reg)

		resp, err := client.Get(baseURL + "/health")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /health = %d, want 200", resp.StatusCode)
		}
		if got := resp.Header.Get("Access-Control-Allow-Origin"); got != "" {
			t.Fatalf("default ACAO = %q, want empty", got)
		}

		optReq, _ := http.NewRequest(http.MethodOptions, baseURL+"/v1/sessions", nil)
		optResp, err := client.Do(optReq)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, optResp.Body)
		optResp.Body.Close()
		if optResp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("OPTIONS /v1/sessions = %d, want 405", optResp.StatusCode)
		}

		createResp, err := client.Post(baseURL+"/v1/sessions", "application/json", strings.NewReader(`{"adapter":"mock"}`))
		if err != nil {
			t.Fatal(err)
		}
		var sess acp.Session
		if err := json.NewDecoder(createResp.Body).Decode(&sess); err != nil {
			createResp.Body.Close()
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, createResp.Body)
		createResp.Body.Close()
		if createResp.StatusCode != http.StatusCreated {
			t.Fatalf("POST /v1/sessions = %d, want 201", createResp.StatusCode)
		}

		code, _, stderr := stop()
		if code != 0 {
			t.Fatalf("shutdown exit code = %d, stderr=%s", code, stderr)
		}
		select {
		case closedID := <-closedCh:
			if closedID != sess.ID {
				t.Fatalf("closed session = %q, want %q", closedID, sess.ID)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("active session was not closed during serve shutdown")
		}
	})

	t.Run("auth_token_from_env_and_never_logged", func(t *testing.T) {
		const envToken = "env-secret-token-xyz"
		t.Setenv("ACP_SERVE_TOKEN", envToken)

		reg := acp.NewRegistry()
		reg.MustRegister(adapters.NewMockAdapter(1 * time.Millisecond))

		baseURL, client, stop := startTestServe(t, reg, "--access-log")
		if _, exists := os.LookupEnv("ACP_SERVE_TOKEN"); exists {
			t.Error("serve left ACP_SERVE_TOKEN in the environment inherited by subprocesses")
		}

		// /health remains unauthenticated.
		healthResp, err := client.Get(baseURL + "/health")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, healthResp.Body)
		healthResp.Body.Close()
		if healthResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /health = %d, want 200", healthResp.StatusCode)
		}

		// /v1/adapters requires Bearer token.
		unauthResp, err := client.Get(baseURL + "/v1/adapters")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, unauthResp.Body)
		unauthResp.Body.Close()
		if unauthResp.StatusCode != http.StatusUnauthorized || unauthResp.Header.Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("unauth GET /v1/adapters = %d (WWW-Authenticate=%q), want 401 Bearer", unauthResp.StatusCode, unauthResp.Header.Get("WWW-Authenticate"))
		}

		req, _ := http.NewRequest(http.MethodGet, baseURL+"/v1/adapters", nil)
		req.Header.Set("Authorization", "Bearer "+envToken)
		authResp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, authResp.Body)
		authResp.Body.Close()
		if authResp.StatusCode != http.StatusOK {
			t.Fatalf("authed GET /v1/adapters = %d, want 200", authResp.StatusCode)
		}

		code, stdout, stderr := stop()
		if code != 0 {
			t.Fatalf("exit code = %d, stderr=%s", code, stderr)
		}
		if strings.Contains(stdout, envToken) || strings.Contains(stderr, envToken) {
			t.Fatalf("auth token leaked in output: stdout=%q stderr=%q", stdout, stderr)
		}
	})

	t.Run("auth_token_flag_overrides_env_and_explicit_cors", func(t *testing.T) {
		const envToken = "env-secret-old"
		const flagToken = "flag-secret-new"
		t.Setenv("ACP_SERVE_TOKEN", envToken)

		reg := acp.NewRegistry()
		reg.MustRegister(adapters.NewMockAdapter(1 * time.Millisecond))

		baseURL, client, stop := startTestServe(t, reg, "--auth-token", flagToken, "--allow-origin", "https://ui.local")
		if _, exists := os.LookupEnv("ACP_SERVE_TOKEN"); exists {
			t.Error("serve left the overridden ACP_SERVE_TOKEN in the process environment")
		}

		// Env token is rejected because --auth-token takes precedence.
		reqOld, _ := http.NewRequest(http.MethodGet, baseURL+"/v1/adapters", nil)
		reqOld.Header.Set("Authorization", "Bearer "+envToken)
		respOld, err := client.Do(reqOld)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, respOld.Body)
		respOld.Body.Close()
		if respOld.StatusCode != http.StatusUnauthorized {
			t.Fatalf("env token should be rejected when flag set, got %d", respOld.StatusCode)
		}

		// Flag token succeeds with explicit CORS headers.
		reqNew, _ := http.NewRequest(http.MethodGet, baseURL+"/v1/adapters", nil)
		reqNew.Header.Set("Authorization", "Bearer "+flagToken)
		respNew, err := client.Do(reqNew)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, respNew.Body)
		respNew.Body.Close()
		if respNew.StatusCode != http.StatusOK {
			t.Fatalf("flag token GET /v1/adapters = %d, want 200", respNew.StatusCode)
		}
		if got := respNew.Header.Get("Access-Control-Allow-Origin"); got != "https://ui.local" {
			t.Fatalf("ACAO = %q, want https://ui.local", got)
		}
		if got := respNew.Header.Get("Vary"); !strings.Contains(got, "Origin") {
			t.Fatalf("Vary = %q, want Origin", got)
		}

		code, stdout, stderr := stop()
		if code != 0 {
			t.Fatalf("exit code = %d, stderr=%s", code, stderr)
		}
		for _, secret := range []string{envToken, flagToken} {
			if strings.Contains(stdout, secret) || strings.Contains(stderr, secret) {
				t.Fatalf("secret %q leaked in output", secret)
			}
		}
	})

	t.Run("help_does_not_leak_env_token", func(t *testing.T) {
		const secret = "help-env-secret-token"
		t.Setenv("ACP_SERVE_TOKEN", secret)
		var out, errBuf bytes.Buffer
		_ = runCLI(context.Background(), []string{"serve", "--help"}, acp.NewRegistry(), &out, &errBuf)
		if strings.Contains(out.String(), secret) || strings.Contains(errBuf.String(), secret) {
			t.Fatalf("ACP_SERVE_TOKEN leaked into serve --help output")
		}
	})

	t.Run("whitespace_auth_token_returns_exit_2", func(t *testing.T) {
		t.Setenv("ACP_SERVE_TOKEN", "env-token-ignored")
		for _, val := range []string{"   ", "\t\n", ""} {
			var out, errBuf bytes.Buffer
			code := runCLI(context.Background(), []string{"serve", "--addr", "127.0.0.1:0", "--auth-token", val}, acp.NewRegistry(), &out, &errBuf)
			if code != 2 {
				t.Fatalf("--auth-token %q exit code = %d, want 2 (stderr=%q)", val, code, errBuf.String())
			}
			if out.Len() != 0 {
				t.Fatalf("unexpected stdout on invalid --auth-token %q: %q", val, out.String())
			}
			if !strings.Contains(errBuf.String(), "--auth-token") {
				t.Fatalf("expected --auth-token error on stderr, got %q", errBuf.String())
			}
		}
	})

	t.Run("usage_mentions_env_token_and_ps", func(t *testing.T) {
		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"--help"}, acp.NewRegistry(), &out, &errBuf)
		if code != 0 {
			t.Fatalf("--help exit code = %d", code)
		}
		if !strings.Contains(out.String(), "ACP_SERVE_TOKEN") || !strings.Contains(out.String(), "ps") {
			t.Fatalf("usage missing ACP_SERVE_TOKEN / ps guidance:\n%s", out.String())
		}
	})

	t.Run("listen_error_prints_no_banner", func(t *testing.T) {
		busy, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer busy.Close()

		var out, errBuf bytes.Buffer
		code := runCLI(context.Background(), []string{"serve", "--addr", busy.Addr().String()}, acp.NewRegistry(), &out, &errBuf)
		if code != 1 {
			t.Fatalf("exit code = %d, want 1", code)
		}
		if out.Len() != 0 {
			t.Fatalf("unexpected stdout on listen failure: %q", out.String())
		}
		if !strings.Contains(errBuf.String(), "serve error:") {
			t.Fatalf("expected serve error on stderr, got %q", errBuf.String())
		}
	})
}
