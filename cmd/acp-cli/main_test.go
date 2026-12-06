package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Omniflow-id/Omniflow-ACP/pkg/acp"
	"github.com/Omniflow-id/Omniflow-ACP/pkg/adapters"
)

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
		if len(infos) != 21 {
			t.Fatalf("expected 21 adapters, got %d", len(infos))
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
		if len(statuses) != 21 {
			t.Fatalf("expected 21 health statuses, got %d", len(statuses))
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
