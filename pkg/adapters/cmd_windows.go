//go:build windows

package adapters

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

var (
	npmShimEntry     = regexp.MustCompile(`(?i)"%dp0%\\(node_modules\\[^"\r\n]+)"\s+%\*`)
	cursorVerPattern = regexp.MustCompile(`^\d{4}\.\d{1,2}\.\d{1,2}(-\d{2}-\d{2}-\d{2})?-[a-f0-9]+$`)
)

// resolvePlatformCommand unwraps npm .cmd and Cursor PowerShell shims on Windows
// so subprocesses run directly under node.exe with literal stdio streams.
func resolvePlatformCommand(bin string, args []string) (string, []string) {
	if !strings.EqualFold(filepath.Ext(bin), ".cmd") {
		return bin, args
	}
	if prog, prefix, ok := resolveNPMShim(bin); ok {
		return prog, append(prefix, args...)
	}
	if prog, prefix, ok := resolveCursorShim(bin); ok {
		return prog, append(prefix, args...)
	}
	return bin, args
}

func resolveNPMShim(shim string) (string, []string, bool) {
	b, err := os.ReadFile(shim)
	if err != nil {
		return "", nil, false
	}
	m := npmShimEntry.FindSubmatch(b)
	if len(m) != 2 {
		return "", nil, false
	}
	root := filepath.Dir(shim)
	target := filepath.Join(root, filepath.FromSlash(strings.ReplaceAll(string(m[1]), `\`, "/")))
	rel, err := filepath.Rel(root, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", nil, false
	}
	if st, err := os.Stat(target); err != nil || st.IsDir() {
		return "", nil, false
	}
	if strings.Contains(strings.ToLower(string(b)), `%dp0%\node.exe`) {
		node := filepath.Join(root, "node.exe")
		if st, err := os.Stat(node); err != nil || st.IsDir() {
			if found, err := exec.LookPath("node"); err == nil {
				node = found
			} else {
				node = "node"
			}
		}
		return node, []string{target}, true
	}
	if strings.EqualFold(filepath.Ext(target), ".exe") {
		return target, nil, true
	}
	return "", nil, false
}

func resolveCursorShim(shim string) (string, []string, bool) {
	name := strings.ToLower(filepath.Base(shim))
	if name != "cursor-agent.cmd" && name != "agent.cmd" {
		return "", nil, false
	}
	b, err := os.ReadFile(shim)
	if err != nil || !strings.Contains(string(b), `"%SCRIPT_DIR%\cursor-agent.ps1"`) {
		return "", nil, false
	}
	root := filepath.Dir(shim)
	type verDir struct {
		name string
		date time.Time
	}
	var versions []verDir
	entries, _ := os.ReadDir(filepath.Join(root, "versions"))
	for _, e := range entries {
		if !e.IsDir() || !cursorVerPattern.MatchString(e.Name()) {
			continue
		}
		if d, err := time.Parse("2006.1.2", strings.Split(e.Name(), "-")[0]); err == nil {
			versions = append(versions, verDir{name: e.Name(), date: d})
		}
	}
	sort.Slice(versions, func(i, j int) bool {
		if versions[i].date.Equal(versions[j].date) {
			return versions[i].name > versions[j].name
		}
		return versions[i].date.After(versions[j].date)
	})
	dirs := []string{root}
	for _, v := range versions {
		dirs = append(dirs, filepath.Join(root, "versions", v.name))
	}
	for _, dir := range dirs {
		node, script := filepath.Join(dir, "node.exe"), filepath.Join(dir, "index.js")
		if n, err := os.Stat(node); err == nil && !n.IsDir() {
			if s, err := os.Stat(script); err == nil && !s.IsDir() {
				return node, []string{script}, true
			}
		}
	}
	return "", nil, false
}
