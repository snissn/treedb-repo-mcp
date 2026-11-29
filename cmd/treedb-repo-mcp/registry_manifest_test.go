package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

func repoRootFromTest(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("failed to locate test file")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", ".."))
}

type mcpServerManifest struct {
	Schema      string `json:"$schema"`
	Name        string `json:"name"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Version     string `json:"version"`
	WebsiteURL  string `json:"websiteUrl"`
	Repository  *struct {
		URL    string `json:"url"`
		Source string `json:"source"`
		ID     string `json:"id"`
	} `json:"repository"`
	Remotes []struct {
		Type string `json:"type"`
		URL  string `json:"url"`
	} `json:"remotes"`
}

func TestServerJSON_MatchesOfficialMCPSchemaConstraints(t *testing.T) {
	root := repoRootFromTest(t)
	raw, err := os.ReadFile(filepath.Join(root, "server.json"))
	if err != nil {
		t.Fatalf("read server.json: %v", err)
	}

	var m mcpServerManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("parse server.json: %v", err)
	}

	if m.Schema != "https://static.modelcontextprotocol.io/schemas/2025-12-11/server.schema.json" {
		t.Fatalf("unexpected $schema: %q", m.Schema)
	}
	nameRe := regexp.MustCompile(`^[a-zA-Z0-9.-]+/[a-zA-Z0-9._-]+$`)
	if !nameRe.MatchString(m.Name) || len(m.Name) < 3 || len(m.Name) > 200 {
		t.Fatalf("invalid reverse-DNS name: %q", m.Name)
	}
	if len(m.Title) < 1 || len(m.Title) > 100 {
		t.Fatalf("invalid title length: %q", m.Title)
	}
	if len(m.Description) < 1 || len(m.Description) > 100 {
		t.Fatalf("description must be 1..100 chars per 2025-12-11 schema, got %d (%q)", len(m.Description), m.Description)
	}
	semverRe := regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+([-.][0-9A-Za-z.]+)?$`)
	if !semverRe.MatchString(m.Version) {
		t.Fatalf("version must be concrete semver (no ranges), got %q", m.Version)
	}
	if m.Repository == nil || m.Repository.Source != "github" || !strings.HasPrefix(m.Repository.URL, "https://github.com/") {
		t.Fatalf("invalid repository metadata: %+v", m.Repository)
	}
	if len(m.Remotes) == 0 {
		t.Fatal("expected at least one remote transport entry")
	}
	urlRe := regexp.MustCompile(`^https?://[^\s]+$`)
	for _, r := range m.Remotes {
		if r.Type != "streamable-http" && r.Type != "sse" {
			t.Fatalf("unexpected remote transport type %q", r.Type)
		}
		if !urlRe.MatchString(r.URL) {
			t.Fatalf("invalid remote transport URL %q", r.URL)
		}
	}
}

func TestDemoScript_SyntaxAndEndToEnd(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skipf("POSIX demo script test only runs on linux/darwin, got %s", runtime.GOOS)
	}
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh not available")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}

	root := repoRootFromTest(t)
	script := filepath.Join(root, "scripts", "demo.sh")

	// 1. Validate POSIX sh syntax.
	if out, err := exec.Command("sh", "-n", script).CombinedOutput(); err != nil {
		t.Fatalf("sh -n %s failed: %v\n%s", script, err, string(out))
	}

	// 2. Build treedb-repo-mcp into a temp dir and run demo.sh end-to-end.
	binPath := filepath.Join(t.TempDir(), "treedb-repo-mcp")
	build := exec.Command("go", "build", "-o", binPath, "./cmd/treedb-repo-mcp")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, string(out))
	}

	run := exec.Command("sh", script)
	run.Dir = root
	run.Env = append(os.Environ(), "TREEDB_MCP_BIN="+binPath)
	out, err := run.CombinedOutput()
	if err != nil {
		t.Fatalf("demo.sh failed: %v\n%s", err, string(out))
	}
	text := string(out)
	for _, want := range []string{
		"demo/alpha",
		"demo/beta",
		"OverlayTargetV2",
		`"overlay_files": 1`,
		`stale_code_warning`,
		`engine.go`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("expected demo.sh output to contain %q, got:\n%s", want, text)
		}
	}
}
