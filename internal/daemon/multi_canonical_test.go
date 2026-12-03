package daemon

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/telemetry"
)

func TestMultiDaemonCanonicalRepoNameAndControlStoreWiring(t *testing.T) {
	tmp := t.TempDir()
	makeRepo := func(name string) string {
		dir := filepath.Join(tmp, name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\nfunc Main() {}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	astraDir := makeRepo("astra")
	physDir := makeRepo("physics")
	shared1Dir := makeRepo("shared1")
	shared2Dir := makeRepo("shared2")

	noGH := true
	noWatch := true
	regPath := filepath.Join(tmp, "repos.toml")
	reg := config.RegistryConfig{
		SocketPath:     filepath.Join(tmp, "multi.sock"),
		DefaultRepo:    "snissn/physics",
		ControlDBDir:   filepath.Join(tmp, "control-db"),
		AllowRepoAdmin: false,
		Defaults: config.RepoSettings{
			DisableGitHub: &noGH,
			DisableWatch:  &noWatch,
		},
		Repos: []config.RepoEntry{
			{
				Name:    "snissn/astra-work",
				Aliases: []string{"kpx-work", "snissn/kpx-work"},
				Path:    astraDir,
				DataDir: filepath.Join(tmp, "data", "astra"),
				Pinned:  true,
			},
			{
				Name:    "snissn/physics",
				Path:    physDir,
				DataDir: filepath.Join(tmp, "data", "physics"),
				Pinned:  true,
			},
			{
				Name:    "org1/shared",
				Path:    shared1Dir,
				DataDir: filepath.Join(tmp, "data", "shared1"),
				Pinned:  true,
			},
			{
				Name:    "org2/shared",
				Path:    shared2Dir,
				DataDir: filepath.Join(tmp, "data", "shared2"),
				Pinned:  true,
			},
		},
	}
	if err := config.SaveRegistry(regPath, reg); err != nil {
		t.Fatal(err)
	}
	resolved, sock, httpAddr, err := config.ResolveRepoConfigs(reg, regPath)
	if err != nil {
		t.Fatal(err)
	}

	md, err := NewMultiWithRegistry(regPath, reg, resolved, sock, httpAddr, Options{Logf: func(string, ...any) {}})
	if err != nil {
		t.Fatalf("NewMultiWithRegistry: %v", err)
	}
	defer md.Close()

	// 1. CanonicalRepoName cases: exact, case-insensitive, alias, suffix, ambiguous, unmounted, empty, global.
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"   ", ""},
		{"global", "global"},
		{"GLOBAL", "global"},
		{"snissn/astra-work", "snissn/astra-work"},
		{"SNISSN/ASTRA-WORK", "snissn/astra-work"},
		{"kpx-work", "snissn/astra-work"},
		{"snissn/kpx-work", "snissn/astra-work"},
		{"SNISSN/KPX-WORK", "snissn/astra-work"},
		{"astra-work", "snissn/astra-work"},
		{"physics", "snissn/physics"},
		{"shared", "shared"},                 // ambiguous suffix across org1/shared & org2/shared -> preserved
		{"unmounted/repo", "unmounted/repo"}, // unmounted -> preserved
	}
	for _, tc := range cases {
		if got := md.CanonicalRepoName(tc.in); got != tc.want {
			t.Errorf("CanonicalRepoName(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// 2. RepoAliasesFor returns canonical + aliases + unambiguous suffix.
	aliases := md.RepoAliasesFor("kpx-work")
	for _, want := range []string{"snissn/astra-work", "kpx-work", "snissn/kpx-work", "astra-work"} {
		if !slices.Contains(aliases, want) {
			t.Fatalf("RepoAliasesFor(kpx-work) = %v, missing %q", aliases, want)
		}
	}
	if got := md.RepoAliasesFor(""); got != nil {
		t.Fatalf("RepoAliasesFor(\"\") = %v, want nil", got)
	}
	if got := md.RepoAliasesFor("global"); !slices.Equal(got, []string{"global"}) {
		t.Fatalf("RepoAliasesFor(\"global\") = %v, want [global]", got)
	}

	// 3. ControlStore is automatically wired with canonicalizer & aliases resolver;
	//    MultiStatusWithQueries24h aggregates alias + canonical events into snissn/astra-work.
	cs := md.ControlStore()
	if cs == nil {
		t.Fatal("expected ControlStore to be initialized")
	}
	if _, err := cs.RecordTurn(context.Background(), telemetry.TurnInput{
		AgentID:   "agy-1",
		SessionID: "414b3b4d-e378-4651-8f1d-b31ba2f5380d",
		Repo:      "snissn/kpx-work",
		Status:    "working",
		Summary:   "test alias turn",
	}); err != nil {
		t.Fatalf("RecordTurn: %v", err)
	}
	if err := cs.RecordEvent(telemetry.EventInput{Tool: "search_code", Repo: "snissn/kpx-work", AgentID: "agy-1"}); err != nil {
		t.Fatalf("RecordEvent 1: %v", err)
	}
	if err := cs.RecordEvent(telemetry.EventInput{Tool: "find_symbol", Repo: "kpx-work", AgentID: "agy-1"}); err != nil {
		t.Fatalf("RecordEvent 2: %v", err)
	}
	if err := cs.RecordEvent(telemetry.EventInput{Tool: "search_code", Repo: "snissn/astra-work", AgentID: "agy-1"}); err != nil {
		t.Fatalf("RecordEvent 3: %v", err)
	}

	status := md.MultiStatus()
	foundAstra := false
	for _, s := range status.Summaries {
		if s.Name == "snissn/astra-work" {
			foundAstra = true
			if s.TotalQueries != 3 || s.Queries24h != 3 {
				t.Fatalf("expected snissn/astra-work TotalQueries=3 Queries24h=3, got %+v", s)
			}
		}
	}
	if !foundAstra {
		t.Fatalf("snissn/astra-work missing from MultiStatus summaries: %+v", status.Summaries)
	}
}
