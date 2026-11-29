package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRegistryTOMLRoundTripAndResolve(t *testing.T) {
	tmp := t.TempDir()
	repoA := filepath.Join(tmp, "gomap")
	repoB := filepath.Join(tmp, "physics")
	if err := os.MkdirAll(repoA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(repoB, 0o755); err != nil {
		t.Fatal(err)
	}
	dataA := filepath.Join(tmp, "data-a")
	dataB := filepath.Join(tmp, "data-b")
	sock := filepath.Join(tmp, "multi.sock")

	tomlSrc := `
# Multi-repo configuration
socket_path = "` + sock + `"
http_addr = "127.0.0.1:7337"

[defaults]
disable_github = true
git_poll_interval = "30s"
durability_profile = "command_wal_durable"
include_extensions = ["toml", "yaml"]

[[repos]]
name = "snissn/gomap"
path = '` + repoA + `'
data_dir = "` + dataA + `"
disable_watch = true

[[repos]]
name = "snissn/physics"
path = "` + repoB + `"
data_dir = "` + dataB + `"
disable_github = false
github_repo = "snissn/physics"
`
	regPath := filepath.Join(tmp, "repos.toml")
	if err := os.WriteFile(regPath, []byte(tomlSrc), 0o644); err != nil {
		t.Fatal(err)
	}

	reg, err := LoadRegistry(regPath)
	if err != nil {
		t.Fatalf("LoadRegistry: %v", err)
	}
	resolved, gotSock, gotHTTP, err := ResolveRepoConfigs(reg, regPath)
	if err != nil {
		t.Fatalf("ResolveRepoConfigs: %v", err)
	}
	if gotSock != sock {
		t.Fatalf("socket = %q, want %q", gotSock, sock)
	}
	if gotHTTP != "127.0.0.1:7337" {
		t.Fatalf("http = %q", gotHTTP)
	}
	if len(resolved) != 2 {
		t.Fatalf("resolved count = %d, want 2", len(resolved))
	}
	if resolved[0].Name != "snissn/gomap" || !resolved[0].Config.DisableGitHub || !resolved[0].Config.DisableWatch {
		t.Fatalf("unexpected repo[0]: %+v", resolved[0])
	}
	if resolved[0].Config.GitPollInterval != 30*time.Second {
		t.Fatalf("git_poll_interval = %v, want 30s", resolved[0].Config.GitPollInterval)
	}
	if resolved[0].Config.EffectiveDurabilityProfile() != DurabilityProfileCommandWALDurable {
		t.Fatalf("durability = %q", resolved[0].Config.EffectiveDurabilityProfile())
	}
	if resolved[1].Name != "snissn/physics" || resolved[1].Config.DisableGitHub {
		t.Fatalf("repo[1] override failed: %+v", resolved[1])
	}

	// Round-trip save & reload
	savedPath := filepath.Join(tmp, "saved.toml")
	if err := SaveRegistry(savedPath, reg); err != nil {
		t.Fatalf("SaveRegistry: %v", err)
	}
	reg2, err := LoadRegistry(savedPath)
	if err != nil {
		t.Fatalf("LoadRegistry saved: %v", err)
	}
	resolved2, _, _, err := ResolveRepoConfigs(reg2, savedPath)
	if err != nil {
		t.Fatalf("ResolveRepoConfigs saved: %v", err)
	}
	if len(resolved2) != 2 || resolved2[0].Name != "snissn/gomap" || resolved2[1].Name != "snissn/physics" {
		t.Fatalf("round-trip mismatch: %+v", resolved2)
	}
}

func TestRegistryAddRemoveAndDuplicateRejection(t *testing.T) {
	tmp := t.TempDir()
	repoA := filepath.Join(tmp, "alpha")
	repoB := filepath.Join(tmp, "beta")
	_ = os.MkdirAll(repoA, 0o755)
	_ = os.MkdirAll(repoB, 0o755)

	regPath := filepath.Join(tmp, "repos.toml")
	noGH := true
	if _, added, err := AddRepoToRegistry(regPath, RepoEntry{
		Name:         "org/alpha",
		Path:         repoA,
		RepoSettings: RepoSettings{DisableGitHub: &noGH},
	}); err != nil {
		t.Fatalf("AddRepo alpha: %v", err)
	} else if added.Name != "org/alpha" {
		t.Fatalf("unexpected added: %+v", added)
	}

	if _, _, err := AddRepoToRegistry(regPath, RepoEntry{
		Name: "org/beta",
		Path: repoB,
	}); err != nil {
		t.Fatalf("AddRepo beta: %v", err)
	}

	reg, err := LoadRegistry(regPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(reg.Repos) != 2 {
		t.Fatalf("want 2 repos, got %d", len(reg.Repos))
	}

	// Duplicate name detection in ResolveRepoConfigs
	dup := reg
	dup.Repos = append(dup.Repos, RepoEntry{Name: "ORG/ALPHA", Path: repoB})
	if _, _, _, err := ResolveRepoConfigs(dup, regPath); err == nil {
		t.Fatal("expected duplicate repo name error")
	}

	regAfter, removed, err := RemoveRepoFromRegistry(regPath, "org/alpha")
	if err != nil {
		t.Fatalf("RemoveRepo: %v", err)
	}
	if removed != "org/alpha" || len(regAfter.Repos) != 1 || regAfter.Repos[0].Name != "org/beta" {
		t.Fatalf("unexpected after remove: removed=%q repos=%+v", removed, regAfter.Repos)
	}
}
