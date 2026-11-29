package memory_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/memory"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestSecretScanningGate(t *testing.T) {
	bad := []string{
		"token is ghp_1234567890abcdef1234567890abcdef1234",
		"aws key AKIAIOSFODNN7EXAMPLE",
		"-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEA\n-----END RSA PRIVATE KEY-----",
		"api_key = \"sk-proj-AbCdEfGhIjKlMnOpQrStUvWxYz0123456789\"",
		"eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U",
		"password = \"Xy7!kL9mQp2vRz8W\"",
	}
	for _, s := range bad {
		if err := memory.ScanSecrets(s); err == nil {
			t.Fatalf("expected secret gate to reject %q", s)
		}
	}

	ok := []string{
		"Use TreeDB CommandWAL profile for vector column stores.",
		"Set api_key = \"YOUR_API_KEY_EXAMPLE\" in local dev config.",
		"shrink_folio_list in mm/vmscan.c manages page reclamation.",
	}
	for _, s := range ok {
		if err := memory.ScanSecrets(s); err != nil {
			t.Fatalf("unexpected secret rejection for benign text %q: %v", s, err)
		}
	}
}

func TestAgentMemoryRetainRecallDriftVersioningAndReopen(t *testing.T) {
	tmp := t.TempDir()
	repoDir := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit(t, repoDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "wal.go"), []byte("package wal\nfunc SyncWAL() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "stable.go"), []byte("package wal\nfunc Stable() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repoDir, "add", ".")
	runGit(t, repoDir, "commit", "-m", "initial")
	baseSHA := runGit(t, repoDir, "rev-parse", "HEAD")

	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = filepath.Join(tmp, "data")
	cfg.DisableGitHub = true

	st, err := store.Open(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	svc := memory.NewService(st)
	ctx := context.Background()

	// 1. Secret scanning rejects secret before persistence
	if _, err := svc.Retain(ctx, memory.RetainInput{
		Title: "Bad secret",
		Body:  "Do not store ghp_1234567890abcdef1234567890abcdef1234",
	}); err == nil {
		t.Fatal("expected Retain to reject GitHub token")
	}

	// 2. Retain a code-linked memory at baseSHA (auto-captures HEAD)
	m1, err := svc.Retain(ctx, memory.RetainInput{
		Kind:          "gotcha",
		Title:         "WAL sync lock ordering",
		Body:          "Always acquire gitPollMu before syncMu when invoking SyncWAL to avoid deadlock.",
		Tags:          []string{"concurrency", "wal"},
		LinkedPaths:   []string{"wal.go", "stable.go"},
		LinkedSymbols: []string{"SyncWAL"},
	})
	if err != nil {
		t.Fatalf("Retain m1: %v", err)
	}
	if m1.Version != 1 || !m1.Active || m1.LinkedCommitSHA != baseSHA {
		t.Fatalf("unexpected m1: %+v", m1)
	}

	// 3. Recall at baseSHA -> no drift warning
	rec1, err := svc.Recall(ctx, memory.RecallOptions{
		Query: "gitPollMu SyncWAL",
		Ref:   baseSHA,
	})
	if err != nil {
		t.Fatalf("Recall baseSHA: %v", err)
	}
	if len(rec1.Memories) != 1 || rec1.Memories[0].ID != m1.ID || rec1.Memories[0].StaleCodeWarning {
		t.Fatalf("unexpected recall at baseSHA: %+v", rec1.Memories)
	}

	// 4. Modify wal.go in a new commit -> Recall MUST trigger stale_code_warning on wal.go only
	if err := os.WriteFile(filepath.Join(repoDir, "wal.go"), []byte("package wal\nfunc SyncWAL() { /* refactored */ }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, repoDir, "add", ".")
	runGit(t, repoDir, "commit", "-m", "refactor wal.go")
	headSHA := runGit(t, repoDir, "rev-parse", "HEAD")

	recDrift, err := svc.Recall(ctx, memory.RecallOptions{
		Query: "SyncWAL",
		Ref:   headSHA,
	})
	if err != nil {
		t.Fatalf("Recall headSHA: %v", err)
	}
	if len(recDrift.Memories) != 1 || !recDrift.Memories[0].StaleCodeWarning {
		t.Fatalf("expected stale_code_warning=true after wal.go changed, got %+v", recDrift.Memories)
	}
	if len(recDrift.Memories[0].ChangedPaths) != 1 || recDrift.Memories[0].ChangedPaths[0] != "wal.go" {
		t.Fatalf("expected changed_paths=[wal.go], got %+v", recDrift.Memories[0].ChangedPaths)
	}

	// 5. Supersede m1 with v2 -> m1 becomes inactive with SupersededBy=m2.ID
	m2, err := svc.Retain(ctx, memory.RetainInput{
		Kind:            "gotcha",
		Title:           "WAL sync lock ordering v2",
		Body:            "Refactored SyncWAL uses a single mutex now; gitPollMu ordering still applies.",
		Tags:            []string{"concurrency", "wal"},
		LinkedPaths:     []string{"wal.go"},
		LinkedCommitSHA: headSHA,
		SupersedesID:    m1.ID,
	})
	if err != nil {
		t.Fatalf("Retain m2: %v", err)
	}
	if m2.Version != 2 || m2.SupersedesID != m1.ID {
		t.Fatalf("unexpected m2: %+v", m2)
	}

	// Active recall returns only m2 (no drift at headSHA)
	recActive, err := svc.Recall(ctx, memory.RecallOptions{Query: "SyncWAL", Ref: headSHA})
	if err != nil {
		t.Fatal(err)
	}
	if len(recActive.Memories) != 1 || recActive.Memories[0].ID != m2.ID || recActive.Memories[0].StaleCodeWarning {
		t.Fatalf("expected only m2 active without drift, got %+v", recActive.Memories)
	}

	// IncludeInactive returns both versions (preserving audit history)
	recAll, err := svc.Recall(ctx, memory.RecallOptions{
		LinkedPath:      "wal.go",
		IncludeInactive: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(recAll.Memories) != 2 {
		t.Fatalf("expected 2 versions with IncludeInactive, got %d", len(recAll.Memories))
	}

	// 6. Close and reopen store -> memories persist cleanly
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := store.Open(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	svc2 := memory.NewService(st2)

	reopened, err := svc2.Recall(ctx, memory.RecallOptions{Tag: "wal"})
	if err != nil {
		t.Fatal(err)
	}
	if len(reopened.Memories) != 1 || reopened.Memories[0].ID != m2.ID {
		t.Fatalf("expected m2 persisted across reopen, got %+v", reopened.Memories)
	}

	// 7. Invalidate m2 -> active recall returns 0
	inv, err := svc2.Invalidate(ctx, memory.InvalidateInput{ID: m2.ID, Reason: "no longer applicable"})
	if err != nil {
		t.Fatalf("Invalidate: %v", err)
	}
	if inv.Active || inv.InvalidatedReason != "no longer applicable" {
		t.Fatalf("unexpected invalidated view: %+v", inv)
	}
	afterInv, err := svc2.Recall(ctx, memory.RecallOptions{Tag: "wal"})
	if err != nil {
		t.Fatal(err)
	}
	if len(afterInv.Memories) != 0 {
		t.Fatalf("expected 0 active memories after invalidate, got %+v", afterInv.Memories)
	}
}
