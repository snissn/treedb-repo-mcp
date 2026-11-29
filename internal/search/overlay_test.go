package search_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/ingest"
	"github.com/snissn/treedb-repo-mcp/internal/search"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

func runGitCommit(t *testing.T, dir string, args ...string) string {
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
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestCommitPinnedOverlaySearchEndToEnd(t *testing.T) {
	tmp := t.TempDir()
	repoDir := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGitCommit(t, repoDir, "init", "-b", "main")

	writeFile := func(rel, content string) {
		t.Helper()
		full := filepath.Join(repoDir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Base commit on main
	writeFile("core.go", "package demo\n\nfunc OldHelper() string {\n\treturn \"legacy_token_alpha\"\n}\n")
	writeFile("deprecated.go", "package demo\n\nfunc ObsoleteHandler() string {\n\treturn \"obsolete phrase marker\"\n}\n")
	writeFile("oldname.go", "package demo\n\nfunc RenamedTarget() int {\n\treturn 11\n}\n")
	writeFile("unchanged.go", "package demo\n\nfunc StableBaseSymbol() string {\n\treturn \"base_stable_marker\"\n}\n")
	runGitCommit(t, repoDir, "add", ".")
	runGitCommit(t, repoDir, "commit", "-m", "base commit")
	baseSHA := runGitCommit(t, repoDir, "rev-parse", "HEAD")

	// Index TreeDB at baseSHA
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
	defer st.Close()

	if _, err := ingest.SyncRepo(context.Background(), st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("SyncRepo: %v", err)
	}

	// Create 3 commits on a feature branch WITHOUT re-syncing TreeDB!
	runGitCommit(t, repoDir, "checkout", "-b", "feat/overlay")
	// Commit 1: add new file
	writeFile("feature/cache.go", "package feature\n\n// atomic overlay barrier protects reads\nfunc CommitExactLookup() string {\n\treturn \"atomic overlay barrier\"\n}\n")
	runGitCommit(t, repoDir, "add", ".")
	runGitCommit(t, repoDir, "commit", "-m", "add feature/cache.go")

	// Commit 2: modify core.go
	writeFile("core.go", "package demo\n\nfunc NewHelper() string {\n\treturn \"upgraded_token_beta\"\n}\n")
	runGitCommit(t, repoDir, "add", ".")
	runGitCommit(t, repoDir, "commit", "-m", "modify core.go")

	// Commit 3: delete deprecated.go and rename oldname.go -> renamed.go
	if err := os.Remove(filepath.Join(repoDir, "deprecated.go")); err != nil {
		t.Fatal(err)
	}
	runGitCommit(t, repoDir, "mv", "oldname.go", "renamed.go")
	runGitCommit(t, repoDir, "add", "-A")
	runGitCommit(t, repoDir, "commit", "-m", "delete deprecated and rename oldname")
	featSHA := runGitCommit(t, repoDir, "rev-parse", "HEAD")

	// Switch working tree back to main to prove overlay reads git objects without checkout!
	runGitCommit(t, repoDir, "checkout", "main")

	eng := search.NewEngine(st)
	ctx := context.Background()

	// 1. Fast path: ref == baseSHA
	fastRes, err := eng.SearchCode(ctx, search.CodeOptions{
		Query: "legacy_token_alpha",
		Ref:   baseSHA,
	})
	if err != nil {
		t.Fatalf("fast-path SearchCode: %v", err)
	}
	if fastRes.Snapshot == nil || fastRes.Snapshot.VerifiedCommit != baseSHA || fastRes.Snapshot.OverlayFiles != 0 || fastRes.Snapshot.Drift == nil || *fastRes.Snapshot.Drift {
		t.Fatalf("unexpected fast-path snapshot: %+v", fastRes.Snapshot)
	}
	if len(fastRes.Hits) != 1 || fastRes.Hits[0].Path != "core.go" {
		t.Fatalf("expected legacy_token_alpha at baseSHA, got %+v", fastRes.Hits)
	}

	// 2. Delta path at featSHA: modified file reflects new content, masks old content
	newRes, err := eng.SearchCode(ctx, search.CodeOptions{
		Query:        "upgraded_token_beta",
		Ref:          featSHA,
		ResponseMode: "passage",
	})
	if err != nil {
		t.Fatalf("overlay SearchCode new content: %v", err)
	}
	if newRes.Snapshot == nil || newRes.Snapshot.VerifiedCommit != featSHA || newRes.Snapshot.BaseCommit != baseSHA || newRes.Snapshot.OverlayFiles < 4 || newRes.Snapshot.Drift == nil || *newRes.Snapshot.Drift {
		t.Fatalf("unexpected overlay snapshot: %+v", newRes.Snapshot)
	}
	if len(newRes.Hits) != 1 || newRes.Hits[0].Path != "core.go" || !strings.Contains(newRes.Hits[0].Passage, "upgraded_token_beta") {
		t.Fatalf("expected upgraded_token_beta passage in core.go, got %+v", newRes.Hits)
	}

	// Stale content in modified file MUST NOT appear at featSHA
	staleRes, err := eng.SearchCode(ctx, search.CodeOptions{
		Query: "legacy_token_alpha",
		Ref:   featSHA,
	})
	if err != nil {
		t.Fatalf("overlay SearchCode stale: %v", err)
	}
	if len(staleRes.Hits) != 0 {
		t.Fatalf("expected 0 hits for replaced token at featSHA, got %+v", staleRes.Hits)
	}

	// Deleted file MUST NOT appear at featSHA
	delRes, err := eng.SearchCode(ctx, search.CodeOptions{
		Query: "ObsoleteHandler",
		Ref:   featSHA,
	})
	if err != nil {
		t.Fatalf("overlay SearchCode deleted: %v", err)
	}
	if len(delRes.Hits) != 0 {
		t.Fatalf("expected 0 hits for deleted file at featSHA, got %+v", delRes.Hits)
	}

	// Renamed file MUST appear at renamed.go and NOT at oldname.go
	renRes, err := eng.SearchCode(ctx, search.CodeOptions{
		Query: "RenamedTarget",
		Ref:   featSHA,
	})
	if err != nil {
		t.Fatalf("overlay SearchCode renamed: %v", err)
	}
	if len(renRes.Hits) != 1 || renRes.Hits[0].Path != "renamed.go" {
		t.Fatalf("expected hit only at renamed.go, got %+v", renRes.Hits)
	}

	// Unchanged base file MUST still be found at featSHA
	baseStableRes, err := eng.SearchCode(ctx, search.CodeOptions{
		Query: "base_stable_marker",
		Ref:   featSHA,
	})
	if err != nil {
		t.Fatalf("overlay SearchCode unchanged: %v", err)
	}
	if len(baseStableRes.Hits) != 1 || baseStableRes.Hits[0].Path != "unchanged.go" {
		t.Fatalf("expected unchanged.go at featSHA, got %+v", baseStableRes.Hits)
	}

	// 3. PhraseSearch at featSHA (added phrase found, deleted phrase masked)
	phRes, err := eng.PhraseSearch(ctx, search.PhraseOptions{
		Phrase: "atomic overlay barrier",
		Ref:    featSHA,
	})
	if err != nil {
		t.Fatalf("overlay PhraseSearch added: %v", err)
	}
	if len(phRes.Hits) != 1 || phRes.Hits[0].Path != "feature/cache.go" || phRes.Snapshot.VerifiedCommit != featSHA {
		t.Fatalf("unexpected overlay phrase hits: %+v", phRes.Hits)
	}
	phDel, err := eng.PhraseSearch(ctx, search.PhraseOptions{
		Phrase: "obsolete phrase marker",
		Ref:    featSHA,
	})
	if err != nil {
		t.Fatalf("overlay PhraseSearch deleted: %v", err)
	}
	if len(phDel.Hits) != 0 {
		t.Fatalf("expected deleted phrase masked at featSHA, got %+v", phDel.Hits)
	}

	// 4. SearchSymbols (find_symbol) at featSHA
	symNew, err := eng.SearchSymbols(ctx, search.SymbolOptions{
		Name: "CommitExactLookup",
		Ref:  featSHA,
	})
	if err != nil {
		t.Fatalf("overlay SearchSymbols new: %v", err)
	}
	if len(symNew.Hits) != 1 || symNew.Hits[0].Path != "feature/cache.go" || symNew.Snapshot.VerifiedCommit != featSHA {
		t.Fatalf("unexpected overlay symbol hits: %+v", symNew.Hits)
	}
	symOld, err := eng.SearchSymbols(ctx, search.SymbolOptions{
		Name: "OldHelper",
		Ref:  featSHA,
	})
	if err != nil {
		t.Fatalf("overlay SearchSymbols masked: %v", err)
	}
	if len(symOld.Hits) != 0 {
		t.Fatalf("expected OldHelper masked at featSHA, got %+v", symOld.Hits)
	}

	// 5. GetFileContextAtRef (modified, deleted, unchanged)
	ctxMod, err := eng.GetFileContextAtRef(ctx, "core.go", featSHA, -1, 0, 0)
	if err != nil {
		t.Fatalf("GetFileContextAtRef modified: %v", err)
	}
	if ctxMod.Status != "indexed" || len(ctxMod.Chunks) == 0 || !strings.Contains(ctxMod.Chunks[0].Body, "upgraded_token_beta") {
		t.Fatalf("unexpected modified file context: %+v", ctxMod)
	}
	ctxDel, err := eng.GetFileContextAtRef(ctx, "deprecated.go", featSHA, -1, 0, 0)
	if err != nil {
		t.Fatalf("GetFileContextAtRef deleted: %v", err)
	}
	if ctxDel.Status != "not_found" || len(ctxDel.Chunks) != 0 {
		t.Fatalf("expected deleted file not_found at featSHA, got %+v", ctxDel)
	}
	ctxBase, err := eng.GetFileContextAtRef(ctx, "unchanged.go", featSHA, -1, 0, 0)
	if err != nil {
		t.Fatalf("GetFileContextAtRef unchanged: %v", err)
	}
	if ctxBase.Status != "indexed" || ctxBase.Snapshot.VerifiedCommit != featSHA {
		t.Fatalf("unexpected unchanged file context: %+v", ctxBase)
	}

	// 6. SearchUnified with ref
	uniRes, err := eng.SearchUnified(ctx, search.UnifiedOptions{
		Query:   "CommitExactLookup",
		Ref:     featSHA,
		Sources: []string{"repo"},
	})
	if err != nil {
		t.Fatalf("SearchUnified ref: %v", err)
	}
	if len(uniRes.Hits) != 1 || uniRes.Snapshot == nil || uniRes.Snapshot.VerifiedCommit != featSHA {
		t.Fatalf("unexpected SearchUnified ref response: %+v", uniRes)
	}

	// 7. Fail-closed checks: unknown ref and flag-injection ref
	if _, err := eng.SearchCode(ctx, search.CodeOptions{Query: "test", Ref: "deadbeefdeadbeefdeadbeef"}); err == nil {
		t.Fatal("expected fail-closed error for unknown ref")
	}
	if _, err := eng.SearchCode(ctx, search.CodeOptions{Query: "test", Ref: "--all"}); err == nil {
		t.Fatal("expected fail-closed error for leading-dash ref")
	}
	if _, err := eng.PhraseSearch(ctx, search.PhraseOptions{Phrase: "test", Collection: "gh_items", Ref: featSHA}); err == nil {
		t.Fatal("expected fail-closed error for ref on gh_items collection")
	}

	// 8. Concurrent LRU cache safety under -race
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ref := featSHA
			q := "CommitExactLookup"
			if idx%2 == 0 {
				ref = baseSHA
				q = "legacy_token_alpha"
			}
			r, err := eng.SearchCode(ctx, search.CodeOptions{Query: q, Ref: ref})
			if err != nil {
				t.Errorf("concurrent SearchCode(%s): %v", ref, err)
				return
			}
			if len(r.Hits) != 1 || r.Snapshot.VerifiedCommit != ref {
				t.Errorf("concurrent mismatch ref=%s hits=%d snap=%+v", ref, len(r.Hits), r.Snapshot)
			}
		}(i)
	}
	wg.Wait()
}
