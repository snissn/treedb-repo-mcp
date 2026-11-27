package search_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/ingest"
	"github.com/snissn/treedb-repo-mcp/internal/search"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

func TestIncrementalSyncPreservesLiveVectorAndHybridSearch(t *testing.T) {
	ctx := context.Background()
	repoDir := t.TempDir()
	docPath := filepath.Join(repoDir, "notes.md")
	if err := os.WriteFile(docPath, []byte("# Initial Pilot Wave Note\n\nQuantum guidance distributes kinetic energy across elastic modes.\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = filepath.Join(t.TempDir(), "data")
	cfg.DisableGitHub = true
	cfg.Embedding = config.EmbeddingConfig{
		Provider:   "hashing",
		Dimensions: 32,
	}

	st, err := store.Open(cfg, false)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	if _, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("initial SyncRepo: %v", err)
	}
	eng := search.NewEngine(st)

	assertVectorAndHybrid := func(stage, query string) {
		t.Helper()
		for _, mode := range []string{"vector", "hybrid"} {
			resp, err := eng.SearchCode(ctx, search.CodeOptions{
				Query: query,
				Mode:  mode,
				TopK:  3,
			})
			if err != nil {
				t.Fatalf("%s SearchCode(mode=%s): %v", stage, mode, err)
			}
			if len(resp.Hits) == 0 {
				t.Fatalf("%s SearchCode(mode=%s) returned 0 hits", stage, mode)
			}
		}
	}

	assertVectorAndHybrid("after initial SyncRepo", "quantum guidance kinetic energy")

	// Incremental full-walk SyncRepo after editing a file must rebuild the
	// column_graph vector index so vector/hybrid queries stay live without
	// waiting for Maintain().
	if err := os.WriteFile(docPath, []byte("# Updated Pilot Wave Note\n\nSuperfluid vortex momentum transfer and chiral phonon dispersion.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("incremental SyncRepo: %v", err)
	}
	assertVectorAndHybrid("after incremental SyncRepo", "superfluid vortex chiral phonon")

	// Incremental SyncRepoPaths (fsnotify path) must likewise keep vector and
	// hybrid search immediately available.
	extraPath := filepath.Join(repoDir, "extra.md")
	if err := os.WriteFile(extraPath, []byte("# Bell Nonlocality Bound\n\nCommon-past preparation constrains local measurement correlations.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ingest.SyncRepoPaths(ctx, st, []string{"extra.md"}, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("incremental SyncRepoPaths: %v", err)
	}
	assertVectorAndHybrid("after incremental SyncRepoPaths", "common-past preparation measurement correlations")

	// Verify repeated Maintain() + ColumnAssetGC cycles remain healthy and
	// preserve vector/hybrid search.
	for i := 0; i < 2; i++ {
		if _, err := st.Maintain(ctx, true, true); err != nil {
			t.Fatalf("Maintain cycle %d: %v", i, err)
		}
		assertVectorAndHybrid("after Maintain", "common-past preparation measurement correlations")
	}
}
