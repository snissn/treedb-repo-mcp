package search_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/ingest"
	"github.com/snissn/treedb-repo-mcp/internal/search"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

func TestAnalyzerCodeStemmingFuzzyAndCompoundIdentifierOperator(t *testing.T) {
	repoDir := t.TempDir()
	dataDir := t.TempDir()

	writeFile := func(rel, content string) {
		t.Helper()
		full := filepath.Join(repoDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", rel, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}

	writeFile("pkg/bell.go", "package pkg\n\nfunc ComputeBellCHSH() int { return 2 }\n")
	writeFile("pkg/compute_only.go", "package pkg\n\nfunc ComputeMetric() int { return 1 }\n")
	writeFile("docs/colors.md", "# Palette\n\nBritish colour rendering and ablating surfaces in experiments.\n")
	writeFile("docs/american.md", "# Palette\n\nAmerican color profile notes.\n")

	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatalf("DefaultConfig: %v", err)
	}
	cfg.DataDir = dataDir

	st, err := store.Open(cfg, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if _, err := ingest.SyncRepo(context.Background(), st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("SyncRepo: %v", err)
	}
	eng := search.NewEngine(st)

	// 1. Single compound camelCase identifier defaults to AND (does not match compute_only.go).
	resp, err := eng.SearchCode(context.Background(), search.CodeOptions{
		Query: "ComputeBellCHSH",
		TopK:  10,
	})
	if err != nil {
		t.Fatalf("SearchCode ComputeBellCHSH: %v", err)
	}
	if len(resp.Hits) != 1 || resp.Hits[0].Path != "pkg/bell.go" {
		t.Fatalf("expected only pkg/bell.go for ComputeBellCHSH default AND, got %+v", resp.Hits)
	}

	// Explicit operator="or" overrides the compound-identifier AND default.
	orResp, err := eng.SearchCode(context.Background(), search.CodeOptions{
		Query:    "ComputeBellCHSH",
		Operator: "or",
		TopK:     10,
	})
	if err != nil {
		t.Fatalf("SearchCode ComputeBellCHSH OR: %v", err)
	}
	if len(orResp.Hits) < 2 {
		t.Fatalf("expected >=2 hits when operator=or overrides compound AND, got %+v", orResp.Hits)
	}

	// 2. Porter2 English stemming matches "ablation" -> "ablating" ("ablat").
	stemResp, err := eng.SearchCode(context.Background(), search.CodeOptions{
		Query: "ablation",
		Fuzzy: "off",
		TopK:  10,
	})
	if err != nil {
		t.Fatalf("SearchCode ablation: %v", err)
	}
	if len(stemResp.Hits) != 1 || stemResp.Hits[0].Path != "docs/colors.md" {
		t.Fatalf("expected stemmed hit docs/colors.md for ablation, got %+v", stemResp.Hits)
	}

	// 3. Fuzzy modes: default ("auto") recovers OOV typo, "off" misses OOV typo,
	// "variants" expands spelling variant ("color" -> also finds "colour").
	typoDefault, err := eng.SearchCode(context.Background(), search.CodeOptions{
		Query: "colouro",
		TopK:  10,
	})
	if err != nil {
		t.Fatalf("SearchCode fuzzy default typo: %v", err)
	}
	if len(typoDefault.Hits) == 0 {
		t.Fatalf("expected default fuzzy=auto to recover typo colouro")
	}

	typoOff, err := eng.SearchCode(context.Background(), search.CodeOptions{
		Query: "colouro",
		Fuzzy: "off",
		TopK:  10,
	})
	if err != nil {
		t.Fatalf("SearchCode fuzzy off typo: %v", err)
	}
	if len(typoOff.Hits) != 0 {
		t.Fatalf("expected fuzzy=off to return 0 hits for OOV typo colouro, got %+v", typoOff.Hits)
	}

	variantResp, err := eng.SearchCode(context.Background(), search.CodeOptions{
		Query: "color",
		Fuzzy: "variants",
		TopK:  10,
	})
	if err != nil {
		t.Fatalf("SearchCode fuzzy variants: %v", err)
	}
	var foundUK, foundUS bool
	for _, h := range variantResp.Hits {
		if h.Path == "docs/colors.md" {
			foundUK = true
		}
		if h.Path == "docs/american.md" {
			foundUS = true
		}
	}
	if !foundUK || !foundUS {
		t.Fatalf("expected fuzzy=variants for 'color' to match both docs/colors.md and docs/american.md, got %+v", variantResp.Hits)
	}

	// 4. Invalid fuzzy mode fails closed.
	if _, err := eng.SearchCode(context.Background(), search.CodeOptions{
		Query: "color",
		Fuzzy: "bogus",
	}); err == nil || !strings.Contains(strings.ToLower(err.Error()), "fuzzy") {
		t.Fatalf("expected invalid fuzzy error, got %v", err)
	}
}
