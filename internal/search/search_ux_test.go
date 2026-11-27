package search_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/ingest"
	"github.com/snissn/treedb-repo-mcp/internal/mcpserver"
	"github.com/snissn/treedb-repo-mcp/internal/search"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

func openSearchUXFixture(t *testing.T) (*store.Store, *search.Engine, string) {
	t.Helper()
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

	// 1. Exact literal + slash-separated + path-only phrase cases.
	writeFile("docs/exact.md", "# Exact Notes\n\nLine three talks about orientation holonomy in plain prose.\n")
	writeFile("docs/slash.md", "# Atlas\n\nLine three assigns terminal X an orientation/holonomy interpretation.\n")
	writeFile("docs/wrap.md", "# Wrap\n\nLine three ends with orientation\nholonomy on the next line.\n")
	writeFile("docs/orientation-holonomy/path-only.md", "# Unrelated\n\nThis body discusses unrelated physics parameters only.\n")
	// 2. Identical mirrored body for dedupe_content testing.
	writeFile("docs/mirror/exact-copy.md", "# Exact Notes\n\nLine three talks about orientation holonomy in plain prose.\n")
	// 3. Excluded JSON, binary, and oversized files for get_file_context skip_reason testing.
	writeFile("data/br_medium.json", `{"slot": 1, "value": 42}`)
	writeFile("data/blob.txt", "abc\x00def")
	writeFile("data/big.md", strings.Repeat("a", 4096))

	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatalf("DefaultConfig: %v", err)
	}
	cfg.DataDir = dataDir
	cfg.GitHubRepo = "snissn/physics"
	cfg.MaxFileBytes = 2048 // makes data/big.md too_large

	st, err := store.Open(cfg, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if _, err := ingest.SyncRepo(context.Background(), st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("SyncRepo: %v", err)
	}
	// Record deterministic sync metadata so SnapshotInfo assertions are exact.
	if err := st.PutSyncState("repo", store.SyncStateRecord{
		HeadSHA:  "aa4af67ddf264cdf32cddfbae1849f821b852eb1",
		SyncedAt: time.Date(2026, 11, 27, 6, 14, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("PutSyncState(repo): %v", err)
	}
	if err := st.PutSyncState("github", store.SyncStateRecord{
		SyncedAt: time.Date(2026, 11, 27, 6, 34, 54, 0, time.UTC),
	}); err != nil {
		t.Fatalf("PutSyncState(github): %v", err)
	}

	// Add an eligible file AFTER SyncRepo to test status="unindexed" / skip_reason="not_indexed_yet".
	writeFile("docs/unindexed-new.md", "# Fresh File\n\nCreated after snapshot sync.\n")

	return st, search.NewEngine(st), repoDir
}

func TestSearchUX_SnapshotHeaderAndStats(t *testing.T) {
	_, eng, _ := openSearchUXFixture(t)

	resp, err := eng.SearchCode(context.Background(), search.CodeOptions{
		Query:            "orientation holonomy",
		TopK:             2,
		MaxChunksPerFile: 1,
	})
	if err != nil {
		t.Fatalf("SearchCode: %v", err)
	}
	if resp.Snapshot == nil {
		t.Fatal("expected Snapshot header on SearchCode response")
	}
	if resp.Snapshot.Repo != "snissn/physics" {
		t.Fatalf("Snapshot.Repo=%q want snissn/physics", resp.Snapshot.Repo)
	}
	if resp.Snapshot.IndexedHeadSHA != "aa4af67ddf264cdf32cddfbae1849f821b852eb1" {
		t.Fatalf("Snapshot.IndexedHeadSHA=%q mismatch", resp.Snapshot.IndexedHeadSHA)
	}
	if resp.Snapshot.RepoSyncedAt == "" || resp.Snapshot.GitHubSyncedAt == "" {
		t.Fatalf("expected non-empty sync timestamps in Snapshot=%+v", resp.Snapshot)
	}
	if resp.Stats == nil {
		t.Fatal("expected Stats on SearchCode response")
	}
	if resp.Stats.ReturnedHits != len(resp.Hits) || resp.Stats.UniqueParents != 2 {
		t.Fatalf("unexpected Stats=%+v for %d hits", resp.Stats, len(resp.Hits))
	}
	if !resp.Stats.Truncated {
		t.Fatalf("expected Truncated=true when TopK=2 on >2 matching files, Stats=%+v", resp.Stats)
	}

	// Unified search also attaches Snapshot and Stats.
	uResp, err := eng.SearchUnified(context.Background(), search.UnifiedOptions{
		Query: "orientation",
		TopK:  3,
	})
	if err != nil {
		t.Fatalf("SearchUnified: %v", err)
	}
	if uResp.Snapshot == nil || uResp.Snapshot.Repo != "snissn/physics" || uResp.Stats == nil {
		t.Fatalf("expected Snapshot and Stats on SearchUnified, got snap=%+v stats=%+v", uResp.Snapshot, uResp.Stats)
	}
}

func TestSearchUX_PhraseProvenanceAndFilters(t *testing.T) {
	_, eng, _ := openSearchUXFixture(t)

	// Default tokenized phrase search returns exact, slash, wrap, mirror, AND path-only,
	// with match_fields, match_line, and match_excerpt populated.
	allResp, err := eng.PhraseSearch(context.Background(), search.PhraseOptions{
		Phrase:       "orientation holonomy",
		Collection:   "repo",
		TopK:         20,
		MaxPerParent: 1,
	})
	if err != nil {
		t.Fatalf("PhraseSearch default: %v", err)
	}
	if allResp.Snapshot == nil || allResp.Stats == nil {
		t.Fatalf("missing snapshot/stats on PhraseSearch: snap=%+v stats=%+v", allResp.Snapshot, allResp.Stats)
	}
	byPath := make(map[string]search.Hit, len(allResp.Hits))
	for _, h := range allResp.Hits {
		byPath[h.Path] = h
	}
	if h, ok := byPath["docs/slash.md"]; !ok {
		t.Fatalf("expected docs/slash.md in tokenized phrase hits, got %v", byPath)
	} else {
		if h.MatchLine != 3 || h.MatchEndLine != 3 {
			t.Fatalf("docs/slash.md MatchLine=%d..%d want 3..3", h.MatchLine, h.MatchEndLine)
		}
		if h.MatchExcerpt != "orientation/holonomy" {
			t.Fatalf("docs/slash.md MatchExcerpt=%q want orientation/holonomy", h.MatchExcerpt)
		}
		if !strings.Contains(h.Snippet, "**orientation/holonomy**") {
			t.Fatalf("docs/slash.md snippet did not center on verified span: %q", h.Snippet)
		}
	}
	if h, ok := byPath["docs/wrap.md"]; !ok {
		t.Fatalf("expected docs/wrap.md in tokenized phrase hits")
	} else if h.MatchLine != 3 || h.MatchEndLine != 4 {
		t.Fatalf("docs/wrap.md MatchLine=%d..%d want 3..4", h.MatchLine, h.MatchEndLine)
	}
	if h, ok := byPath["docs/orientation-holonomy/path-only.md"]; !ok {
		t.Fatalf("expected path-only hit in default tokenized phrase search")
	} else if len(h.MatchFields) != 1 || h.MatchFields[0] != "path" {
		t.Fatalf("path-only MatchFields=%v want [path]", h.MatchFields)
	}

	// body_only=true excludes path-only match while keeping slash & wrap body matches.
	bodyResp, err := eng.PhraseSearch(context.Background(), search.PhraseOptions{
		Phrase:       "orientation holonomy",
		Collection:   "repo",
		BodyOnly:     true,
		TopK:         20,
		MaxPerParent: 1,
	})
	if err != nil {
		t.Fatalf("PhraseSearch body_only: %v", err)
	}
	for _, h := range bodyResp.Hits {
		if h.Path == "docs/orientation-holonomy/path-only.md" {
			t.Fatalf("body_only=true should have excluded path-only hit")
		}
	}
	if bodyResp.Stats.OmittedByPostFilter == 0 {
		t.Fatalf("expected OmittedByPostFilter > 0 for body_only, stats=%+v", bodyResp.Stats)
	}

	// exact_literal=true + body_only=true + dedupe_content=true keeps only the
	// canonical single-line literal hit and records its mirror in DuplicatePaths.
	litResp, err := eng.PhraseSearch(context.Background(), search.PhraseOptions{
		Phrase:        "orientation holonomy",
		Collection:    "repo",
		BodyOnly:      true,
		ExactLiteral:  true,
		DedupeContent: true,
		TopK:          20,
		MaxPerParent:  1,
	})
	if err != nil {
		t.Fatalf("PhraseSearch exact_literal+dedupe: %v", err)
	}
	if len(litResp.Hits) != 1 {
		t.Fatalf("expected 1 deduplicated exact-literal hit, got %d: %+v", len(litResp.Hits), litResp.Hits)
	}
	got := litResp.Hits[0]
	if got.MatchExcerpt != "orientation holonomy" || got.MatchLine != 3 || got.MatchEndLine != 3 {
		t.Fatalf("unexpected exact-literal provenance: excerpt=%q lines=%d..%d", got.MatchExcerpt, got.MatchLine, got.MatchEndLine)
	}
	if len(got.DuplicatePaths) != 1 {
		t.Fatalf("expected 1 collapsed duplicate path, got %v", got.DuplicatePaths)
	}
}

func TestSearchUX_GetFileContextSkipReasonsAndMCP(t *testing.T) {
	st, eng, _ := openSearchUXFixture(t)

	cases := []struct {
		path           string
		wantStatus     string
		wantSkipReason string
		wantChunks     int
	}{
		{path: "docs/exact.md", wantStatus: "indexed", wantSkipReason: "", wantChunks: 1},
		{path: "data/br_medium.json", wantStatus: "excluded", wantSkipReason: "excluded_extension", wantChunks: 0},
		{path: "data/blob.txt", wantStatus: "excluded", wantSkipReason: "empty_or_binary", wantChunks: 0},
		{path: "data/big.md", wantStatus: "excluded", wantSkipReason: "too_large", wantChunks: 0},
		{path: "docs/unindexed-new.md", wantStatus: "unindexed", wantSkipReason: "not_indexed_yet", wantChunks: 0},
		{path: "docs/does-not-exist.md", wantStatus: "not_found", wantSkipReason: "not_found", wantChunks: 0},
		{path: "../outside.md", wantStatus: "excluded", wantSkipReason: "invalid_path", wantChunks: 0},
	}

	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			res, err := eng.GetFileContextDetailed(tc.path, -1, 0, 0)
			if err != nil {
				t.Fatalf("GetFileContextDetailed(%q): %v", tc.path, err)
			}
			if res.Status != tc.wantStatus || res.SkipReason != tc.wantSkipReason || len(res.Chunks) != tc.wantChunks {
				t.Fatalf("path=%q got status=%q skip=%q chunks=%d (detail=%q); want status=%q skip=%q chunks=%d",
					tc.path, res.Status, res.SkipReason, len(res.Chunks), res.Detail,
					tc.wantStatus, tc.wantSkipReason, tc.wantChunks)
			}
			if res.Snapshot == nil || res.Snapshot.Repo != "snissn/physics" {
				t.Fatalf("expected Snapshot header on GetFileContextDetailed, got %+v", res.Snapshot)
			}
		})
	}

	// Verify MCP JSON-RPC get_file_context exposes the structured status/skip_reason/snapshot.
	srv := mcpserver.New(st, nil)
	req := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_file_context","arguments":{"path":"data/br_medium.json"}}}`
	rawResp, err := srv.HandleMessage(context.Background(), []byte(req))
	if err != nil {
		t.Fatalf("HandleMessage: %v", err)
	}
	var rpc struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rawResp, &rpc); err != nil {
		t.Fatalf("unmarshal rpc: %v", err)
	}
	if rpc.Result.IsError || len(rpc.Result.Content) == 0 {
		t.Fatalf("unexpected MCP error/empty result: %s", string(rawResp))
	}
	var fc search.FileContextResponse
	if err := json.Unmarshal([]byte(rpc.Result.Content[0].Text), &fc); err != nil {
		t.Fatalf("unmarshal FileContextResponse: %v", err)
	}
	if fc.Status != "excluded" || fc.SkipReason != "excluded_extension" || fc.Snapshot == nil || fc.Snapshot.IndexedHeadSHA == "" {
		t.Fatalf("unexpected MCP get_file_context payload: %+v", fc)
	}
	_ = bytes.NewReader(nil)
}
