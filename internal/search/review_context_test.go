package search_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/tree-db/treedb-repo-mcp/internal/config"
	"github.com/tree-db/treedb-repo-mcp/internal/ingest"
	"github.com/tree-db/treedb-repo-mcp/internal/search"
	"github.com/tree-db/treedb-repo-mcp/internal/store"
)

func TestReviewContext_DiffSymbolsUntouchedCallersAndBaseRefNeqIndexed(t *testing.T) {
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

	// Commit 1: baseSHA
	writeFile("core.go", `package demo

func Compute(x int) int {
	return helperA(x)
}

func helperA(x int) int {
	return x + 1
}

func helperB(x int) int {
	return x * 2
}

func Obsolete() int {
	return 7
}

func Unchanged() int {
	return 42
}
`)
	writeFile("caller_prod.go", `package demo

func ProdEntry(x int) int {
	return Compute(x)
}

func TopEntry(x int) int {
	return ProdEntry(x)
}

func LegacyCaller() int {
	return Obsolete()
}
`)
	writeFile("caller_touched.go", `package demo

func TouchedCaller(x int) int {
	return Compute(x)
}
`)
	writeFile("core_test.go", `package demo

import "testing"

func TestComputeUntouched(t *testing.T) {
	if Compute(2) == 0 {
		t.Fatal("zero")
	}
}
`)
	writeFile("touched_test.go", `package demo

import "testing"

func TestComputeTouched(t *testing.T) {
	if Compute(3) == 0 {
		t.Fatal("zero")
	}
}
`)
	runGitCommit(t, repoDir, "add", ".")
	runGitCommit(t, repoDir, "commit", "-m", "base commit")
	baseSHA := runGitCommit(t, repoDir, "rev-parse", "HEAD")

	// Commit 2: indexedSHA (different from baseSHA!)
	writeFile("mid.go", `package demo

func MidStep() int {
	return Unchanged()
}
`)
	runGitCommit(t, repoDir, "add", ".")
	runGitCommit(t, repoDir, "commit", "-m", "intermediate indexed commit")
	indexedSHA := runGitCommit(t, repoDir, "rev-parse", "HEAD")

	// Index TreeDB at indexedSHA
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

	// Commit 3: PR head commit on feature branch (NOT re-indexed in TreeDB)
	runGitCommit(t, repoDir, "checkout", "-b", "feat/pr-review")
	writeFile("core.go", `package demo

func Compute(x int, scale int) int {
	return helperB(x) * scale
}

func helperA(x int) int {
	return x + 1
}

func helperB(x int) int {
	return x * 2
}

func NewFeature(v int) int {
	return helperB(v)
}

func Unchanged() int {
	return 42
}
`)
	writeFile("caller_touched.go", `package demo

func TouchedCaller(x int) int {
	return Compute(x, 2)
}
`)
	writeFile("touched_test.go", `package demo

import "testing"

func TestComputeTouched(t *testing.T) {
	if Compute(3, 2) == 0 {
		t.Fatal("zero")
	}
}
`)
	writeFile("added.go", `package demo

func FreshAdded() int {
	return helperB(10)
}
`)
	runGitCommit(t, repoDir, "add", ".")
	runGitCommit(t, repoDir, "commit", "-m", "pr changes: change Compute sig/callee, remove Obsolete, add NewFeature & added.go")
	headSHA := runGitCommit(t, repoDir, "rev-parse", "HEAD")

	// Switch working tree back to main so review_context proves zero working-tree reliance/mutation.
	runGitCommit(t, repoDir, "checkout", "main")

	eng := search.NewEngine(st)
	ctx := context.Background()

	// A. BaseRef == baseSHA (!= indexedSHA), Ref == headSHA
	res, err := eng.ReviewContext(ctx, search.ReviewContextOptions{
		BaseRef: baseSHA,
		Ref:     headSHA,
	})
	if err != nil {
		t.Fatalf("ReviewContext(baseSHA..headSHA): %v", err)
	}

	if res.Snapshot == nil {
		t.Fatalf("expected non-nil snapshot")
	}
	if res.Snapshot.VerifiedCommit != headSHA {
		t.Fatalf("expected verified_commit=%s, got %s", headSHA, res.Snapshot.VerifiedCommit)
	}
	if res.Snapshot.BaseCommit != baseSHA {
		t.Fatalf("expected base_commit=%s, got %s", baseSHA, res.Snapshot.BaseCommit)
	}
	if res.Snapshot.IndexedCommit != indexedSHA {
		t.Fatalf("expected indexed_commit=%s, got %s", indexedSHA, res.Snapshot.IndexedCommit)
	}
	if res.Snapshot.Drift {
		t.Fatalf("expected drift=false, got true")
	}
	if res.Snapshot.OverlayFiles < 4 {
		t.Fatalf("expected overlay_files >= 4, got %d", res.Snapshot.OverlayFiles)
	}

	// Verify explicit "drift":false in JSON wire output and compact size (< 30 KB).
	wire, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal review_context: %v", err)
	}
	if !strings.Contains(string(wire), `"drift":false`) {
		t.Fatalf("expected explicit drift:false on wire, got: %s", string(wire))
	}
	if len(wire) >= 30000 {
		t.Fatalf("expected compact JSON < 30KB, got %d B", len(wire))
	}

	// Check changed_files (sorted, accurate statuses & hunks)
	fileByPath := make(map[string]search.ChangedFileSummary, len(res.ChangedFiles))
	for i, cf := range res.ChangedFiles {
		fileByPath[cf.Path] = cf
		if i > 0 && res.ChangedFiles[i-1].Path >= cf.Path {
			t.Fatalf("changed_files not sorted: %+v", res.ChangedFiles)
		}
	}
	for _, want := range []struct {
		path   string
		status string
	}{
		{"added.go", "A"},
		{"caller_touched.go", "M"},
		{"core.go", "M"},
		{"mid.go", "A"},
		{"touched_test.go", "M"},
	} {
		cf, ok := fileByPath[want.path]
		if !ok {
			t.Fatalf("missing changed file %q in %+v", want.path, res.ChangedFiles)
		}
		if cf.Status != want.status {
			t.Fatalf("changed file %q status=%q, want %q", want.path, cf.Status, want.status)
		}
		if cf.AddedLines == 0 && cf.DeletedLines == 0 {
			t.Fatalf("expected non-zero line stats for %q: %+v", want.path, cf)
		}
		if len(cf.Hunks) == 0 {
			t.Fatalf("expected non-empty hunks for %q: %+v", want.path, cf)
		}
	}

	// Check changed_symbols
	symByName := make(map[string]search.ChangedSymbolDelta, len(res.ChangedSymbols))
	for _, cs := range res.ChangedSymbols {
		symByName[cs.Path+":"+cs.Name] = cs
	}
	comp, ok := symByName["core.go:Compute"]
	if !ok {
		t.Fatalf("missing core.go:Compute in changed_symbols: %+v", res.ChangedSymbols)
	}
	if comp.ChangeKind != "modified" || !comp.SignatureChanged {
		t.Fatalf("expected Compute modified+signature_changed=true, got %+v", comp)
	}
	if !strings.Contains(comp.BaseSig, "Compute(x int)") || !strings.Contains(comp.HeadSig, "Compute(x int, scale int)") {
		t.Fatalf("unexpected Compute base/head sigs: base=%q head=%q", comp.BaseSig, comp.HeadSig)
	}
	if !slices.Contains(comp.AddedCallees, "helperB") || !slices.Contains(comp.RemovedCallees, "helperA") {
		t.Fatalf("expected Compute added_callees=[helperB] removed_callees=[helperA], got added=%v removed=%v", comp.AddedCallees, comp.RemovedCallees)
	}

	obs, ok := symByName["core.go:Obsolete"]
	if !ok || obs.ChangeKind != "removed" {
		t.Fatalf("expected core.go:Obsolete change_kind=removed, got %+v (ok=%v)", obs, ok)
	}
	if nf, ok := symByName["core.go:NewFeature"]; !ok || nf.ChangeKind != "added" {
		t.Fatalf("expected core.go:NewFeature change_kind=added, got %+v (ok=%v)", nf, ok)
	}
	if fa, ok := symByName["added.go:FreshAdded"]; !ok || fa.ChangeKind != "added" || !slices.Contains(fa.AddedCallees, "helperB") {
		t.Fatalf("expected added.go:FreshAdded added with callee helperB, got %+v (ok=%v)", fa, ok)
	}
	if _, bad := symByName["core.go:Unchanged"]; bad {
		t.Fatalf("expected core.go:Unchanged to be omitted from changed_symbols, got %+v", res.ChangedSymbols)
	}

	// Check impact: untouched_callers and untouched_test_files
	if res.Impact == nil {
		t.Fatalf("expected non-nil impact")
	}
	if res.Impact.Depth != 2 {
		t.Fatalf("expected depth=2, got %d", res.Impact.Depth)
	}
	foundProdEntry := -1
	foundLegacyCaller := -1
	foundTopEntry := -1
	for i, uc := range res.Impact.UntouchedCallers {
		if uc.Path == "caller_touched.go" || uc.Path == "core.go" || uc.Path == "touched_test.go" || uc.Path == "core_test.go" {
			t.Fatalf("unexpected path in untouched_callers: %+v", uc)
		}
		switch uc.CallerName {
		case "ProdEntry":
			foundProdEntry = i
			if uc.Hop != 1 || !uc.TargetSigChanged || uc.TargetSymbol != "Compute" {
				t.Fatalf("unexpected ProdEntry caller hit: %+v", uc)
			}
		case "LegacyCaller":
			foundLegacyCaller = i
			if uc.Hop != 1 || uc.TargetChangeKind != "removed" || uc.TargetSymbol != "Obsolete" {
				t.Fatalf("unexpected LegacyCaller hit: %+v", uc)
			}
		case "TopEntry":
			foundTopEntry = i
			if uc.Hop != 2 {
				t.Fatalf("unexpected TopEntry hop: %+v", uc)
			}
		}
	}
	if foundProdEntry < 0 || foundLegacyCaller < 0 || foundTopEntry < 0 {
		t.Fatalf("missing expected untouched_callers (ProdEntry=%d LegacyCaller=%d TopEntry=%d): %+v",
			foundProdEntry, foundLegacyCaller, foundTopEntry, res.Impact.UntouchedCallers)
	}
	// Ranking: hop 1 signature_changed (ProdEntry) before hop 1 non-sig-changed (LegacyCaller) before hop 2 (TopEntry).
	if !(foundProdEntry < foundLegacyCaller && foundLegacyCaller < foundTopEntry) {
		t.Fatalf("unexpected caller ranking: ProdEntry=%d LegacyCaller=%d TopEntry=%d (%+v)",
			foundProdEntry, foundLegacyCaller, foundTopEntry, res.Impact.UntouchedCallers)
	}
	if res.Impact.ByDepthCounts["1"] < 2 || res.Impact.ByDepthCounts["2"] < 1 {
		t.Fatalf("unexpected by_depth_counts: %+v", res.Impact.ByDepthCounts)
	}
	if !slices.Contains(res.Impact.UntouchedTestFiles, "core_test.go") {
		t.Fatalf("expected core_test.go in untouched_test_files, got %v", res.Impact.UntouchedTestFiles)
	}
	if slices.Contains(res.Impact.UntouchedTestFiles, "touched_test.go") {
		t.Fatalf("touched_test.go must NOT appear in untouched_test_files, got %v", res.Impact.UntouchedTestFiles)
	}

	// B. Default BaseRef (empty -> defaults to indexedSHA, so mid.go is NOT in changed_files)
	defRes, err := eng.ReviewContext(ctx, search.ReviewContextOptions{
		Ref: headSHA,
	})
	if err != nil {
		t.Fatalf("ReviewContext(default BaseRef): %v", err)
	}
	if defRes.Snapshot.BaseCommit != indexedSHA || defRes.Snapshot.IndexedCommit != "" {
		t.Fatalf("unexpected default base snapshot: %+v", defRes.Snapshot)
	}
	for _, cf := range defRes.ChangedFiles {
		if cf.Path == "mid.go" {
			t.Fatalf("expected mid.go excluded when BaseRef defaults to indexedSHA")
		}
	}

	// C. Depth=1 and IncludeTests=false
	noTests := false
	d1Res, err := eng.ReviewContext(ctx, search.ReviewContextOptions{
		BaseRef:      baseSHA,
		Ref:          headSHA,
		Depth:        1,
		IncludeTests: &noTests,
	})
	if err != nil {
		t.Fatalf("ReviewContext(depth=1, include_tests=false): %v", err)
	}
	if len(d1Res.Impact.UntouchedTestFiles) != 0 {
		t.Fatalf("expected empty untouched_test_files when include_tests=false, got %v", d1Res.Impact.UntouchedTestFiles)
	}
	for _, uc := range d1Res.Impact.UntouchedCallers {
		if uc.Hop > 1 {
			t.Fatalf("expected only hop 1 callers when depth=1, got %+v", uc)
		}
	}

	// D. MaxCallers truncation cap
	capRes, err := eng.ReviewContext(ctx, search.ReviewContextOptions{
		BaseRef:    baseSHA,
		Ref:        headSHA,
		MaxCallers: 1,
	})
	if err != nil {
		t.Fatalf("ReviewContext(max_callers=1): %v", err)
	}
	if len(capRes.Impact.UntouchedCallers) != 1 || !capRes.Impact.Truncated {
		t.Fatalf("expected 1 caller and truncated=true, got len=%d truncated=%v", len(capRes.Impact.UntouchedCallers), capRes.Impact.Truncated)
	}

	// E. Same commit (base == head) returns clean empty diff
	sameRes, err := eng.ReviewContext(ctx, search.ReviewContextOptions{
		BaseRef: indexedSHA,
		Ref:     indexedSHA,
	})
	if err != nil {
		t.Fatalf("ReviewContext(same commit): %v", err)
	}
	if len(sameRes.ChangedFiles) != 0 || sameRes.Snapshot.Drift {
		t.Fatalf("expected empty diff for same commit, got %+v", sameRes)
	}
}

func TestReviewContext_RenameAndDelete(t *testing.T) {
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

	writeFile("old_service.go", `package svc

func Process(a int) int {
	return a + 1
}

func HelperStable() int {
	x := 3
	y := 6
	z := x + y
	return z
}
`)
	writeFile("to_delete.go", `package svc

func DroppedAPI() string {
	return "bye"
}
`)
	writeFile("consumer.go", `package svc

func UseAll() int {
	_ = DroppedAPI()
	return Process(5)
}
`)
	runGitCommit(t, repoDir, "add", ".")
	runGitCommit(t, repoDir, "commit", "-m", "initial")
	baseSHA := runGitCommit(t, repoDir, "rev-parse", "HEAD")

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

	runGitCommit(t, repoDir, "checkout", "-b", "feat/rename-delete")
	runGitCommit(t, repoDir, "mv", "old_service.go", "new_service.go")
	writeFile("new_service.go", `package svc

func Process(a int, b int) int {
	return a + b
}

func HelperStable() int {
	x := 3
	y := 6
	z := x + y
	return z
}
`)
	if err := os.Remove(filepath.Join(repoDir, "to_delete.go")); err != nil {
		t.Fatal(err)
	}
	runGitCommit(t, repoDir, "add", "-A")
	runGitCommit(t, repoDir, "commit", "-m", "rename service and delete to_delete.go")
	headSHA := runGitCommit(t, repoDir, "rev-parse", "HEAD")
	runGitCommit(t, repoDir, "checkout", "main")

	eng := search.NewEngine(st)
	res, err := eng.ReviewContext(context.Background(), search.ReviewContextOptions{
		BaseRef: baseSHA,
		Ref:     headSHA,
	})
	if err != nil {
		t.Fatalf("ReviewContext(rename+delete): %v", err)
	}

	var sawRename, sawDelete bool
	for _, cf := range res.ChangedFiles {
		if cf.Path == "new_service.go" && cf.Status == "R" && cf.OldPath == "old_service.go" {
			sawRename = true
		}
		if cf.Path == "to_delete.go" && cf.Status == "D" {
			sawDelete = true
		}
	}
	if !sawRename || !sawDelete {
		t.Fatalf("expected rename and delete in changed_files (sawRename=%v sawDelete=%v): %+v", sawRename, sawDelete, res.ChangedFiles)
	}

	var sawProcessSig, sawDroppedRemoved bool
	for _, cs := range res.ChangedSymbols {
		if cs.Name == "Process" && cs.Path == "new_service.go" && cs.SignatureChanged {
			sawProcessSig = true
		}
		if cs.Name == "DroppedAPI" && cs.Path == "to_delete.go" && cs.ChangeKind == "removed" {
			sawDroppedRemoved = true
		}
	}
	if !sawProcessSig || !sawDroppedRemoved {
		t.Fatalf("expected Process sig change and DroppedAPI removed (proc=%v dropped=%v): %+v", sawProcessSig, sawDroppedRemoved, res.ChangedSymbols)
	}
	if res.Impact == nil || len(res.Impact.UntouchedCallers) < 2 {
		t.Fatalf("expected untouched callers in consumer.go for both Process and DroppedAPI, got %+v", res.Impact)
	}
}

func TestReviewContext_FailClosedValidation(t *testing.T) {
	tmp := t.TempDir()
	repoDir := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGitCommit(t, repoDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "a.go"), []byte("package a\nfunc A() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCommit(t, repoDir, "add", ".")
	runGitCommit(t, repoDir, "commit", "-m", "base")
	baseSHA := runGitCommit(t, repoDir, "rev-parse", "HEAD")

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

	eng := search.NewEngine(st)
	ctx := context.Background()

	cases := []struct {
		name string
		opts search.ReviewContextOptions
	}{
		{name: "missing_ref", opts: search.ReviewContextOptions{}},
		{name: "flag_injection_ref", opts: search.ReviewContextOptions{Ref: "--exec=bad"}},
		{name: "flag_injection_base_ref", opts: search.ReviewContextOptions{BaseRef: "-n", Ref: baseSHA}},
		{name: "nonexistent_ref", opts: search.ReviewContextOptions{Ref: "0123456789abcdef0123456789abcdef01234567"}},
		{name: "nonexistent_base_ref", opts: search.ReviewContextOptions{BaseRef: "0123456789abcdef0123456789abcdef01234567", Ref: baseSHA}},
		{name: "negative_depth", opts: search.ReviewContextOptions{Ref: baseSHA, Depth: -1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := eng.ReviewContext(ctx, tc.opts); err == nil {
				t.Fatalf("expected fail-closed error for %s, got nil", tc.name)
			}
		})
	}

	// Exceeding 500 changed files safety bound must fail closed even when ref == indexedSHA.
	runGitCommit(t, repoDir, "checkout", "-b", "feat/huge")
	for i := 0; i < 505; i++ {
		p := filepath.Join(repoDir, fmt.Sprintf("f_%03d.txt", i))
		if err := os.WriteFile(p, []byte("x\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runGitCommit(t, repoDir, "add", ".")
	runGitCommit(t, repoDir, "commit", "-m", "505 files")
	hugeSHA := runGitCommit(t, repoDir, "rev-parse", "HEAD")

	// Re-sync at hugeSHA so overlay itself is fast-path (0 files), proving review_context
	// independently enforces the 500-file bound on baseSHA..hugeSHA!
	if _, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("SyncRepo hugeSHA: %v", err)
	}
	if _, err := eng.ReviewContext(ctx, search.ReviewContextOptions{
		BaseRef: baseSHA,
		Ref:     hugeSHA,
	}); err == nil || !strings.Contains(err.Error(), "exceeds safety limit") {
		t.Fatalf("expected fail-closed safety limit error for >500 changed files, got: %v", err)
	}
}
