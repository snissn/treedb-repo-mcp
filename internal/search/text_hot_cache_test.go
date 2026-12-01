package search

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/ingest"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

func runGitForTextCacheTest(t *testing.T, dir string, args ...string) string {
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

func writeTextCacheFixtureFile(t *testing.T, repoDir, rel, content string) {
	t.Helper()
	full := filepath.Join(repoDir, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func hitIDSet(hits []Hit) []string {
	ids := make([]string, len(hits))
	for i, h := range hits {
		ids[i] = h.ID
	}
	sort.Strings(ids)
	return ids
}

func TestIntersectSortedUint32_TwoPointerAndGalloping(t *testing.T) {
	// Two-pointer path (similar lengths).
	a := []uint32{1, 3, 5, 7, 9, 11}
	b := []uint32{2, 3, 4, 7, 10, 11, 12}
	got := intersectSortedUint32(a, b, nil)
	want := []uint32{3, 7, 11}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("two-pointer mismatch: got %v want %v", got, want)
	}

	// Galloping path (len(big) > 8 * len(small)).
	small := []uint32{0, 17, 100, 999, 1000}
	big := make([]uint32, 1000)
	for i := range big {
		big[i] = uint32(i)
	}
	got = intersectSortedUint32(small, big, got)
	want = []uint32{0, 17, 100, 999}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("galloping mismatch: got %v want %v", got, want)
	}
	// Reversed argument order.
	got = intersectSortedUint32(big, small, got)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("galloping reversed mismatch: got %v want %v", got, want)
	}
	// Empty intersection.
	got = intersectSortedUint32([]uint32{5000, 6000}, big, got)
	if len(got) != 0 {
		t.Fatalf("expected empty intersection, got %v", got)
	}
}

func TestTextHotCache_ParityWithUncachedPhraseSearch(t *testing.T) {
	repoDir := t.TempDir()
	dataDir := t.TempDir()

	writeTextCacheFixtureFile(t, repoDir, "TreeDB/options.go", `package treedb

// Options configures IndexOuterLeavesInValueLog and write behavior.
type Options struct {
	IndexOuterLeavesInValueLog bool
}

func FlushMemtableBatch() error {
	// flush memtable batch safely
	return nil
}
`)
	writeTextCacheFixtureFile(t, repoDir, "TreeDB/slop_case.go", `package treedb

// flush active memtable write batch with slop gap
func SlopTarget() {
	_ = "IndexOuterLeavesInValueLog"
}
`)
	// Multi-chunk file to exercise MaxPerParent.
	var bigBuf strings.Builder
	bigBuf.WriteString("package treedb\n\n")
	for i := 0; i < 6; i++ {
		fmt.Fprintf(&bigBuf, "// Chunk %d mentions IndexOuterLeavesInValueLog explicitly.\nfunc Fn%d() string {\n", i, i)
		for j := 0; j < 45; j++ {
			fmt.Fprintf(&bigBuf, "\t_ = %d // filler line for chunking %d\n", j, i)
		}
		bigBuf.WriteString("\treturn \"IndexOuterLeavesInValueLog\"\n}\n\n")
	}
	writeTextCacheFixtureFile(t, repoDir, "TreeDB/multi_chunk.go", bigBuf.String())

	// Path-only match (not in body) to test BodyOnly.
	writeTextCacheFixtureFile(t, repoDir, "docs/unique_path_sentinel.md", `# Documentation

This file body does not contain the filename phrase.
`)

	// Verbatim duplicate files to test DedupeContent.
	dupBody := "package mirror\n\n// verbatim duplicate beacon phrase\nfunc MirrorFn() {}\n"
	writeTextCacheFixtureFile(t, repoDir, "pkg/original.go", dupBody)
	writeTextCacheFixtureFile(t, repoDir, "pkg/copy_mirror.go", dupBody)

	// Cross-line tokens that match tokenized phrase but NOT ExactLiteral.
	writeTextCacheFixtureFile(t, repoDir, "pkg/crossline.go", `package pkg

// alpha
// beta
func CrossLine() {}
`)
	writeTextCacheFixtureFile(t, repoDir, "pkg/singleline.go", `package pkg

// alpha beta on one line
func SingleLine() {}
`)

	runGitForTextCacheTest(t, repoDir, "init", "-b", "main")
	runGitForTextCacheTest(t, repoDir, "add", ".")
	runGitForTextCacheTest(t, repoDir, "commit", "-m", "initial fixture")

	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = dataDir
	cfg.DisableGitHub = true

	st, err := store.Open(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	if _, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("SyncRepo: %v", err)
	}

	uncached := NewEngine(st)
	cached := NewEngine(st)
	cached.EnableTextCache()

	cases := []struct {
		name string
		opts PhraseOptions
	}{
		{
			name: "single_term",
			opts: PhraseOptions{Phrase: "SlopTarget", TopK: 10},
		},
		{
			name: "camelcase_identifier",
			opts: PhraseOptions{Phrase: "IndexOuterLeavesInValueLog", TopK: 20, MaxPerParent: 4},
		},
		{
			name: "multi_word_exact",
			opts: PhraseOptions{Phrase: "flush memtable batch", TopK: 10},
		},
		{
			name: "multi_word_with_slop",
			opts: PhraseOptions{Phrase: "flush memtable batch", Slop: 2, TopK: 10},
		},
		{
			name: "exact_literal_excludes_crossline",
			opts: PhraseOptions{Phrase: "alpha beta", ExactLiteral: true, TopK: 10},
		},
		{
			name: "tokenized_includes_crossline",
			opts: PhraseOptions{Phrase: "alpha beta", ExactLiteral: false, TopK: 10},
		},
		{
			name: "path_match_allowed",
			opts: PhraseOptions{Phrase: "unique path sentinel", BodyOnly: false, TopK: 10},
		},
		{
			name: "body_only_excludes_path_match",
			opts: PhraseOptions{Phrase: "unique path sentinel", BodyOnly: true, TopK: 10},
		},
		{
			name: "top_dir_filter",
			opts: PhraseOptions{Phrase: "IndexOuterLeavesInValueLog", TopDir: "TreeDB", TopK: 10},
		},
		{
			name: "ext_filter",
			opts: PhraseOptions{Phrase: "unique path sentinel", Ext: ".md", TopK: 10},
		},
		{
			name: "ext_filter_excludes_go",
			opts: PhraseOptions{Phrase: "IndexOuterLeavesInValueLog", Ext: "md", TopK: 10},
		},
		{
			name: "max_per_parent_cap",
			opts: PhraseOptions{Phrase: "IndexOuterLeavesInValueLog", MaxPerParent: 1, TopK: 10},
		},
		{
			name: "dedupe_content_enabled",
			opts: PhraseOptions{Phrase: "verbatim duplicate beacon phrase", DedupeContent: true, TopK: 10},
		},
		{
			name: "dedupe_content_disabled",
			opts: PhraseOptions{Phrase: "verbatim duplicate beacon phrase", DedupeContent: false, TopK: 10},
		},
		{
			name: "missing_term_zero_hits",
			opts: PhraseOptions{Phrase: "nonexistent_term_xyz_999", TopK: 10},
		},
		{
			name: "explain_falls_back_to_treedb",
			opts: PhraseOptions{Phrase: "IndexOuterLeavesInValueLog", Explain: true, TopK: 5},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, err := uncached.PhraseSearch(ctx, tc.opts)
			if err != nil {
				t.Fatalf("uncached PhraseSearch: %v", err)
			}
			got, err := cached.PhraseSearch(ctx, tc.opts)
			if err != nil {
				t.Fatalf("cached PhraseSearch: %v", err)
			}

			// Verify same set of matched document IDs (when not capped below total matches
			// where tie-breaking scores might differ slightly, verify same hit count and
			// exact IDs for non-truncated cases).
			if len(got.Hits) != len(want.Hits) {
				t.Fatalf("hit count mismatch: got %d (%v), want %d (%v)", len(got.Hits), hitIDSet(got.Hits), len(want.Hits), hitIDSet(want.Hits))
			}
			if !tc.opts.DedupeContent && tc.opts.MaxPerParent != 1 {
				if !reflect.DeepEqual(hitIDSet(got.Hits), hitIDSet(want.Hits)) {
					t.Fatalf("hit IDs mismatch:\ngot:  %v\nwant: %v", hitIDSet(got.Hits), hitIDSet(want.Hits))
				}
			}
			if tc.opts.DedupeContent && len(got.Hits) == 1 {
				if len(got.Hits[0].DuplicatePaths) != len(want.Hits[0].DuplicatePaths) {
					t.Fatalf("DuplicatePaths mismatch: got %v want %v", got.Hits[0].DuplicatePaths, want.Hits[0].DuplicatePaths)
				}
			}
			if tc.opts.Explain && got.Explain == nil {
				t.Fatalf("expected Explain payload when Explain=true")
			}
			for i, h := range got.Hits {
				if h.Rank != i+1 {
					t.Fatalf("expected Rank=%d, got %d", i+1, h.Rank)
				}
				if h.Source != "repo" {
					t.Fatalf("expected Source=repo, got %q", h.Source)
				}
				if h.Path == "" {
					t.Fatalf("expected non-empty Path on hit %+v", h)
				}
				if h.Snippet == "" {
					t.Fatalf("expected non-empty Snippet on hit %+v", h)
				}
			}
		})
	}

	// Verify second warm query reuses the built cache and body LRU without rebuilding.
	cached.textCacheMu.RLock()
	idx := cached.textCache
	cached.textCacheMu.RUnlock()
	if idx == nil {
		t.Fatalf("expected textCache to be populated after warm queries")
	}
	if idx.docCount == 0 {
		t.Fatalf("expected docCount > 0")
	}
	resWarm, err := cached.PhraseSearch(ctx, PhraseOptions{Phrase: "IndexOuterLeavesInValueLog", TopK: 10})
	if err != nil {
		t.Fatalf("warm repeat PhraseSearch: %v", err)
	}
	if len(resWarm.Hits) == 0 {
		t.Fatalf("expected hits on warm repeat")
	}
}

func TestTextHotCache_RefOverlayModifiedAndDeleted(t *testing.T) {
	repoDir := t.TempDir()
	dataDir := t.TempDir()

	writeTextCacheFixtureFile(t, repoDir, "pkg/keep.go", `package pkg

// shared phrase anchor in keep
func Keep() {}
`)
	writeTextCacheFixtureFile(t, repoDir, "pkg/modify.go", `package pkg

// shared phrase anchor before edit
func Modify() {}
`)
	writeTextCacheFixtureFile(t, repoDir, "pkg/delete_me.go", `package pkg

// shared phrase anchor in deleted file
func DeleteMe() {}
`)

	runGitForTextCacheTest(t, repoDir, "init", "-b", "main")
	runGitForTextCacheTest(t, repoDir, "add", ".")
	runGitForTextCacheTest(t, repoDir, "commit", "-m", "base commit")
	baseSHA := runGitForTextCacheTest(t, repoDir, "rev-parse", "HEAD")

	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = dataDir
	cfg.DisableGitHub = true

	st, err := store.Open(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	if _, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("SyncRepo: %v", err)
	}

	uncached := NewEngine(st)
	cached := NewEngine(st)
	cached.EnableTextCache()

	// Warm the text cache at baseSHA.
	if _, err := cached.PhraseSearch(ctx, PhraseOptions{Phrase: "shared phrase anchor", TopK: 10}); err != nil {
		t.Fatalf("warm PhraseSearch: %v", err)
	}

	// Create commit C2 modifying pkg/modify.go (removing phrase), deleting
	// pkg/delete_me.go, and adding pkg/added.go (with phrase), WITHOUT syncing DB.
	writeTextCacheFixtureFile(t, repoDir, "pkg/modify.go", `package pkg

// completely different comment
func Modify() {}
`)
	if err := os.Remove(filepath.Join(repoDir, "pkg/delete_me.go")); err != nil {
		t.Fatal(err)
	}
	writeTextCacheFixtureFile(t, repoDir, "pkg/added.go", `package pkg

// shared phrase anchor in newly added file
func Added() {}
`)
	runGitForTextCacheTest(t, repoDir, "add", "-A")
	runGitForTextCacheTest(t, repoDir, "commit", "-m", "second commit")
	headSHA := runGitForTextCacheTest(t, repoDir, "rev-parse", "HEAD")

	for _, ref := range []string{baseSHA, headSHA, "HEAD"} {
		t.Run("ref_"+ref[:min(len(ref), 8)], func(t *testing.T) {
			opts := PhraseOptions{Phrase: "shared phrase anchor", Ref: ref, TopK: 10}
			want, err := uncached.PhraseSearch(ctx, opts)
			if err != nil {
				t.Fatalf("uncached ref=%s: %v", ref, err)
			}
			got, err := cached.PhraseSearch(ctx, opts)
			if err != nil {
				t.Fatalf("cached ref=%s: %v", ref, err)
			}
			wantPaths := make([]string, len(want.Hits))
			for i, h := range want.Hits {
				wantPaths[i] = h.Path
			}
			gotPaths := make([]string, len(got.Hits))
			for i, h := range got.Hits {
				gotPaths[i] = h.Path
			}
			sort.Strings(wantPaths)
			sort.Strings(gotPaths)
			if !reflect.DeepEqual(gotPaths, wantPaths) {
				t.Fatalf("ref=%s paths mismatch: got %v want %v", ref, gotPaths, wantPaths)
			}
			if ref == headSHA || ref == "HEAD" {
				expected := []string{"pkg/added.go", "pkg/keep.go"}
				if !reflect.DeepEqual(gotPaths, expected) {
					t.Fatalf("expected %v at HEAD, got %v", expected, gotPaths)
				}
			}
		})
	}
}

func TestTextHotCache_StaleWatermarkFallbackAndNoopRefresh(t *testing.T) {
	repoDir := t.TempDir()
	dataDir := t.TempDir()

	writeTextCacheFixtureFile(t, repoDir, "pkg/state.go", `package pkg

// watermark phrase token
func StateC1() {}
`)
	runGitForTextCacheTest(t, repoDir, "init", "-b", "main")
	runGitForTextCacheTest(t, repoDir, "add", ".")
	runGitForTextCacheTest(t, repoDir, "commit", "-m", "c1")

	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = dataDir
	cfg.DisableGitHub = true

	st, err := store.Open(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	if _, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("SyncRepo c1: %v", err)
	}

	eng := NewEngine(st)
	eng.EnableTextCache()

	res1, err := eng.PhraseSearch(ctx, PhraseOptions{Phrase: "watermark phrase token", Ref: "HEAD", TopK: 10})
	if err != nil {
		t.Fatalf("initial ref=HEAD PhraseSearch: %v", err)
	}
	if len(res1.Hits) != 1 || !strings.Contains(res1.Hits[0].Snippet, "watermark phrase token") {
		t.Fatalf("expected 1 hit at C1, got %+v", res1.Hits)
	}

	eng.textCacheMu.RLock()
	gen1 := eng.textCache.gen
	eng.textCacheMu.RUnlock()

	// 1. No-op SyncRepo (same HeadSHA, newer SyncedAt) + RefreshTextCacheWatermark
	// must keep the cache warm (same generation) and serve ref=HEAD cleanly.
	statsNoop, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{})
	if err != nil {
		t.Fatalf("no-op SyncRepo: %v", err)
	}
	if statsNoop.FilesIndexed != 0 || statsNoop.FilesDeleted != 0 {
		t.Fatalf("expected no-op sync, got %+v", statsNoop)
	}
	recNoop, ok, err := st.GetSyncState("repo")
	if err != nil || !ok {
		t.Fatalf("GetSyncState after no-op: ok=%v err=%v", ok, err)
	}
	eng.RefreshTextCacheWatermark(recNoop.HeadSHA, recNoop.SyncedAt)

	eng.textCacheMu.RLock()
	if eng.textCache == nil || eng.textCache.gen != gen1 || !eng.textCache.baseSyncedAt.Equal(recNoop.SyncedAt) {
		eng.textCacheMu.RUnlock()
		t.Fatalf("expected warm cache with refreshed SyncedAt and unchanged gen")
	}
	eng.textCacheMu.RUnlock()

	resNoop, err := eng.PhraseSearch(ctx, PhraseOptions{Phrase: "watermark phrase token", Ref: "HEAD", TopK: 10})
	if err != nil {
		t.Fatalf("post-noop ref=HEAD PhraseSearch: %v", err)
	}
	if len(resNoop.Hits) != 1 {
		t.Fatalf("expected 1 hit after no-op refresh, got %+v", resNoop.Hits)
	}

	// 2. Advance repo to C2 and sync DB WITHOUT invalidating eng's text cache.
	// A ref=HEAD query MUST detect watermark mismatch and fall back cleanly to
	// TreeDB, returning C2's result (0 hits for removed phrase, 1 hit for new).
	writeTextCacheFixtureFile(t, repoDir, "pkg/state.go", `package pkg

// replaced c2 phrase token
func StateC2() {}
`)
	runGitForTextCacheTest(t, repoDir, "add", ".")
	runGitForTextCacheTest(t, repoDir, "commit", "-m", "c2")
	if _, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("SyncRepo c2: %v", err)
	}

	resC2Old, err := eng.PhraseSearch(ctx, PhraseOptions{Phrase: "watermark phrase token", Ref: "HEAD", TopK: 10})
	if err != nil {
		t.Fatalf("stale-cache ref=HEAD old phrase: %v", err)
	}
	if len(resC2Old.Hits) != 0 {
		t.Fatalf("expected 0 hits via fail-closed fallback at C2, got %+v", resC2Old.Hits)
	}
	resC2New, err := eng.PhraseSearch(ctx, PhraseOptions{Phrase: "replaced c2 phrase token", Ref: "HEAD", TopK: 10})
	if err != nil {
		t.Fatalf("stale-cache ref=HEAD new phrase: %v", err)
	}
	if len(resC2New.Hits) != 1 || resC2New.Hits[0].Path != "pkg/state.go" {
		t.Fatalf("expected 1 hit for C2 phrase via fallback, got %+v", resC2New.Hits)
	}
}

func TestTextHotCache_ConcurrentQueriesAndInvalidationRace(t *testing.T) {
	repoDir := t.TempDir()
	dataDir := t.TempDir()

	for i := 0; i < 8; i++ {
		writeTextCacheFixtureFile(t, repoDir, fmt.Sprintf("pkg/file_%d.go", i), fmt.Sprintf(`package pkg

// IndexOuterLeavesInValueLog concurrent race fixture %d
func RaceFn%d() string {
	return "IndexOuterLeavesInValueLog"
}
`, i, i))
	}
	runGitForTextCacheTest(t, repoDir, "init", "-b", "main")
	runGitForTextCacheTest(t, repoDir, "add", ".")
	runGitForTextCacheTest(t, repoDir, "commit", "-m", "race fixture")

	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = dataDir
	cfg.DisableGitHub = true

	st, err := store.Open(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	if _, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("SyncRepo: %v", err)
	}
	rec, _, err := st.GetSyncState("repo")
	if err != nil {
		t.Fatalf("GetSyncState: %v", err)
	}

	eng := NewEngine(st)
	eng.EnableTextCache()

	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				opts := PhraseOptions{
					Phrase:       "IndexOuterLeavesInValueLog",
					TopK:         10,
					ExactLiteral: i%3 == 0,
					BodyOnly:     i%2 == 0,
				}
				if id%2 == 1 {
					opts.Ref = "HEAD"
				}
				res, err := eng.PhraseSearch(ctx, opts)
				if err != nil {
					errCh <- err
					return
				}
				if len(res.Hits) == 0 {
					errCh <- fmt.Errorf("goroutine %d iter %d: expected hits, got 0", id, i)
					return
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 15; i++ {
			if i%2 == 0 {
				eng.RefreshTextCacheWatermark(rec.HeadSHA, rec.SyncedAt)
			} else {
				eng.InvalidateTextCache()
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent text cache error: %v", err)
	}
}

func TestASCIIFoldHelpers(t *testing.T) {
	if got := indexASCIIFoldBoundary("revalue logging here", "value log"); got != -1 {
		t.Fatalf("expected partial-word match to be rejected, got %d", got)
	}
	if got := indexASCIIFoldBoundary("the Value Log pointer", "value log"); got != 4 {
		t.Fatalf("expected boundary match at 4, got %d", got)
	}
	if got := indexASCIIFoldBoundary("opts.IndexOuterLeavesInValueLog = true", "IndexOuterLeavesInValueLog"); got != 5 {
		t.Fatalf("expected compound ident match at 5, got %d", got)
	}
	if got := countASCIIFold("Value value VALUE", "value"); got != 3 {
		t.Fatalf("expected count 3, got %d", got)
	}
}

func TestCompoundIdentNarrowingAndFastPath(t *testing.T) {
	if !isCompoundASCIIIdent("IndexOuterLeavesInValueLog") {
		t.Fatalf("expected IndexOuterLeavesInValueLog to be compound")
	}
	if !isCompoundASCIIIdent("value_log") {
		t.Fatalf("expected value_log to be compound")
	}
	if isCompoundASCIIIdent("plainword") || isCompoundASCIIIdent("a_b") {
		t.Fatalf("unexpected compound ident classification")
	}

	repoDir := t.TempDir()
	dataDir := t.TempDir()

	// Create 20 distractor files that contain all 6 subwords separately, plus 1
	// true file containing the compound identifier IndexOuterLeavesInValueLog.
	for i := 0; i < 20; i++ {
		writeTextCacheFixtureFile(t, repoDir, fmt.Sprintf("pkg/distractor_%d.go", i), fmt.Sprintf(`package pkg

// index note %d: outer section talks about leaves stored in a value and log file.
func Distractor%d() {}
`, i, i))
	}
	writeTextCacheFixtureFile(t, repoDir, "pkg/real.go", `package pkg

type Config struct {
	IndexOuterLeavesInValueLog bool
}
`)

	runGitForTextCacheTest(t, repoDir, "init", "-b", "main")
	runGitForTextCacheTest(t, repoDir, "add", ".")
	runGitForTextCacheTest(t, repoDir, "commit", "-m", "compound fixture")

	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataDir = dataDir
	cfg.DisableGitHub = true

	st, err := store.Open(cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ctx := context.Background()
	if _, err := ingest.SyncRepo(ctx, st, ingest.RepoSyncOptions{}); err != nil {
		t.Fatalf("SyncRepo: %v", err)
	}

	eng := NewEngine(st)
	eng.EnableTextCache()

	res, err := eng.PhraseSearch(ctx, PhraseOptions{Phrase: "IndexOuterLeavesInValueLog", TopK: 10})
	if err != nil {
		t.Fatalf("PhraseSearch: %v", err)
	}
	if len(res.Hits) != 1 || res.Hits[0].Path != "pkg/real.go" {
		t.Fatalf("expected 1 hit in pkg/real.go, got %+v", res.Hits)
	}
	// Compound identifier posting list should narrow candidates evaluated to 1
	// (not all 21 docs that contain the 6 subwords).
	if res.Stats == nil || res.Stats.CandidatesEvaluated != 1 {
		t.Fatalf("expected CandidatesEvaluated=1 via compound ident narrowing, got %+v", res.Stats)
	}
}
