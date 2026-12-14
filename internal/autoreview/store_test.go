package autoreview_test

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-repo-mcp/internal/autoreview"
	"github.com/tree-db/treedb-repo-mcp/internal/telemetry"
)

func TestNormalizeRepoPatternAndMatchAllowlist(t *testing.T) {
	normCases := []struct {
		in   string
		want string
	}{
		{"github.com/tree-db/*", "tree-db/*"},
		{"https://github.com/tree-db/*", "tree-db/*"},
		{"http://github.com/Tree-DB/*/", "tree-db/*"},
		{"HTTPS://GitHub.com/Tree-DB/TreeDB.git", "tree-db/treedb"},
		{"tree-db/treedb-repo-mcp.git/", "tree-db/treedb-repo-mcp"},
		{"git@github.com:tree-db/treedb.git", "tree-db/treedb"},
		{"   ", ""},
	}
	for _, tc := range normCases {
		if got := autoreview.NormalizeRepoPattern(tc.in); got != tc.want {
			t.Fatalf("NormalizeRepoPattern(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	for _, pat := range []string{
		"github.com/tree-db/*",
		"https://github.com/tree-db/*",
		"tree-db/*",
	} {
		allow := []string{pat}
		for _, repo := range []string{
			"tree-db/treedb",
			"Tree-DB/treedb-repo-mcp",
			"https://github.com/tree-db/treedb-site.git",
		} {
			if !autoreview.MatchAllowlist(repo, allow, nil) {
				t.Fatalf("MatchAllowlist(%q, %v, nil) = false, want true", repo, allow)
			}
		}
		for _, repo := range []string{
			"other-org/treedb",
			"tree-db-other/treedb",
			"tree-db/nested/extra",
			"",
		} {
			if autoreview.MatchAllowlist(repo, allow, nil) {
				t.Fatalf("MatchAllowlist(%q, %v, nil) = true, want false", repo, allow)
			}
		}
	}

	// Denylist always overrides allowlist.
	allow := []string{"github.com/tree-db/*"}
	deny := []string{"https://github.com/tree-db/treedb-private", "tree-db/scratch-*"}
	if autoreview.MatchAllowlist("tree-db/treedb-private", allow, deny) {
		t.Fatalf("denylist exact match must override allowlist")
	}
	if autoreview.MatchAllowlist("tree-db/scratch-123", allow, deny) {
		t.Fatalf("denylist glob match must override allowlist")
	}
	if !autoreview.MatchAllowlist("tree-db/treedb-repo-mcp", allow, deny) {
		t.Fatalf("non-denied allowlisted repo should match")
	}
	// Empty allowlist never matches.
	if autoreview.MatchAllowlist("tree-db/treedb", nil, nil) {
		t.Fatalf("empty allowlist must return false")
	}
	// Malformed denylist fails closed.
	if autoreview.MatchAllowlist("tree-db/treedb", allow, []string{"tree-db/[bad"}) {
		t.Fatalf("malformed denylist must fail closed")
	}
}

func TestExtractAllowlistOrgs(t *testing.T) {
	allow := []string{
		"github.com/tree-db/*",
		"https://github.com/Tree-DB/treedb-*",
		"snissn/gomap",
		"other-org/app-?",
		"*/*",
		"invalid",
	}
	got := autoreview.ExtractAllowlistOrgs(allow)
	want := []string{"tree-db", "other-org"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ExtractAllowlistOrgs() = %#v, want %#v", got, want)
	}
}

func TestStore_TryClaimConcurrentSingleWinnerAndStaleReclaim(t *testing.T) {
	st, err := autoreview.Open(t.TempDir())
	if err != nil {
		t.Fatalf("autoreview.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	baseTime := time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC)
	const workers = 32
	var winners atomic.Int64
	var claimedIDs sync.Map
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			out, err := st.TryClaim("https://github.com/Tree-DB/treedb-repo-mcp.git", 436, "ABCDEF0123456789abcdef0123456789abcdef01", autoreview.ClaimOptions{
				Mode:    "shadow",
				Runner:  "agy",
				Timeout: 5 * time.Minute,
				Now:     baseTime,
			})
			if err != nil {
				t.Errorf("TryClaim: %v", err)
				return
			}
			if out.Claimed {
				winners.Add(1)
				claimedIDs.Store(out.Record.ID, true)
			}
		}()
	}
	close(start)
	wg.Wait()

	if winners.Load() != 1 {
		t.Fatalf("concurrent TryClaim winners = %d, want exactly 1", winners.Load())
	}

	wantID := "tree-db/treedb-repo-mcp#436@abcdef0123456789abcdef0123456789abcdef01"
	if _, ok := claimedIDs.Load(wantID); !ok {
		t.Fatalf("expected deterministic record ID %q", wantID)
	}

	// Retry before 2*timeout (at +9m, threshold 10m): stays running, NOT reclaimed.
	outBefore, err := st.TryClaim("tree-db/treedb-repo-mcp", 436, "abcdef0123456789abcdef0123456789abcdef01", autoreview.ClaimOptions{
		Timeout: 5 * time.Minute,
		Now:     baseTime.Add(9 * time.Minute),
	})
	if err != nil {
		t.Fatalf("TryClaim before stale threshold: %v", err)
	}
	if outBefore.Claimed || outBefore.StaleReclaimed || outBefore.Record.Status != autoreview.StatusRunning {
		t.Fatalf("expected running non-stale record, got %+v", outBefore)
	}

	// Retry after 2*timeout (at +10m1s): transitions running -> failed (stale_reclaimed: true)
	// and does NOT blindly claim/re-run.
	outStale, err := st.TryClaim("tree-db/treedb-repo-mcp", 436, "abcdef0123456789abcdef0123456789abcdef01", autoreview.ClaimOptions{
		Timeout: 5 * time.Minute,
		Now:     baseTime.Add(10*time.Minute + time.Second),
	})
	if err != nil {
		t.Fatalf("TryClaim after stale threshold: %v", err)
	}
	if outStale.Claimed {
		t.Fatalf("stale reclamation must NOT blindly claim for re-run: %+v", outStale)
	}
	if !outStale.StaleReclaimed || !outStale.Record.StaleReclaimed || outStale.Record.Status != autoreview.StatusFailed {
		t.Fatalf("expected failed + stale_reclaimed=true, got %+v", outStale)
	}

	// Subsequent TryClaim observes the failed record without re-claiming.
	outAfter, err := st.TryClaim("tree-db/treedb-repo-mcp", 436, "abcdef0123456789abcdef0123456789abcdef01", autoreview.ClaimOptions{
		Timeout: 5 * time.Minute,
		Now:     baseTime.Add(12 * time.Minute),
	})
	if err != nil {
		t.Fatalf("TryClaim after reclaim: %v", err)
	}
	if outAfter.Claimed || outAfter.StaleReclaimed || outAfter.Record.Status != autoreview.StatusFailed || !outAfter.Record.StaleReclaimed {
		t.Fatalf("unexpected post-reclaim state: %+v", outAfter)
	}
}

func TestStore_OpenOnManagerControlStorePersistenceAndList(t *testing.T) {
	controlDir := t.TempDir()
	cs, err := telemetry.OpenControlStore(controlDir)
	if err != nil {
		t.Fatalf("OpenControlStore: %v", err)
	}
	st, err := autoreview.OpenOnManager(cs.CollectionManager(), cs.SyncDurable, cs.WriteMutex())
	if err != nil {
		_ = cs.Close()
		t.Fatalf("OpenOnManager: %v", err)
	}

	t0 := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	wm1, err := st.EnsureSkipBefore(t0)
	if err != nil {
		t.Fatalf("EnsureSkipBefore(t0): %v", err)
	}
	if !wm1.Equal(t0) {
		t.Fatalf("first EnsureSkipBefore = %v, want %v", wm1, t0)
	}

	// Claim & complete two reviews across repos.
	claim1, err := st.TryClaim("tree-db/treedb", 12, "1111111111111111111111111111111111111111", autoreview.ClaimOptions{
		BaseSHA:  "0000000000000000000000000000000000000000",
		PRTitle:  "Fix compaction",
		PRAuthor: "alice",
		Mode:     "comment",
		Runner:   "agy",
		Model:    "gemini-2.5-pro",
		Now:      t0.Add(1 * time.Minute),
	})
	if err != nil || !claim1.Claimed {
		t.Fatalf("TryClaim #1: claimed=%v err=%v", claim1.Claimed, err)
	}
	rec1, err := st.MarkResult(claim1.Record.ID, autoreview.ResultUpdate{
		Status:        autoreview.StatusCompleted,
		FindingsCount: 1,
		InlineCount:   1,
		Findings: []autoreview.ReviewFinding{{
			Path:       "internal/store/store.go",
			Line:       42,
			Severity:   "high",
			Title:      "Nil deref",
			Body:       "Guard nil pointer",
			InDiffHunk: true,
		}},
		Summary:        "Found 1 high-severity issue",
		ReportMarkdown: "<!-- treedb-code-review:v1 -->\nFindings...",
		PostedURL:      "https://github.com/tree-db/treedb/pull/12#pullrequestreview-99",
		GitHubReviewID: 99,
		InputTokens:    4200,
		OutputTokens:   350,
		DurationMs:     3200,
		Now:            t0.Add(2 * time.Minute),
	})
	if err != nil {
		t.Fatalf("MarkResult #1: %v", err)
	}
	if rec1.Status != autoreview.StatusCompleted || rec1.FindingsCount != 1 || len(rec1.Findings) != 1 || rec1.GitHubReviewID != 99 {
		t.Fatalf("unexpected updated record #1: %+v", rec1)
	}

	claim2, err := st.TryClaim("tree-db/treedb-repo-mcp", 436, "2222222222222222222222222222222222222222", autoreview.ClaimOptions{
		Mode:   "shadow",
		Runner: "claude",
		Now:    t0.Add(3 * time.Minute),
	})
	if err != nil || !claim2.Claimed {
		t.Fatalf("TryClaim #2: claimed=%v err=%v", claim2.Claimed, err)
	}
	if _, err := st.MarkResult(claim2.Record.ID, autoreview.ResultUpdate{
		Status:  autoreview.StatusShadow,
		Summary: "Clean PR",
		Now:     t0.Add(4 * time.Minute),
	}); err != nil {
		t.Fatalf("MarkResult #2: %v", err)
	}

	// Exercise ControlStore.CompactIfNeeded concurrently with auto-review writes
	// to prove shared writeMu fence prevents data races or TreeDB lock conflicts.
	var fenceWG sync.WaitGroup
	fenceWG.Add(2)
	go func() {
		defer fenceWG.Done()
		for i := 0; i < 4; i++ {
			if _, cErr := cs.CompactIfNeeded(context.Background()); cErr != nil {
				t.Errorf("CompactIfNeeded(%d): %v", i, cErr)
			}
		}
	}()
	go func() {
		defer fenceWG.Done()
		for i := 0; i < 6; i++ {
			out, cErr := st.TryClaim("tree-db/treedb", 100+i, "3333333333333333333333333333333333333333", autoreview.ClaimOptions{
				Mode:   "shadow",
				Runner: "agy",
				Now:    t0.Add(time.Duration(5+i) * time.Minute),
			})
			if cErr != nil {
				t.Errorf("concurrent TryClaim(%d): %v", i, cErr)
				continue
			}
			if out.Claimed {
				if _, mErr := st.MarkResult(out.Record.ID, autoreview.ResultUpdate{
					Status: autoreview.StatusDryRun,
					Now:    t0.Add(time.Duration(5+i)*time.Minute + time.Second),
				}); mErr != nil {
					t.Errorf("concurrent MarkResult(%d): %v", i, mErr)
				}
			}
		}
	}()
	fenceWG.Wait()

	// Close auto-review handle (must NOT close shared ControlStore), then close ControlStore.
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close: %v", err)
	}
	if err := cs.Close(); err != nil {
		t.Fatalf("cs.Close: %v", err)
	}

	// Reopen ControlStore + auto-review store and verify full durability!
	cs2, err := telemetry.OpenControlStore(controlDir)
	if err != nil {
		t.Fatalf("reopen ControlStore: %v", err)
	}
	defer func() { _ = cs2.Close() }()

	st2, err := autoreview.OpenOnManager(cs2.CollectionManager(), cs2.SyncDurable, cs2.WriteMutex())
	if err != nil {
		t.Fatalf("reopen OpenOnManager: %v", err)
	}
	defer func() { _ = st2.Close() }()

	// Second boot EnsureSkipBefore must preserve t0, NOT advance to t0+1h!
	wm2, err := st2.EnsureSkipBefore(t0.Add(1 * time.Hour))
	if err != nil {
		t.Fatalf("EnsureSkipBefore on reopen: %v", err)
	}
	if !wm2.Equal(t0) {
		t.Fatalf("reopened EnsureSkipBefore = %v, want preserved %v", wm2, t0)
	}

	// Verify persisted ReviewRecord + findings round-trip cleanly.
	gotRec1, found, err := st2.Get(claim1.Record.ID)
	if err != nil || !found {
		t.Fatalf("Get(%q) found=%v err=%v", claim1.Record.ID, found, err)
	}
	if gotRec1.Status != autoreview.StatusCompleted || gotRec1.PostedURL != rec1.PostedURL ||
		len(gotRec1.Findings) != 1 || gotRec1.Findings[0].Path != "internal/store/store.go" ||
		gotRec1.Findings[0].Line != 42 || !gotRec1.Findings[0].InDiffHunk ||
		gotRec1.InputTokens != 4200 || gotRec1.OutputTokens != 350 {
		t.Fatalf("reopened record mismatch: %+v", gotRec1)
	}

	// Verify idempotency after restart: cannot double-claim completed PR+SHA.
	dup, err := st2.TryClaim("tree-db/treedb", 12, "1111111111111111111111111111111111111111", autoreview.ClaimOptions{
		Now: t0.Add(2 * time.Hour),
	})
	if err != nil {
		t.Fatalf("TryClaim duplicate after reopen: %v", err)
	}
	if dup.Claimed || dup.Record.Status != autoreview.StatusCompleted {
		t.Fatalf("expected idempotent non-claim after reopen, got %+v", dup)
	}

	// Verify indexed List filters (2 initial + 6 concurrent dry_run records).
	all, err := st2.List(autoreview.ListFilter{})
	if err != nil {
		t.Fatalf("List all: %v", err)
	}
	if len(all) != 8 {
		t.Fatalf("List all count = %d, want 8", len(all))
	}
	top2, err := st2.List(autoreview.ListFilter{Limit: 2})
	if err != nil {
		t.Fatalf("List limit 2: %v", err)
	}
	if len(top2) != 2 {
		t.Fatalf("List limit 2 count = %d, want 2", len(top2))
	}

	byRepo, err := st2.List(autoreview.ListFilter{Repo: "github.com/Tree-DB/treedb", Status: autoreview.StatusCompleted})
	if err != nil {
		t.Fatalf("List by repo+status: %v", err)
	}
	if len(byRepo) != 1 || byRepo[0].ID != claim1.Record.ID {
		t.Fatalf("List by repo+status = %+v", byRepo)
	}

	byStatus, err := st2.List(autoreview.ListFilter{Status: autoreview.StatusShadow})
	if err != nil {
		t.Fatalf("List by status: %v", err)
	}
	if len(byStatus) != 1 || byStatus[0].ID != claim2.Record.ID {
		t.Fatalf("List by status = %+v", byStatus)
	}

	bySince, err := st2.List(autoreview.ListFilter{SinceUnix: t0.Add(2 * time.Minute).Unix(), Status: autoreview.StatusShadow})
	if err != nil {
		t.Fatalf("List by since+status: %v", err)
	}
	if len(bySince) != 1 || bySince[0].ID != claim2.Record.ID {
		t.Fatalf("List by since+status = %+v", bySince)
	}
}
