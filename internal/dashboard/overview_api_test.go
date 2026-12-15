package dashboard

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tree-db/treedb-repo-mcp/internal/config"
	"github.com/tree-db/treedb-repo-mcp/internal/coord"
	"github.com/tree-db/treedb-repo-mcp/internal/daemon"
	"github.com/tree-db/treedb-repo-mcp/internal/memory"
	"github.com/tree-db/treedb-repo-mcp/internal/telemetry"
)

func initOverviewTestGitRepo(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# Test Repo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) {
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, string(out))
		}
	}
	run("init", "-q")
	run("add", "README.md")
	run("commit", "-q", "-m", "init")
}

func newOverviewTestMultiHandler(t *testing.T) (*Handler, *daemon.MultiDaemon, func()) {
	t.Helper()
	tmp := t.TempDir()
	noGH := true
	noWatch := true

	repoDir := filepath.Join(tmp, "repo-a")
	initOverviewTestGitRepo(t, repoDir)

	regPath := filepath.Join(tmp, "repos.toml")
	reg := config.RegistryConfig{
		DefaultRepo:    "tree-db/treedb-repo-mcp",
		ControlDBDir:   filepath.Join(tmp, "control-db"),
		AllowRepoAdmin: true,
		RepoIdleTTL:    "14d",
		Defaults:       config.RepoSettings{DisableGitHub: &noGH, DisableWatch: &noWatch},
		Repos: []config.RepoEntry{
			{
				Name:    "tree-db/treedb-repo-mcp",
				Aliases: []string{"snissn/treedb-repo-mcp"},
				Path:    repoDir,
				DataDir: filepath.Join(tmp, "data", "repo-a-db"),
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
	md, err := daemon.NewMultiWithRegistry(regPath, reg, resolved, sock, httpAddr, daemon.Options{})
	if err != nil {
		t.Fatal(err)
	}
	h := New(md)
	return h, md, func() { _ = md.Close() }
}

func TestParseWindowParam_30d(t *testing.T) {
	label, dur := parseWindowParam("30d")
	if label != "30d" || dur != 30*24*time.Hour {
		t.Fatalf("parseWindowParam(30d) = (%q, %v), want (\"30d\", %v)", label, dur, 30*24*time.Hour)
	}
	label, dur = parseWindowParam(" 30D ")
	if label != "30d" || dur != 30*24*time.Hour {
		t.Fatalf("parseWindowParam( 30D ) = (%q, %v), want (\"30d\", %v)", label, dur, 30*24*time.Hour)
	}
}

func TestOverviewAPI_MultiRepoAndStandalone(t *testing.T) {
	t.Run("multi-repo", func(t *testing.T) {
		h, md, cleanup := newOverviewTestMultiHandler(t)
		defer cleanup()

		ctx := context.Background()
		cs := md.ControlStore()
		coordSvc := cs.Coord()

		// Seed presence, turn, event, and message.
		if _, err := coordSvc.TouchPresence(ctx, coord.TouchPresenceInput{
			AgentID:          "agy-ov-1",
			SessionID:        "sess-ov-1",
			Repo:             "tree-db/treedb-repo-mcp",
			Status:           "working",
			TokenInputTotal:  1000,
			TokenCacheRead:   900,
			TokenOutputTotal: 100,
		}); err != nil {
			t.Fatalf("TouchPresence: %v", err)
		}
		if _, err := cs.RecordTurn(ctx, telemetry.TurnInput{
			AgentID:   "agy-ov-1",
			SessionID: "sess-ov-1",
			Repo:      "tree-db/treedb-repo-mcp",
			Status:    "working",
			Summary:   "Overview test turn",
		}); err != nil {
			t.Fatalf("RecordTurn: %v", err)
		}
		_ = cs.RecordEvent(telemetry.EventInput{
			Tool:      "search_code",
			Repo:      "tree-db/treedb-repo-mcp",
			AgentID:   "agy-ov-1",
			SessionID: "sess-ov-1",
			LatencyMs: 25,
			Hits:      3,
		})
		if _, err := coordSvc.SendMessage(ctx, coord.SendMessageInput{
			FromAgentID: "owner",
			ToAgentID:   "agy-ov-1",
			Repo:        "tree-db/treedb-repo-mcp",
			Priority:    "urgent",
			Body:        "Check overview",
		}); err != nil {
			t.Fatalf("SendMessage: %v", err)
		}

		// Method not allowed on POST.
		postRec := httptest.NewRecorder()
		h.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, "/api/overview", nil))
		if postRec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("POST /api/overview status=%d, want 405", postRec.Code)
		}

		// GET with alias repo + 30d window.
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/overview?repo=snissn/treedb-repo-mcp&window=30d", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/overview status=%d body=%s", rec.Code, rec.Body.String())
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("Cache-Control=%q, want no-store", cc)
		}
		// Must NOT spawn any hygiene scan when hygieneCache is cold!
		if got := h.hygieneRefreshCount.Load(); got != 0 {
			t.Fatalf("expected hygieneRefreshCount==0 on /api/overview, got %d", got)
		}

		var raw map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
			t.Fatalf("decode /api/overview: %v", err)
		}
		for _, k := range []string{
			"generated_at", "mode", "active_repo", "active_window", "default_repo",
			"allow_repo_admin", "overall_health", "repo_count", "total_disk_mib",
			"repos_list", "agents", "compute", "leases", "messages", "activity",
			"storage_alerts", "auto_review",
		} {
			if _, ok := raw[k]; !ok {
				t.Fatalf("missing required key %q in /api/overview: %s", k, rec.Body.String())
			}
		}
		if raw["mode"] != "multi-repo" {
			t.Fatalf("mode=%v, want multi-repo", raw["mode"])
		}
		if raw["active_repo"] != "tree-db/treedb-repo-mcp" {
			t.Fatalf("active_repo=%v, want canonical tree-db/treedb-repo-mcp", raw["active_repo"])
		}
		if raw["active_window"] != "30d" {
			t.Fatalf("active_window=%v, want 30d", raw["active_window"])
		}
		if raw["allow_repo_admin"] != true {
			t.Fatalf("allow_repo_admin=%v, want true", raw["allow_repo_admin"])
		}
		if raw["repo_count"] != float64(1) {
			t.Fatalf("repo_count=%v, want 1", raw["repo_count"])
		}
		// Verify slices are [] not null.
		if _, ok := raw["repos_list"].([]any); !ok {
			t.Fatalf("repos_list must be JSON array, got %T", raw["repos_list"])
		}
		if _, ok := raw["storage_alerts"].([]any); !ok {
			t.Fatalf("storage_alerts must be JSON array, got %T", raw["storage_alerts"])
		}

		// Warm cache hit returns identical generated_at; ?fresh=1 recomputes.
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/api/overview?repo=snissn/treedb-repo-mcp&window=30d", nil))
		if rec2.Code != http.StatusOK || rec2.Body.String() != rec.Body.String() {
			t.Fatalf("expected warm SWR cache hit to return identical payload")
		}

		// Bounded cache: insert > 16 distinct keys and confirm cache never exceeds 16 entries.
		for i := 0; i < 20; i++ {
			r := httptest.NewRecorder()
			h.ServeHTTP(r, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/overview?repo=other/repo-%d&window=24h", i), nil))
			if r.Code != http.StatusOK {
				t.Fatalf("overview key %d status=%d", i, r.Code)
			}
		}
		if n := h.overviewCacheLen(); n > maxOverviewCacheEntries {
			t.Fatalf("overview cache len=%d exceeds cap %d", n, maxOverviewCacheEntries)
		}
	})

	t.Run("standalone", func(t *testing.T) {
		h, cleanup := newTestBatchHandler(t)
		defer cleanup()

		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/overview?window=24h", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("standalone GET /api/overview status=%d body=%s", rec.Code, rec.Body.String())
		}
		if got := h.hygieneRefreshCount.Load(); got != 0 {
			t.Fatalf("expected hygieneRefreshCount==0 in standalone /api/overview, got %d", got)
		}
		var raw map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
			t.Fatalf("decode standalone /api/overview: %v", err)
		}
		if raw["mode"] != "memory-serve" {
			t.Fatalf("mode=%v, want memory-serve", raw["mode"])
		}
		if raw["repo_count"] != float64(0) {
			t.Fatalf("repo_count=%v, want 0", raw["repo_count"])
		}
		reposList, ok := raw["repos_list"].([]any)
		if !ok || len(reposList) != 0 {
			t.Fatalf("standalone repos_list=%#v, want []", raw["repos_list"])
		}
		alerts, ok := raw["storage_alerts"].([]any)
		if !ok || len(alerts) != 0 {
			t.Fatalf("standalone storage_alerts=%#v, want []", raw["storage_alerts"])
		}
	})
}

func TestBatchAPI_OverviewAllowed(t *testing.T) {
	h, cleanup := newTestBatchHandler(t)
	defer cleanup()

	body := `{"requests":[{"id":"ov","path":"/api/overview?window=24h"}]}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/batch", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/batch with /api/overview status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp testBatchResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode batch response: %v", err)
	}
	sub, ok := resp.Results["ov"]
	if !ok || sub.Status != http.StatusOK {
		t.Fatalf("unexpected batch sub-result: %+v", sub)
	}
	var ov map[string]any
	if err := json.Unmarshal(sub.Body, &ov); err != nil || ov["mode"] != "memory-serve" {
		t.Fatalf("unexpected embedded overview body: err=%v ov=%+v", err, ov)
	}
}

func TestCollectMemories_TopKBoundedByLimit(t *testing.T) {
	h, cleanup := newTestBatchHandler(t)
	defer cleanup()

	ctx := context.Background()
	for i := 0; i < 12; i++ {
		if _, err := h.standaloneMem.Retain(ctx, memory.RetainInput{
			Namespace: "global",
			Kind:      "fact",
			Title:     fmt.Sprintf("Fact %02d", i),
			Body:      fmt.Sprintf("Memory body number %d", i),
		}); err != nil {
			t.Fatalf("Retain(%d): %v", i, err)
		}
	}
	mems, sum := h.collectMemories(ctx, "", "", "", false, "", false, 5)
	if len(mems) != 5 {
		t.Fatalf("len(mems)=%d, want 5", len(mems))
	}
	// Because opts.TopK is bounded to min(limit, 100)=5, Recall returns at most 5 rows per target,
	// so sum.Total should also be bounded to 5 (not 12!).
	if sum.Total != 5 {
		t.Fatalf("sum.Total=%d, want 5 (proving opts.TopK was bounded to min(limit, 100))", sum.Total)
	}
}

func TestHandleTurns_RepoFallbackDeterministic(t *testing.T) {
	t.Run("multi-repo-json-and-csv", func(t *testing.T) {
		h, md, cleanup := newOverviewTestMultiHandler(t)
		defer cleanup()

		ctx := context.Background()
		cs := md.ControlStore()
		coordSvc := cs.Coord()

		// Seed presence:
		// 1) exact session match -> snissn/treedb-repo-mcp (alias -> canonical tree-db/treedb-repo-mcp)
		_, _ = coordSvc.TouchPresence(ctx, coord.TouchPresenceInput{
			AgentID: "agent-sess", SessionID: "sess-exact-1", Repo: "snissn/treedb-repo-mcp", Status: "working",
		})
		// 2) unambiguous agent match -> tree-db/treedb
		_, _ = coordSvc.TouchPresence(ctx, coord.TouchPresenceInput{
			AgentID: "agent-unambig", SessionID: "sess-unambig-other", Repo: "tree-db/treedb", Status: "working",
		})
		// 3) ambiguous agent (two different sessions with different repos)
		_, _ = coordSvc.TouchPresence(ctx, coord.TouchPresenceInput{
			AgentID: "agent-ambig", SessionID: "sess-ambig-a", Repo: "tree-db/treedb", Status: "working",
		})
		_, _ = coordSvc.TouchPresence(ctx, coord.TouchPresenceInput{
			AgentID: "agent-ambig-2", SessionID: "sess-ambig-b", Repo: "tree-db/other", Status: "working",
		})
		// To make agent-ambig truly have 2 repos in active presence, use a second presence entry with same AgentID?
		// Presence is keyed by agent_lower, so an agent with two sessions sharing one agent_lower only keeps the latest.
		// Test unambiguous vs unknown agent instead (unknown agent has no presence -> stays empty).

		// Record turns with empty Repo:
		// (a1) TaskRef owner/repo#N (alias -> canonicalized)
		_, _ = cs.RecordTurn(ctx, telemetry.TurnInput{
			AgentID: "agent-taskref", SessionID: "sess-tr-1", TaskRef: "snissn/treedb-repo-mcp#466", Status: "done", Summary: "t1",
		})
		// (a2) TaskRef GitHub URL
		_, _ = cs.RecordTurn(ctx, telemetry.TurnInput{
			AgentID: "agent-url", SessionID: "sess-url-1", TaskRef: "https://github.com/tree-db/treedb/pull/123", Status: "done", Summary: "t2",
		})
		// (b) SessionID match
		_, _ = cs.RecordTurn(ctx, telemetry.TurnInput{
			AgentID: "agent-other-name", SessionID: "sess-exact-1", Status: "done", Summary: "t3",
		})
		// (c) Unambiguous AgentID match
		_, _ = cs.RecordTurn(ctx, telemetry.TurnInput{
			AgentID: "agent-unambig", SessionID: "sess-different", Status: "done", Summary: "t4",
		})
		// (d) Unknown -> remains empty
		_, _ = cs.RecordTurn(ctx, telemetry.TurnInput{
			AgentID: "agent-unknown", SessionID: "sess-unknown", Status: "done", Summary: "t5",
		})

		// JSON response
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/turns?limit=50", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/turns status=%d body=%s", rec.Code, rec.Body.String())
		}
		var payload struct {
			Turns []telemetry.TurnRecord `json:"turns"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("decode /api/turns: %v", err)
		}
		bySummary := map[string]string{}
		for _, turn := range payload.Turns {
			bySummary[turn.Summary] = turn.Repo
		}
		want := map[string]string{
			"t1": "tree-db/treedb-repo-mcp",
			"t2": "tree-db/treedb",
			"t3": "tree-db/treedb-repo-mcp",
			"t4": "tree-db/treedb",
			"t5": "",
		}
		for s, w := range want {
			if bySummary[s] != w {
				t.Fatalf("JSON turn %s repo=%q, want %q (all=%+v)", s, bySummary[s], w, bySummary)
			}
		}

		// CSV response must also carry resolved repos!
		csvRec := httptest.NewRecorder()
		h.ServeHTTP(csvRec, httptest.NewRequest(http.MethodGet, "/api/turns?limit=50&format=csv", nil))
		if csvRec.Code != http.StatusOK {
			t.Fatalf("GET /api/turns?format=csv status=%d", csvRec.Code)
		}
		rows, err := csv.NewReader(strings.NewReader(csvRec.Body.String())).ReadAll()
		if err != nil || len(rows) < 6 {
			t.Fatalf("parse CSV: err=%v rows=%d", err, len(rows))
		}
		csvBySummary := map[string]string{}
		for _, row := range rows[1:] {
			// columns: created_at_iso, agent_id, host, session_id, repo, task_ref, status, summary, next_action
			csvBySummary[row[7]] = row[4]
		}
		for s, w := range want {
			if csvBySummary[s] != w {
				t.Fatalf("CSV turn %s repo=%q, want %q", s, csvBySummary[s], w)
			}
		}

		// Verify ?repo= alias canonicalization on /api/turns filter.
		_, _ = cs.RecordTurn(ctx, telemetry.TurnInput{
			AgentID: "agent-canon", SessionID: "sess-canon", Repo: "tree-db/treedb-repo-mcp", Status: "working", Summary: "canon-hit",
		})
		fRec := httptest.NewRecorder()
		h.ServeHTTP(fRec, httptest.NewRequest(http.MethodGet, "/api/turns?repo=snissn/treedb-repo-mcp", nil))
		if fRec.Code != http.StatusOK {
			t.Fatalf("filtered /api/turns status=%d", fRec.Code)
		}
		var fPayload struct {
			Turns []telemetry.TurnRecord `json:"turns"`
		}
		if err := json.Unmarshal(fRec.Body.Bytes(), &fPayload); err != nil {
			t.Fatalf("decode filtered /api/turns: %v", err)
		}
		foundCanon := false
		for _, tr := range fPayload.Turns {
			if tr.Summary == "canon-hit" {
				foundCanon = true
			}
		}
		if !foundCanon {
			t.Fatalf("expected alias ?repo=snissn/treedb-repo-mcp to match canonical turn, got %+v", fPayload.Turns)
		}
	})

	t.Run("standalone", func(t *testing.T) {
		h, cleanup := newTestBatchHandler(t)
		defer cleanup()

		ctx := context.Background()
		svc := h.coordService()
		_, _ = svc.TouchPresence(ctx, coord.TouchPresenceInput{
			AgentID: "sa-agent", SessionID: "sa-sess-1", Repo: "tree-db/treedb", Status: "working",
		})
		_, _ = svc.RecordTurn(ctx, coord.TurnInput{
			AgentID: "sa-other", SessionID: "sa-sess-1", Status: "done", Summary: "sa-from-sess",
		})
		_, _ = svc.RecordTurn(ctx, coord.TurnInput{
			AgentID: "sa-tr", SessionID: "sa-sess-2", TaskRef: "tree-db/treedb-repo-mcp#466", Status: "done", Summary: "sa-from-taskref",
		})

		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/turns?limit=50", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("standalone /api/turns status=%d body=%s", rec.Code, rec.Body.String())
		}
		var payload struct {
			Turns []coord.TurnRecord `json:"turns"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("decode standalone /api/turns: %v", err)
		}
		bySummary := map[string]string{}
		for _, tr := range payload.Turns {
			bySummary[tr.Summary] = tr.Repo
		}
		if bySummary["sa-from-sess"] != "tree-db/treedb" || bySummary["sa-from-taskref"] != "tree-db/treedb-repo-mcp" {
			t.Fatalf("unexpected standalone turn repos: %+v", bySummary)
		}
	})
}
