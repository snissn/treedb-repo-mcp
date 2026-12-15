package traces

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPiTailer_EndToEndTraceStorePresencePartialLineAndRedaction(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionID := "01a27b31-b594-7272-a909-c6f94f00269c"

	// Create a synthetic local git repo directory so derivePiActiveRepo resolves remote.origin.url.
	fakeRepoDir := filepath.Join(t.TempDir(), "treedb-repo-mcp")
	if err := os.MkdirAll(filepath.Join(fakeRepoDir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	gitCfg := "[core]\n\trepositoryformatversion = 0\n[remote \"origin\"]\n\turl = git@github.com:tree-db/treedb-repo-mcp.git\n"
	if err := os.WriteFile(filepath.Join(fakeRepoDir, ".git", "config"), []byte(gitCfg), 0o644); err != nil {
		t.Fatal(err)
	}

	nestedDir := filepath.Join(sessionsDir, "--Users-alice-dev-tree-db-treedb-repo-mcp--")
	if err := os.MkdirAll(nestedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sessionPath := filepath.Join(nestedDir, "2026-12-15T19-33-05-046Z_"+sessionID+".jsonl")

	ts, err := OpenTraceStore(filepath.Join(t.TempDir(), "traces-db"), TraceStoreOptions{})
	if err != nil {
		t.Fatalf("OpenTraceStore: %v", err)
	}
	defer ts.Close()

	otlpHandler := NewOTLPHandler(ts, OTLPOptions{
		BatchSize:     8,
		FlushInterval: 10 * time.Millisecond,
	})
	defer func() { _ = otlpHandler.Shutdown(context.Background()) }()

	var (
		mu           sync.Mutex
		heartbeats   []map[string]any
		tracesPosts  int32
		heartbeat404 atomic.Bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/traces":
			atomic.AddInt32(&tracesPosts, 1)
			otlpHandler.ServeHTTP(w, r)
		case "/api/agents/heartbeat":
			if heartbeat404.Load() {
				http.NotFound(w, r)
				return
			}
			body, _ := io.ReadAll(r.Body)
			var m map[string]any
			if err := json.Unmarshal(body, &m); err == nil {
				mu.Lock()
				heartbeats = append(heartbeats, m)
				mu.Unlock()
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	secret := "ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	cwdJSON, err := json.Marshal(fakeRepoDir)
	if err != nil {
		t.Fatal(err)
	}
	lineSession := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"2026-12-15T19:33:05.046Z","cwd":` + string(cwdJSON) + `}` + "\n"
	lineModelChange := `{"type":"model_change","id":"mc1","parentId":null,"timestamp":"2026-12-15T19:33:05.100Z","provider":"openai-codex","modelId":"gpt-5.6-sol"}` + "\n"
	lineUser1 := `{"type":"message","id":"u1","parentId":"mc1","timestamp":"2026-12-15T19:33:10.000Z","message":{"role":"user","content":[{"type":"text","text":"Audit token ` + secret + ` in pi tailer"}],"timestamp":1797363190000}}` + "\n"
	lineAssist1 := `{"type":"message","id":"a1","parentId":"u1","timestamp":"2026-12-15T19:33:14.250Z","message":{"role":"assistant","provider":"openai-codex","model":"gpt-5.6-sol","stopReason":"toolUse","timestamp":1797363190000,"durationMs":4250,"usage":{"input":1200,"output":150,"cacheRead":5400,"cacheWrite":200,"reasoning":45,"totalTokens":6750,"cost":{"input":0.01,"output":0.015,"cacheRead":0.0065,"cacheWrite":0,"total":0.0315}},"content":[{"type":"thinking","thinking":"Inspecting code"},{"type":"text","text":"Checking secret ` + secret + ` now"},{"type":"toolCall","id":"call_1","name":"search_code","arguments":{"query":"` + secret + `"}}]}}` + "\n"
	lineUser2 := `{"type":"message","id":"u2","parentId":"a1","timestamp":"2026-12-15T19:33:20.000Z","message":{"role":"user","content":[{"type":"text","text":"Second follow-up prompt"}],"timestamp":1797363200000}}` + "\n"
	partialLine := `{"type":"message","id":"a2","parentId":"u2","timestamp":"2026-12-15T19:33:22.000Z","message":{"role":"assistant","provider":"openai-codex","model":"gpt-5.6-sol","stopReason":"error","errorMessage":"upstream rate`

	initialContent := lineSession + lineModelChange + lineUser1 + lineAssist1 + lineUser2 + partialLine
	if err := os.WriteFile(sessionPath, []byte(initialContent), 0o644); err != nil {
		t.Fatal(err)
	}

	tailer, err := NewPiTailer(PiTailerOptions{
		SessionsDir: sessionsDir,
		Endpoint:    srv.URL,
		CursorFile:  cursorFile,
		Host:        "test-host",
	})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}

	ctx := context.Background()
	stats1, err := tailer.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("ScanOnce(1): %v", err)
	}
	if stats1.FilesScanned != 1 {
		t.Fatalf("ScanOnce(1) FilesScanned = %d, want 1", stats1.FilesScanned)
	}
	if stats1.LinesRead != 5 {
		t.Fatalf("ScanOnce(1) LinesRead = %d, want 5 (partial line must not be consumed)", stats1.LinesRead)
	}
	if stats1.SpansShipped != 2 {
		t.Fatalf("ScanOnce(1) SpansShipped = %d, want 2 (1 chat + 1 execute_tool)", stats1.SpansShipped)
	}

	// Verify persisted cursor stopped right before partialLine.
	wantOffset1 := int64(len(lineSession) + len(lineModelChange) + len(lineUser1) + len(lineAssist1) + len(lineUser2))
	cs := newPiCursorStore(cursorFile)
	if err := cs.Load(); err != nil {
		t.Fatalf("piCursorStore.Load: %v", err)
	}
	relKey := filepath.ToSlash(filepath.Join("--Users-alice-dev-tree-db-treedb-repo-mcp--", "2026-12-15T19-33-05-046Z_"+sessionID+".jsonl"))
	cur, ok := cs.Get(relKey)
	if !ok {
		t.Fatalf("expected persisted cursor for %q", relKey)
	}
	if cur.Offset != wantOffset1 {
		t.Fatalf("persisted offset = %d, want %d", cur.Offset, wantOffset1)
	}
	if cur.SessionID != sessionID {
		t.Fatalf("persisted session_id = %q, want %q", cur.SessionID, sessionID)
	}
	if cur.ActiveRepo != "tree-db/treedb-repo-mcp" {
		t.Fatalf("persisted active_repo = %q, want tree-db/treedb-repo-mcp", cur.ActiveRepo)
	}

	// Verify presence heartbeat fields.
	mu.Lock()
	if len(heartbeats) != 1 {
		mu.Unlock()
		t.Fatalf("expected 1 heartbeat, got %d", len(heartbeats))
	}
	hb1 := heartbeats[0]
	mu.Unlock()

	if got := hb1["client"]; got != "pi" {
		t.Fatalf("heartbeat client = %v, want pi", got)
	}
	if got := hb1["session_id"]; got != sessionID {
		t.Fatalf("heartbeat session_id = %v, want %q", got, sessionID)
	}
	if got := hb1["agent_id"]; got != "pi-01a27b31" {
		t.Fatalf("heartbeat agent_id = %v, want pi-01a27b31", got)
	}
	if got := hb1["model"]; got != "gpt-5.6-sol" {
		t.Fatalf("heartbeat model = %v, want gpt-5.6-sol", got)
	}
	if got := hb1["active_repo"]; got != "tree-db/treedb-repo-mcp" {
		t.Fatalf("heartbeat active_repo = %v, want tree-db/treedb-repo-mcp", got)
	}
	if got := hb1["resume_command"]; got != "pi --session "+sessionID {
		t.Fatalf("heartbeat resume_command = %v, want %q", got, "pi --session "+sessionID)
	}
	if got := hb1["token_input_total"]; got != float64(1200+5400) {
		t.Fatalf("heartbeat token_input_total = %v, want 6600 (1200 input + 5400 cacheRead)", got)
	}
	if got := hb1["token_cache_read"]; got != float64(5400) {
		t.Fatalf("heartbeat token_cache_read = %v, want 5400", got)
	}
	if got := hb1["token_output_total"]; got != float64(150) {
		t.Fatalf("heartbeat token_output_total = %v, want 150", got)
	}
	displayName, _ := hb1["display_name"].(string)
	if !strings.Contains(displayName, "Audit token") || strings.Contains(displayName, secret) {
		t.Fatalf("display_name should preserve redacted first prompt, got %q", displayName)
	}
	latestPrompt, _ := hb1["latest_prompt_preview"].(string)
	if latestPrompt != "Second follow-up prompt" {
		t.Fatalf("latest_prompt_preview = %q, want %q", latestPrompt, "Second follow-up prompt")
	}

	// Complete the partial line, enable heartbeat 404 (non-fatal!), and restart from persisted cursor.
	heartbeat404.Store(true)
	restOfPartial := ` limit exceeded","timestamp":1797363201000,"durationMs":1000,"usage":{"input":100,"output":20,"cacheRead":300,"cost":{"total":0.002}},"content":[]}}` + "\n"
	f, err := os.OpenFile(sessionPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(restOfPartial); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	tailer2, err := NewPiTailer(PiTailerOptions{
		SessionsDir: sessionsDir,
		Endpoint:    srv.URL,
		CursorFile:  cursorFile,
		Host:        "test-host",
	})
	if err != nil {
		t.Fatalf("NewPiTailer(2): %v", err)
	}
	stats2, err := tailer2.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("ScanOnce(2) with heartbeat 404 must be non-fatal, got err: %v", err)
	}
	if stats2.LinesRead != 1 {
		t.Fatalf("ScanOnce(2) LinesRead = %d, want 1", stats2.LinesRead)
	}
	if stats2.BytesRead != int64(len(partialLine)+len(restOfPartial)) {
		t.Fatalf("ScanOnce(2) BytesRead = %d, want %d", stats2.BytesRead, len(partialLine)+len(restOfPartial))
	}
	if stats2.SpansShipped != 1 {
		t.Fatalf("ScanOnce(2) SpansShipped = %d, want 1", stats2.SpansShipped)
	}

	// Verify cumulative tokens across restart by re-enabling heartbeat and appending one more turn.
	heartbeat404.Store(false)
	lineAssist3 := `{"type":"message","id":"a3","parentId":"a2","timestamp":"2026-12-15T19:33:25.000Z","message":{"role":"assistant","provider":"openai-codex","model":"gpt-5.6-sol","stopReason":"stop","timestamp":1797363204000,"durationMs":900,"usage":{"input":50,"output":10,"cacheRead":200,"cost":{"total":0.001}},"content":[{"type":"text","text":"All done"}]}}` + "\n"
	f, err = os.OpenFile(sessionPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(lineAssist3); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	if _, err := tailer2.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce(3): %v", err)
	}
	mu.Lock()
	hb2 := heartbeats[len(heartbeats)-1]
	mu.Unlock()
	if got := hb2["token_input_total"]; got != float64(1350+5900) {
		t.Fatalf("hb2 cumulative token_input_total = %v, want 7250", got)
	}
	if got := hb2["token_cache_read"]; got != float64(5900) {
		t.Fatalf("hb2 cumulative token_cache_read = %v, want 5900", got)
	}
	if got := hb2["token_output_total"]; got != float64(180) {
		t.Fatalf("hb2 cumulative token_output_total = %v, want 180", got)
	}
	if got := hb2["resume_command"]; got != "pi --session "+sessionID {
		t.Fatalf("hb2 resume_command across restart = %v, want %q", got, "pi --session "+sessionID)
	}

	// No-op scan reads 0 bytes/lines.
	statsNoop, err := tailer2.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("ScanOnce(noop): %v", err)
	}
	if statsNoop.BytesRead != 0 || statsNoop.LinesRead != 0 {
		t.Fatalf("ScanOnce(noop) expected 0 bytes/lines, got %+v", statsNoop)
	}

	// Flush OTLP queue and verify normalized spans in TraceStore.
	if err := otlpHandler.Shutdown(ctx); err != nil {
		t.Fatalf("otlpHandler.Shutdown: %v", err)
	}

	traceID := deriveTraceID(sessionID)
	spans, err := ts.ListByTraceID(ctx, traceID)
	if err != nil {
		t.Fatalf("ListByTraceID: %v", err)
	}
	if len(spans) != 4 {
		t.Fatalf("expected 4 spans in TraceStore (3 chat + 1 execute_tool), got %d", len(spans))
	}

	var chatSpan, errSpan, toolSpan *SpanRecord
	for i := range spans {
		sp := &spans[i]
		if sp.Client != "pi" {
			t.Fatalf("span %s Client = %q, want pi", sp.SpanID, sp.Client)
		}
		if sp.AgentID != "pi-01a27b31" {
			t.Fatalf("span %s AgentID = %q, want pi-01a27b31", sp.SpanID, sp.AgentID)
		}
		if sp.SessionID != sessionID {
			t.Fatalf("span %s SessionID = %q, want %q", sp.SpanID, sp.SessionID, sessionID)
		}
		if sp.Repo != "tree-db/treedb-repo-mcp" {
			t.Fatalf("span %s Repo = %q, want tree-db/treedb-repo-mcp", sp.SpanID, sp.Repo)
		}
		if strings.Contains(sp.InputText, secret) ||
			strings.Contains(sp.OutputText, secret) ||
			strings.Contains(sp.ToolArgsJSON, secret) {
			t.Fatalf("secret leaked into persisted span %s", sp.SpanID)
		}
		switch {
		case sp.OpName == "chat" && sp.InputTokens == 1200:
			chatSpan = sp
		case sp.OpName == "chat" && sp.Status == "error":
			errSpan = sp
		case sp.OpName == "execute_tool" && sp.ToolName == "search_code":
			toolSpan = sp
		}
	}

	if chatSpan == nil {
		t.Fatalf("missing primary chat span in TraceStore: %+v", spans)
	}
	if chatSpan.Model != "gpt-5.6-sol" || chatSpan.Provider != "openai-codex" {
		t.Fatalf("chat span model/provider = %q/%q, want gpt-5.6-sol/openai-codex", chatSpan.Model, chatSpan.Provider)
	}
	if chatSpan.InputTokens != 1200 || chatSpan.OutputTokens != 150 ||
		chatSpan.CacheReadTokens != 5400 || chatSpan.CacheCreateTokens != 200 || chatSpan.ReasoningTokens != 45 {
		t.Fatalf("unexpected chat span tokens: in=%d out=%d cacheRead=%d cacheCreate=%d reasoning=%d",
			chatSpan.InputTokens, chatSpan.OutputTokens, chatSpan.CacheReadTokens, chatSpan.CacheCreateTokens, chatSpan.ReasoningTokens)
	}
	if math.Abs(chatSpan.CostUSD-0.0315) > 1e-9 {
		t.Fatalf("chat span CostUSD = %v, want 0.0315", chatSpan.CostUSD)
	}
	if chatSpan.DurationMs != 4250 {
		t.Fatalf("chat span DurationMs = %d, want 4250", chatSpan.DurationMs)
	}

	if toolSpan == nil {
		t.Fatalf("missing execute_tool child span for search_code")
	}
	if toolSpan.ParentSpanID != chatSpan.SpanID {
		t.Fatalf("tool span ParentSpanID = %q, want %q", toolSpan.ParentSpanID, chatSpan.SpanID)
	}

	if errSpan == nil {
		t.Fatalf("missing error chat span from completed partial line")
	}
	if !strings.Contains(errSpan.ErrorMessage, "upstream rate limit exceeded") {
		t.Fatalf("error span ErrorMessage = %q, want substring 'upstream rate limit exceeded'", errSpan.ErrorMessage)
	}
}

func TestPiTailer_MissingSessionsDirIsCleanNoOp(t *testing.T) {
	t.Parallel()

	missingDir := filepath.Join(t.TempDir(), "does-not-exist")
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	tailer, err := NewPiTailer(PiTailerOptions{
		SessionsDir: missingDir,
		Endpoint:    "http://127.0.0.1:1",
		CursorFile:  cursorFile,
	})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}
	stats, err := tailer.ScanOnce(context.Background())
	if err != nil {
		t.Fatalf("ScanOnce on missing dir returned error: %v", err)
	}
	if stats != (TailerScanStats{}) {
		t.Fatalf("expected zero stats on missing dir, got %+v", stats)
	}
}

func TestPiTailer_RotationGenerationSurvivesRetryAndRestart(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	const sid = "bbbbbbbb-cccc-dddd-eeee-ffffffffffff"
	sessionPath := filepath.Join(sessionsDir, "2026-12-15_"+sid+".jsonl")

	header := `{"type":"session","version":3,"id":"` + sid + `","timestamp":"2026-12-15T10:00:00Z","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n"
	assist := `{"type":"message","id":"m1","timestamp":"2026-12-15T10:00:02Z","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"toolUse","durationMs":500,"usage":{"input":10,"output":5,"cacheRead":20},"content":[{"type":"text","text":"hi"},{"type":"toolCall","id":"c1","name":"read","arguments":{"path":"a.go"}}]}}` + "\n"

	write := func(p, s string) {
		t.Helper()
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(sessionPath, header+assist)

	type ids struct{ parent, child, link string }
	posts := make(chan ids, 8)
	var posted, rejectAt atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/traces" {
			var req piOTLPJSONExportRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
				http.Error(w, "bad", 400)
				return
			}
			sp := req.ResourceSpans[0].ScopeSpans[0].Spans
			if len(sp) != 2 {
				t.Errorf("expected 2 spans (chat + tool), got %d", len(sp))
				http.Error(w, "bad", 400)
				return
			}
			posts <- ids{sp[0].SpanID, sp[1].SpanID, sp[1].ParentSpanID}
			if posted.Add(1) == rejectAt.Load() {
				http.Error(w, "retry", http.StatusTooManyRequests)
				return
			}
		}
		_, _ = io.WriteString(w, "{}")
	}))
	defer srv.Close()

	scan := func(wantErr bool, wantPosts int) []ids {
		t.Helper()
		tailer, err := NewPiTailer(PiTailerOptions{
			SessionsDir: sessionsDir,
			Endpoint:    srv.URL,
			CursorFile:  cursorFile,
			BatchSize:   2,
		})
		if err != nil {
			t.Fatal(err)
		}
		stats, err := tailer.ScanOnce(context.Background())
		if (err != nil) != wantErr {
			t.Fatalf("ScanOnce: stats=%+v err=%v wantErr=%v", stats, err, wantErr)
		}
		if len(posts) != wantPosts {
			t.Fatalf("got %d trace posts, want %d", len(posts), wantPosts)
		}
		out := make([]ids, wantPosts)
		for i := range out {
			out[i] = <-posts
			if out[i].parent == "" || out[i].child == "" || out[i].parent == out[i].child || out[i].link != out[i].parent {
				t.Fatalf("invalid span link: %+v", out[i])
			}
		}
		return out
	}

	first := scan(false, 1)[0]

	// Replace inode with identical contents and fail the first attempt with HTTP 429.
	write(sessionPath+".new", header+assist)
	if err := os.Rename(sessionPath+".new", sessionPath); err != nil {
		t.Fatal(err)
	}
	rejectAt.Store(posted.Load() + 1)
	failed := scan(true, 1)[0]
	retried := scan(false, 1)[0]
	if failed != retried {
		t.Fatalf("retry span IDs mismatch: failed=%+v retried=%+v", failed, retried)
	}
	if first.parent == retried.parent || first.child == retried.child {
		t.Fatalf("rotation reused span IDs: first=%+v retried=%+v", first, retried)
	}
}

func TestDerivePiActiveRepo(t *testing.T) {
	t.Parallel()

	// 1. Standard git checkout with HTTPS remote.
	repoDir := filepath.Join(t.TempDir(), "checkout")
	subDir := filepath.Join(repoDir, "internal", "traces")
	if err := os.MkdirAll(filepath.Join(repoDir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, ".git", "config"), []byte("[remote \"origin\"]\n\turl = https://github.com/tree-db/treedb.git\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := derivePiActiveRepo(subDir); got != "tree-db/treedb" {
		t.Fatalf("derivePiActiveRepo(subdir) = %q, want tree-db/treedb", got)
	}

	// 2. Git worktree (.git file pointing to worktrees/<name> + commondir -> main .git/config).
	mainGit := filepath.Join(t.TempDir(), "main", ".git")
	wtGit := filepath.Join(mainGit, "worktrees", "wt-496")
	wtDir := filepath.Join(t.TempDir(), "wt-496")
	if err := os.MkdirAll(wtGit, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(wtDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mainGit, "config"), []byte("[remote \"origin\"]\n\turl = ssh://git@github.com/tree-db/treedb-repo-mcp.git\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtGit, "commondir"), []byte("../..\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtDir, ".git"), []byte("gitdir: "+wtGit+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := derivePiActiveRepo(wtDir); got != "tree-db/treedb-repo-mcp" {
		t.Fatalf("derivePiActiveRepo(worktree) = %q, want tree-db/treedb-repo-mcp", got)
	}

	// 3. Synthetic non-existent paths and bare home dirs.
	if got := derivePiActiveRepo("/Users/alice/dev/tree-db/treedb-repo-mcp"); got != "tree-db/treedb-repo-mcp" {
		t.Fatalf("derivePiActiveRepo(synthetic /dev) = %q, want tree-db/treedb-repo-mcp", got)
	}
	if got := derivePiActiveRepo("/Users/alice"); got != "" {
		t.Fatalf("derivePiActiveRepo(home) = %q, want empty", got)
	}
	if got := derivePiActiveRepo("/"); got != "" {
		t.Fatalf("derivePiActiveRepo(/) = %q, want empty", got)
	}
}
