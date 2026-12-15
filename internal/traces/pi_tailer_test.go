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
	"syscall"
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
	if got := hb1["agent_id"]; got != "pi-"+sessionID {
		t.Fatalf("heartbeat agent_id = %v, want %q", got, "pi-"+sessionID)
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
	if got := hb1["token_input_total"]; got != float64(1200+5400+200) {
		t.Fatalf("heartbeat token_input_total = %v, want 6800 (1200 input + 5400 cacheRead + 200 cacheWrite)", got)
	}
	if got := hb1["token_cache_read"]; got != float64(5400) {
		t.Fatalf("heartbeat token_cache_read = %v, want 5400", got)
	}
	if got := hb1["token_cache_write"]; got != float64(200) {
		t.Fatalf("heartbeat token_cache_write = %v, want 200", got)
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
	if got := hb2["token_input_total"]; got != float64(1350+5900+200) {
		t.Fatalf("hb2 cumulative token_input_total = %v, want 7450", got)
	}
	if got := hb2["token_cache_read"]; got != float64(5900) {
		t.Fatalf("hb2 cumulative token_cache_read = %v, want 5900", got)
	}
	if got := hb2["token_cache_write"]; got != float64(200) {
		t.Fatalf("hb2 cumulative token_cache_write = %v, want 200", got)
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
		if sp.AgentID != "pi-"+sessionID {
			t.Fatalf("span %s AgentID = %q, want %q", sp.SpanID, sp.AgentID, "pi-"+sessionID)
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
			if sp[1].Status.Code != 0 {
				t.Errorf("expected request-only toolCall span status code 0 (UNSET), got %d", sp[1].Status.Code)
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

	// 3. Quoted url = "..." in .git/config (including inline comment).
	quotedRepo := filepath.Join(t.TempDir(), "quoted-repo")
	if err := os.MkdirAll(filepath.Join(quotedRepo, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(quotedRepo, ".git", "config"), []byte("[remote \"origin\"]\n\turl = \"https://github.com/tree-db/treedb-repo-mcp.git\" # comment\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := derivePiActiveRepo(quotedRepo); got != "tree-db/treedb-repo-mcp" {
		t.Fatalf("derivePiActiveRepo(quoted url) = %q, want tree-db/treedb-repo-mcp", got)
	}

	// 4. Synthetic non-existent paths and bare home dirs.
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

func TestPiTailer_PendingUserPromptPersistsAcrossScans(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionID := "cccccccc-1111-2222-3333-444444444444"
	sessionPath := filepath.Join(sessionsDir, "2026-12-15_"+sessionID+".jsonl")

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

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/traces":
			otlpHandler.ServeHTTP(w, r)
		case "/api/agents/heartbeat":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	secret := "ghp_ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	scan1Lines := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"2026-12-15T10:00:00Z","cwd":"/Users/alice/dev/tree-db/treedb-repo-mcp"}` + "\n" +
		`{"type":"message","id":"u1","timestamp":"2026-12-15T10:00:01Z","message":{"role":"user","content":[{"type":"text","text":"Explain cache miss with ` + secret + `"}],"timestamp":1797328801000}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(scan1Lines), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	tailer1, err := NewPiTailer(PiTailerOptions{
		SessionsDir: sessionsDir,
		Endpoint:    srv.URL,
		CursorFile:  cursorFile,
	})
	if err != nil {
		t.Fatalf("NewPiTailer(1): %v", err)
	}
	if _, err := tailer1.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce(1): %v", err)
	}

	// Persisted cursor must retain the redacted pending user prompt and never leak raw secrets on disk.
	rawCursor, err := os.ReadFile(cursorFile)
	if err != nil {
		t.Fatalf("read cursor file: %v", err)
	}
	if strings.Contains(string(rawCursor), secret) {
		t.Fatalf("cursor file leaked unredacted secret: %s", string(rawCursor))
	}
	cs := newPiCursorStore(cursorFile)
	if err := cs.Load(); err != nil {
		t.Fatalf("piCursorStore.Load: %v", err)
	}
	cur1, ok := cs.Get("2026-12-15_" + sessionID + ".jsonl")
	if !ok || !strings.Contains(cur1.PendingUserPrompt, "Explain cache miss") {
		t.Fatalf("expected persisted PendingUserPrompt after scan 1, got ok=%v cur=%+v", ok, cur1)
	}

	// Append the assistant reply and scan with a fresh PiTailer instance (simulating poll boundary / restart).
	assistLine := `{"type":"message","id":"a1","timestamp":"2026-12-15T10:00:04Z","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"stop","timestamp":1797328801000,"durationMs":3000,"usage":{"input":200,"output":40,"cacheRead":100},"content":[{"type":"text","text":"Cache miss explained"}]}}` + "\n"
	f, err := os.OpenFile(sessionPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(assistLine); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	tailer2, err := NewPiTailer(PiTailerOptions{
		SessionsDir: sessionsDir,
		Endpoint:    srv.URL,
		CursorFile:  cursorFile,
	})
	if err != nil {
		t.Fatalf("NewPiTailer(2): %v", err)
	}
	if _, err := tailer2.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce(2): %v", err)
	}

	// After consumption, PendingUserPrompt must be cleared in persisted cursor.
	cs2 := newPiCursorStore(cursorFile)
	if err := cs2.Load(); err != nil {
		t.Fatalf("piCursorStore.Load(2): %v", err)
	}
	if cur2, _ := cs2.Get("2026-12-15_" + sessionID + ".jsonl"); cur2.PendingUserPrompt != "" {
		t.Fatalf("expected PendingUserPrompt cleared after assistant turn, got %q", cur2.PendingUserPrompt)
	}

	if err := otlpHandler.Shutdown(ctx); err != nil {
		t.Fatalf("otlpHandler.Shutdown: %v", err)
	}

	spans, err := ts.ListByTraceID(ctx, deriveTraceID(sessionID))
	if err != nil {
		t.Fatalf("ListByTraceID: %v", err)
	}
	if len(spans) != 1 {
		t.Fatalf("expected 1 chat span, got %d", len(spans))
	}
	if !strings.Contains(spans[0].InputText, "Explain cache miss") {
		t.Fatalf("expected InputText populated across scan boundary, got %q", spans[0].InputText)
	}
	if strings.Contains(spans[0].InputText, secret) {
		t.Fatalf("secret leaked into persisted InputText: %q", spans[0].InputText)
	}
}

func TestComputePiSpanTiming_BackdatesToPrevStepWhenDurationOmitted(t *testing.T) {
	t.Parallel()

	prevStep := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC).UnixNano()
	completion := time.Date(2026, 12, 15, 10, 0, 5, 0, time.UTC).UnixNano()

	startNs, durMs := computePiSpanTiming(0, completion, 0, prevStep)
	if startNs != prevStep {
		t.Fatalf("startNs = %d (%s), want prevStep %d (%s)", startNs, time.Unix(0, startNs).UTC(), prevStep, time.Unix(0, prevStep).UTC())
	}
	if durMs != 5000 {
		t.Fatalf("durMs = %d, want 5000", durMs)
	}
	if endNs := startNs + durMs*int64(time.Millisecond); endNs != completion {
		t.Fatalf("endNs = %d (%s), want completion %d (%s)", endNs, time.Unix(0, endNs).UTC(), completion, time.Unix(0, completion).UTC())
	}

	// Verify end-to-end through PiTailer + TraceStore and cursor LastStepNs.
	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionID := "dddddddd-1111-2222-3333-444444444444"
	sessionPath := filepath.Join(sessionsDir, "2026-12-15_"+sessionID+".jsonl")

	lines := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"2026-12-15T09:59:59Z","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n" +
		`{"type":"message","id":"u1","timestamp":"2026-12-15T10:00:00Z","message":{"role":"user","content":[{"type":"text","text":"ping"}]}}` + "\n" +
		`{"type":"message","id":"a1","timestamp":"2026-12-15T10:00:05Z","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"stop","usage":{"input":10,"output":5},"content":[{"type":"text","text":"pong"}]}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}

	ts, err := OpenTraceStore(filepath.Join(t.TempDir(), "traces-db"), TraceStoreOptions{})
	if err != nil {
		t.Fatalf("OpenTraceStore: %v", err)
	}
	defer ts.Close()

	otlpHandler := NewOTLPHandler(ts, OTLPOptions{BatchSize: 8, FlushInterval: 10 * time.Millisecond})
	defer func() { _ = otlpHandler.Shutdown(context.Background()) }()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/traces":
			otlpHandler.ServeHTTP(w, r)
		case "/api/agents/heartbeat":
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	tailer, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}
	if _, err := tailer.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if err := otlpHandler.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	spans, err := ts.ListByTraceID(ctx, deriveTraceID(sessionID))
	if err != nil {
		t.Fatalf("ListByTraceID: %v", err)
	}
	if len(spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(spans))
	}
	if spans[0].StartNs != prevStep || spans[0].DurationMs != 5000 {
		t.Fatalf("span timing = [start=%d, dur=%dms], want [start=%d, dur=5000ms]", spans[0].StartNs, spans[0].DurationMs, prevStep)
	}

	cs := newPiCursorStore(cursorFile)
	if err := cs.Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cur, ok := cs.Get("2026-12-15_" + sessionID + ".jsonl"); !ok || cur.LastStepNs != completion {
		t.Fatalf("persisted LastStepNs = %d, want completion %d", cur.LastStepNs, completion)
	}
}

func TestPiTailer_UUIDv7DistinctAgentIDsSymlinkRootHeartbeatAndSaveRetryAndMaxLineBytes(t *testing.T) {
	t.Parallel()

	// 1. UUIDv7 session IDs sharing an 8-char timestamp prefix must never collide on agent_id.
	idA := piAgentID("01a27b31-1111-7000-8000-000000000001")
	idB := piAgentID("01a27b31-2222-7000-8000-000000000002")
	if idA == idB {
		t.Fatalf("UUIDv7 session IDs collided on piAgentID: %q", idA)
	}
	if idA != "pi-01a27b31-1111-7000-8000-000000000001" {
		t.Fatalf("unexpected piAgentID: %q", idA)
	}

	// 2. Symlinked SessionsDir + MaxLineBytes enforcement on final fragment + HeartbeatPending retry + Save retry.
	realSessions := filepath.Join(t.TempDir(), "real-sessions")
	if err := os.MkdirAll(filepath.Join(realSessions, "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	symSessions := filepath.Join(t.TempDir(), "sym-sessions")
	if err := os.Symlink(realSessions, symSessions); err != nil {
		t.Fatal(err)
	}

	sessionID := "01a27b31-aaaa-7000-8000-000000000099"
	sessionPath := filepath.Join(realSessions, "nested", "2026-12-15_"+sessionID+".jsonl")
	header := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"2026-12-15T10:00:00Z","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n"
	oversized := `{"type":"message","id":"big","timestamp":"2026-12-15T10:00:01Z","message":{"role":"assistant","model":"gpt-5.6-sol","content":[{"type":"text","text":"` + strings.Repeat("A", 400) + `"}]}}` + "\n"
	valid := `{"type":"message","id":"ok1","timestamp":"2026-12-15T10:00:02Z","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"stop","durationMs":100,"usage":{"input":10,"output":5},"content":[{"type":"text","text":"small"}]}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(header+oversized+valid), 0o644); err != nil {
		t.Fatal(err)
	}

	var (
		failHeartbeat atomic.Bool
		hbCount       atomic.Int32
		tracePosts    atomic.Int32
	)
	failHeartbeat.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/v1/traces":
			tracePosts.Add(1)
			_, _ = w.Write([]byte(`{}`))
		case "/api/agents/heartbeat":
			if failHeartbeat.Load() {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			hbCount.Add(1)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()

	cursorPath := filepath.Join(t.TempDir(), "pi-cursors.json")
	tailer, err := NewPiTailer(PiTailerOptions{
		SessionsDir:  symSessions,
		Endpoint:     srv.URL,
		CursorFile:   cursorPath,
		MaxLineBytes: 300,
	})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}

	// Block cursorPath with a directory right before ScanOnce(1) so Save() fails transiently,
	// then remove it so ScanOnce(2) retries Save() with 0 new bytes.
	if err := os.MkdirAll(cursorPath, 0o755); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	stats1, err := tailer.ScanOnce(ctx)
	if err == nil {
		t.Fatalf("expected Save() error when cursor path is a directory")
	}
	if stats1.FilesScanned != 1 {
		t.Fatalf("symlinked SessionsDir FilesScanned = %d, want 1", stats1.FilesScanned)
	}
	// Oversized line (> 300 bytes) must be skipped while header + valid line are processed.
	if stats1.LinesRead != 2 || stats1.SpansShipped != 1 {
		t.Fatalf("expected oversized line skipped (LinesRead=2, SpansShipped=1), got %+v", stats1)
	}
	if hbCount.Load() != 0 {
		t.Fatalf("expected 0 successful heartbeats while 503 active, got %d", hbCount.Load())
	}

	// Unblock both cursor Save() and heartbeat endpoint, then scan again with 0 new file bytes.
	if err := os.Remove(cursorPath); err != nil {
		t.Fatal(err)
	}
	failHeartbeat.Store(false)

	stats2, err := tailer.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("ScanOnce(2) retry failed: %v", err)
	}
	if stats2.BytesRead != 0 || stats2.LinesRead != 0 {
		t.Fatalf("ScanOnce(2) expected 0 new bytes/lines, got %+v", stats2)
	}
	if hbCount.Load() != 1 {
		t.Fatalf("expected pending heartbeat retried on ScanOnce(2), got hbCount=%d", hbCount.Load())
	}
	if fi, err := os.Stat(cursorPath); err != nil || fi.IsDir() {
		t.Fatalf("expected pending dirty cursor Save() retried and persisted to regular file %s: err=%v", cursorPath, err)
	}
}

func TestPiTailer_HeartbeatRetryPreservesFailedStatusAndLastTool(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionID := "01a27b31-eeee-7000-8000-000000000011"
	sessionPath := filepath.Join(sessionsDir, "2026-12-15_"+sessionID+".jsonl")

	now := time.Now().UTC()
	ts0 := now.Add(-10 * time.Second).Format(time.RFC3339)
	ts1 := now.Add(-5 * time.Second).Format(time.RFC3339)
	lines := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"` + ts0 + `","cwd":"/Users/alice/dev/tree-db/treedb-repo-mcp"}` + "\n" +
		`{"type":"message","id":"a1","timestamp":"` + ts1 + `","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"error","errorMessage":"tool crash","durationMs":1200,"usage":{"input":50,"output":10},"content":[{"type":"toolCall","id":"c1","name":"bash","arguments":{"cmd":"go test"}}]}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}

	var (
		failHB     atomic.Bool
		mu         sync.Mutex
		heartbeats []map[string]any
	)
	failHB.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/api/agents/heartbeat" {
			if failHB.Load() {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			var m map[string]any
			if err := json.Unmarshal(body, &m); err == nil {
				mu.Lock()
				heartbeats = append(heartbeats, m)
				mu.Unlock()
			}
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	ctx := context.Background()
	tailer1, err := NewPiTailer(PiTailerOptions{
		SessionsDir: sessionsDir,
		Endpoint:    srv.URL,
		CursorFile:  cursorFile,
	})
	if err != nil {
		t.Fatalf("NewPiTailer(1): %v", err)
	}
	if _, err := tailer1.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce(1): %v", err)
	}

	// Verify pending status & last_tool were persisted on disk.
	cs := newPiCursorStore(cursorFile)
	if err := cs.Load(); err != nil {
		t.Fatalf("Load(1): %v", err)
	}
	cur, ok := cs.Get("2026-12-15_" + sessionID + ".jsonl")
	if !ok || !cur.HeartbeatPending || cur.PendingStatus != "failed" || cur.PendingLastTool != "bash" {
		t.Fatalf("expected persisted pending heartbeat state (failed/bash), got ok=%v cur=%+v", ok, cur)
	}

	// Restart tailer from cursor file and allow heartbeat to succeed with 0 new file bytes.
	failHB.Store(false)
	tailer2, err := NewPiTailer(PiTailerOptions{
		SessionsDir: sessionsDir,
		Endpoint:    srv.URL,
		CursorFile:  cursorFile,
	})
	if err != nil {
		t.Fatalf("NewPiTailer(2): %v", err)
	}
	stats2, err := tailer2.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("ScanOnce(2): %v", err)
	}
	if stats2.LinesRead != 0 || stats2.PresenceSent != 1 {
		t.Fatalf("expected 0 lines read and 1 retried heartbeat, got %+v", stats2)
	}

	mu.Lock()
	if len(heartbeats) != 1 {
		mu.Unlock()
		t.Fatalf("expected 1 retried heartbeat, got %d", len(heartbeats))
	}
	hb := heartbeats[0]
	mu.Unlock()
	if got := hb["status"]; got != "failed" {
		t.Fatalf("retried heartbeat status = %v, want failed", got)
	}
	if got := hb["last_tool"]; got != "bash" {
		t.Fatalf("retried heartbeat last_tool = %v, want bash", got)
	}

	// Verify pending fields cleared after successful retry.
	cs2 := newPiCursorStore(cursorFile)
	if err := cs2.Load(); err != nil {
		t.Fatalf("Load(2): %v", err)
	}
	cur2, _ := cs2.Get("2026-12-15_" + sessionID + ".jsonl")
	if cur2.HeartbeatPending || cur2.PendingStatus != "" || cur2.PendingLastTool != "" {
		t.Fatalf("expected pending heartbeat fields cleared after retry, got %+v", cur2)
	}
}

func TestPiTailer_HistoricalArchivedSessionShipsTracesWithoutHeartbeat(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionID := "01a27b31-ffff-7000-8000-000000000022"
	sessionPath := filepath.Join(sessionsDir, "2026-12-15_"+sessionID+".jsonl")

	fixedNow := time.Date(2026, 12, 15, 20, 0, 0, 0, time.UTC)
	twoHoursAgo := fixedNow.Add(-2 * time.Hour)
	lines := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"` + twoHoursAgo.Format(time.RFC3339) + `","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n" +
		`{"type":"message","id":"a1","timestamp":"` + twoHoursAgo.Add(2*time.Second).Format(time.RFC3339) + `","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"stop","durationMs":500,"usage":{"input":100,"output":25,"cacheRead":400},"content":[{"type":"text","text":"archived turn"}]}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(sessionPath, twoHoursAgo, twoHoursAgo); err != nil {
		t.Fatal(err)
	}

	var tracePosts, hbPosts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/v1/traces":
			tracePosts.Add(1)
		case "/api/agents/heartbeat":
			hbPosts.Add(1)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	tailer, err := NewPiTailer(PiTailerOptions{
		SessionsDir: sessionsDir,
		Endpoint:    srv.URL,
		CursorFile:  cursorFile,
	})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}
	tailer.nowFn = func() time.Time { return fixedNow }

	stats, err := tailer.ScanOnce(context.Background())
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if stats.SpansShipped != 1 || tracePosts.Load() != 1 {
		t.Fatalf("expected archived session to ship OTLP span, got stats=%+v tracePosts=%d", stats, tracePosts.Load())
	}
	if stats.PresenceSent != 0 || hbPosts.Load() != 0 {
		t.Fatalf("expected 0 heartbeats for 2-hour-old archived session, got stats=%+v hbPosts=%d", stats, hbPosts.Load())
	}
}

func TestPiTailer_SkipsNonRegularFIFOWithoutBlocking(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")

	// Create a named pipe (FIFO) and a symlink pointing to it; opening either would block forever.
	fifoPath := filepath.Join(sessionsDir, "blocking-pipe.jsonl")
	if err := syscall.Mkfifo(fifoPath, 0o644); err != nil {
		t.Skipf("mkfifo unsupported on this platform: %v", err)
	}
	if err := os.Symlink(fifoPath, filepath.Join(sessionsDir, "link-to-pipe.jsonl")); err != nil {
		t.Fatal(err)
	}

	// Also place one valid regular session file to ensure normal files still process.
	sessionID := "01a27b31-1234-7000-8000-000000000033"
	validPath := filepath.Join(sessionsDir, "2026-12-15_"+sessionID+".jsonl")
	lines := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"2026-12-15T19:55:00Z","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n" +
		`{"type":"message","id":"a1","timestamp":"2026-12-15T19:55:02Z","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"stop","durationMs":200,"usage":{"input":20,"output":5},"content":[{"type":"text","text":"regular file"}]}}` + "\n"
	if err := os.WriteFile(validPath, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	tailer, err := NewPiTailer(PiTailerOptions{
		SessionsDir: sessionsDir,
		Endpoint:    srv.URL,
		CursorFile:  cursorFile,
	})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}

	stats, err := tailer.ScanOnce(context.Background())
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if stats.FilesScanned != 1 || stats.SpansShipped != 1 {
		t.Fatalf("expected only the 1 regular .jsonl file scanned (FIFOs skipped), got %+v", stats)
	}
}

func TestPiTailer_RedactsEscapedSecretsInsideToolArguments(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionID := "01a27b31-5001-7000-8000-000000000001"
	sessionPath := filepath.Join(sessionsDir, "2026-12-15_"+sessionID+".jsonl")

	const leakedPass = "correct-horse-battery-staple"
	lines := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"2026-12-15T20:00:00Z","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n" +
		`{"type":"message","id":"a1","timestamp":"2026-12-15T20:00:02Z","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"toolUse","durationMs":300,"usage":{"input":50,"output":20},"content":[{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"export PASSWORD=\"` + leakedPass + `\"","nested":["auth_token=\"` + leakedPass + `\""]}}]}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}

	ts, err := OpenTraceStore(filepath.Join(t.TempDir(), "traces-db"), TraceStoreOptions{})
	if err != nil {
		t.Fatalf("OpenTraceStore: %v", err)
	}
	defer ts.Close()

	otlpHandler := NewOTLPHandler(ts, OTLPOptions{BatchSize: 8, FlushInterval: 10 * time.Millisecond})
	defer func() { _ = otlpHandler.Shutdown(context.Background()) }()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/traces":
			otlpHandler.ServeHTTP(w, r)
		case "/api/agents/heartbeat":
			_, _ = w.Write([]byte(`{"ok":true}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	tailer, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}
	if _, err := tailer.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if err := otlpHandler.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	spans, err := ts.ListByTraceID(ctx, deriveTraceID(sessionID))
	if err != nil {
		t.Fatalf("ListByTraceID: %v", err)
	}
	foundTool := false
	for _, sp := range spans {
		if sp.ToolName == "bash" {
			foundTool = true
			if strings.Contains(sp.ToolArgsJSON, leakedPass) {
				t.Fatalf("escaped secret leaked in ToolArgsJSON: %s", sp.ToolArgsJSON)
			}
			if !strings.Contains(sp.ToolArgsJSON, "[REDACTED]") {
				t.Fatalf("expected [REDACTED] in ToolArgsJSON, got: %s", sp.ToolArgsJSON)
			}
		}
	}
	if !foundTool {
		t.Fatalf("expected bash execute_tool span in TraceStore")
	}
}

func TestPiTailer_EnforcesBatchSizeWithinOversizedAssistantTurn(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionID := "01a27b31-5002-7000-8000-000000000002"
	sessionPath := filepath.Join(sessionsDir, "2026-12-15_"+sessionID+".jsonl")

	// Build 1 assistant turn with 9 tool calls -> 10 spans total, with BatchSize=4 -> chunks 4, 4, 2.
	var toolCalls []string
	for i := 0; i < 9; i++ {
		toolCalls = append(toolCalls, `{"type":"toolCall","id":"c`+itoa(i)+`","name":"read","arguments":{"idx":`+itoa(i)+`}}`)
	}
	header := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"2026-12-15T20:00:00Z","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n"
	oversizedTurn := `{"type":"message","id":"a1","timestamp":"2026-12-15T20:00:02Z","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"toolUse","durationMs":400,"usage":{"input":100,"output":20},"content":[` + strings.Join(toolCalls, ",") + `]}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(header+oversizedTurn), 0o644); err != nil {
		t.Fatal(err)
	}

	var (
		mu          sync.Mutex
		batchSizes  []int
		spanIDLists [][]string
		postNum     atomic.Int32
		failPostNum atomic.Int32
	)
	failPostNum.Store(2) // Fail chunk 2 on first scan; cursor must NOT advance past oversizedTurn.

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/traces" {
			var req piOTLPJSONExportRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode OTLP: %v", err)
				http.Error(w, "bad", 400)
				return
			}
			spans := req.ResourceSpans[0].ScopeSpans[0].Spans
			ids := make([]string, len(spans))
			for i, s := range spans {
				ids[i] = s.SpanID
			}
			mu.Lock()
			batchSizes = append(batchSizes, len(spans))
			spanIDLists = append(spanIDLists, ids)
			mu.Unlock()
			if postNum.Add(1) == failPostNum.Load() {
				http.Error(w, "too many requests", http.StatusTooManyRequests)
				return
			}
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	ctx := context.Background()
	tailer1, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile, BatchSize: 4})
	if err != nil {
		t.Fatalf("NewPiTailer(1): %v", err)
	}
	if _, err := tailer1.ScanOnce(ctx); err == nil {
		t.Fatalf("expected ScanOnce(1) to fail on chunk 2 HTTP 429")
	}

	// Cursor must NOT have advanced past oversizedTurn.
	cs := newPiCursorStore(cursorFile)
	if err := cs.Load(); err != nil {
		t.Fatalf("Load(1): %v", err)
	}
	if cur, ok := cs.Get("2026-12-15_" + sessionID + ".jsonl"); ok && cur.Offset >= int64(len(header)+len(oversizedTurn)) {
		t.Fatalf("cursor improperly advanced past failed oversized turn: offset=%d", cur.Offset)
	}

	// Retry: all 3 chunks (4, 4, 2) must succeed with <= BatchSize spans and deterministic span IDs.
	failPostNum.Store(0)
	tailer2, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile, BatchSize: 4})
	if err != nil {
		t.Fatalf("NewPiTailer(2): %v", err)
	}
	stats2, err := tailer2.ScanOnce(ctx)
	if err != nil {
		t.Fatalf("ScanOnce(2) retry failed: %v", err)
	}
	if stats2.SpansShipped != 10 {
		t.Fatalf("ScanOnce(2) SpansShipped = %d, want 10", stats2.SpansShipped)
	}

	mu.Lock()
	defer mu.Unlock()
	// Posts: [4, 4(failed)] from ScanOnce(1), then [4, 4, 2] from ScanOnce(2).
	wantSizes := []int{4, 4, 4, 4, 2}
	if len(batchSizes) != len(wantSizes) {
		t.Fatalf("batchSizes = %v, want %v", batchSizes, wantSizes)
	}
	for i, want := range wantSizes {
		if batchSizes[i] != want {
			t.Fatalf("batchSizes[%d] = %d, want %d (all=%v)", i, batchSizes[i], want, batchSizes)
		}
	}
	// Deterministic span IDs: chunk 1 and chunk 2 on retry match the exact IDs from attempt 1.
	for i := 0; i < 4; i++ {
		if spanIDLists[0][i] != spanIDLists[2][i] || spanIDLists[1][i] != spanIDLists[3][i] {
			t.Fatalf("span IDs not deterministic across retry: attempt1=%v,%v attempt2=%v,%v", spanIDLists[0], spanIDLists[1], spanIDLists[2], spanIDLists[3])
		}
	}

	cs2 := newPiCursorStore(cursorFile)
	if err := cs2.Load(); err != nil {
		t.Fatalf("Load(2): %v", err)
	}
	if cur, ok := cs2.Get("2026-12-15_" + sessionID + ".jsonl"); !ok || cur.Offset != int64(len(header)+len(oversizedTurn)) {
		t.Fatalf("cursor did not advance after all chunks succeeded: ok=%v cur=%+v", ok, cur)
	}
}

func TestPiTailer_NoHeartbeatForMalformedOrUnrelatedJSONL(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	path := filepath.Join(sessionsDir, "2026-12-15_unrelated.jsonl")
	content := "\n{not valid json\n{\"foo\":\"bar\"}\n{\"type\":\"unknown\",\"id\":\"x\"}\n{\"type\":\"message\",\"message\":{\"role\":\"invalid\"}}\n"
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	var hbPosts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Path == "/api/agents/heartbeat" {
			hbPosts.Add(1)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	tailer, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}
	stats, err := tailer.ScanOnce(context.Background())
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if stats.PresenceSent != 0 || hbPosts.Load() != 0 {
		t.Fatalf("expected 0 heartbeats for malformed/unrelated JSONL, got stats=%+v hbPosts=%d", stats, hbPosts.Load())
	}
}

func TestPiTailer_CumulativeCacheWriteTokensAcrossScansAndRestart(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionID := "01a27b31-5004-7000-8000-000000000004"
	sessionPath := filepath.Join(sessionsDir, "2026-12-15_"+sessionID+".jsonl")

	var (
		mu         sync.Mutex
		heartbeats []map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/api/agents/heartbeat" {
			var m map[string]any
			if err := json.Unmarshal(body, &m); err == nil {
				mu.Lock()
				heartbeats = append(heartbeats, m)
				mu.Unlock()
			}
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	scan1 := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"2026-12-15T20:00:00Z","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n" +
		`{"type":"message","id":"a1","timestamp":"2026-12-15T20:00:02Z","message":{"role":"assistant","model":"claude-sonnet-4","stopReason":"stop","durationMs":300,"usage":{"input":100,"output":40,"cacheRead":200,"cacheWrite":300},"content":[{"type":"text","text":"turn 1"}]}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(scan1), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	tailer1, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile})
	if err != nil {
		t.Fatalf("NewPiTailer(1): %v", err)
	}
	if _, err := tailer1.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce(1): %v", err)
	}

	// Append turn 2 and scan with a fresh tailer loaded from cursor file.
	turn2 := `{"type":"message","id":"a2","timestamp":"2026-12-15T20:00:05Z","message":{"role":"assistant","model":"claude-sonnet-4","stopReason":"stop","durationMs":200,"usage":{"input":50,"output":20,"cacheRead":100,"cacheWrite":150},"content":[{"type":"text","text":"turn 2"}]}}` + "\n"
	f, err := os.OpenFile(sessionPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(turn2); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	tailer2, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile})
	if err != nil {
		t.Fatalf("NewPiTailer(2): %v", err)
	}
	if _, err := tailer2.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce(2): %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(heartbeats) != 2 {
		t.Fatalf("expected 2 heartbeats, got %d", len(heartbeats))
	}
	if got := heartbeats[0]["token_cache_write"]; got != float64(300) {
		t.Fatalf("hb1 token_cache_write = %v, want 300", got)
	}
	if got := heartbeats[0]["token_input_total"]; got != float64(600) {
		t.Fatalf("hb1 token_input_total = %v, want 600 (100+200+300)", got)
	}
	if got := heartbeats[1]["token_cache_write"]; got != float64(450) {
		t.Fatalf("hb2 cumulative token_cache_write = %v, want 450", got)
	}
	if got := heartbeats[1]["token_input_total"]; got != float64(900) {
		t.Fatalf("hb2 cumulative token_input_total = %v, want 900 (150+300+450)", got)
	}
}

func TestPiTailer_NewUserMessageResetsPendingFailedStatusToWorking(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionID := "01a27b31-5005-7000-8000-000000000005"
	sessionPath := filepath.Join(sessionsDir, "2026-12-15_"+sessionID+".jsonl")

	scan1 := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"2026-12-15T20:00:00Z","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n" +
		`{"type":"message","id":"a1","timestamp":"2026-12-15T20:00:02Z","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"error","errorMessage":"boom","durationMs":100,"usage":{"input":10,"output":5},"content":[]}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(scan1), 0o644); err != nil {
		t.Fatal(err)
	}

	var (
		failHB     atomic.Bool
		mu         sync.Mutex
		heartbeats []map[string]any
	)
	failHB.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/api/agents/heartbeat" {
			if failHB.Load() {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			var m map[string]any
			if err := json.Unmarshal(body, &m); err == nil {
				mu.Lock()
				heartbeats = append(heartbeats, m)
				mu.Unlock()
			}
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	ctx := context.Background()
	tailer1, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile})
	if err != nil {
		t.Fatalf("NewPiTailer(1): %v", err)
	}
	if _, err := tailer1.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce(1): %v", err)
	}

	// Append a new user message starting a fresh turn, then allow heartbeat to succeed.
	newUserLine := `{"type":"message","id":"u2","timestamp":"2026-12-15T20:00:10Z","message":{"role":"user","content":[{"type":"text","text":"Try again please"}]}}` + "\n"
	f, err := os.OpenFile(sessionPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(newUserLine); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	failHB.Store(false)
	tailer2, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile})
	if err != nil {
		t.Fatalf("NewPiTailer(2): %v", err)
	}
	if _, err := tailer2.ScanOnce(ctx); err != nil {
		t.Fatalf("ScanOnce(2): %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(heartbeats) != 1 {
		t.Fatalf("expected 1 heartbeat, got %d", len(heartbeats))
	}
	if got := heartbeats[0]["status"]; got != "working" {
		t.Fatalf("expected new user message to reset status from failed to working, got %v", got)
	}
}

func TestPiTailer_OldMtimeWithTimestamplessAssistantDoesNotSendHeartbeat(t *testing.T) {
	t.Parallel()

	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionID := "01a27b31-5006-7000-8000-000000000006"
	sessionPath := filepath.Join(sessionsDir, "2026-12-15_"+sessionID+".jsonl")

	fixedNow := time.Date(2026, 12, 15, 21, 0, 0, 0, time.UTC)
	twoHoursAgo := fixedNow.Add(-2 * time.Hour)

	// Assistant message intentionally omits both top-level timestamp and message.timestamp.
	lines := `{"type":"session","version":3,"id":"` + sessionID + `","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n" +
		`{"type":"message","id":"a1","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"stop","durationMs":300,"usage":{"input":40,"output":10},"content":[{"type":"text","text":"old no-ts reply"}]}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(sessionPath, twoHoursAgo, twoHoursAgo); err != nil {
		t.Fatal(err)
	}

	var tracePosts, hbPosts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/v1/traces":
			tracePosts.Add(1)
		case "/api/agents/heartbeat":
			hbPosts.Add(1)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	tailer, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}
	tailer.nowFn = func() time.Time { return fixedNow }

	stats, err := tailer.ScanOnce(context.Background())
	if err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}
	if stats.SpansShipped != 1 || tracePosts.Load() != 1 {
		t.Fatalf("expected OTLP span shipped for timestamp-less old file, got stats=%+v tracePosts=%d", stats, tracePosts.Load())
	}
	if stats.PresenceSent != 0 || hbPosts.Load() != 0 {
		t.Fatalf("expected 0 heartbeats for old-mtime file with timestamp-less assistant message, got stats=%+v hbPosts=%d", stats, hbPosts.Load())
	}
}

func TestPiResumeCommand_ValidatesSessionID(t *testing.T) {
	t.Parallel()

	validIDs := []string{
		"01a27b31-b594-7272-a909-c6f94f00269c", // UUIDv7
		"22222222-3333-4444-5555-666666666666", // UUIDv4
		"session_1.2-abcXYZ",
	}
	for _, id := range validIDs {
		if !isValidPiSessionID(id) {
			t.Fatalf("expected valid session ID %q", id)
		}
		if got := piResumeCommand(id); got != "pi --session "+id {
			t.Fatalf("piResumeCommand(%q) = %q, want %q", id, got, "pi --session "+id)
		}
	}

	invalidIDs := []string{
		"",
		"-leading-dash",
		"--exec=sh",
		"abc;id",
		"abc$(whoami)",
		"abc`id`",
		"abc def",
		"abc\nid",
		"../etc/passwd",
		strings.Repeat("a", 129),
	}
	for _, id := range invalidIDs {
		if isValidPiSessionID(id) {
			t.Fatalf("expected invalid session ID %q to be rejected", id)
		}
		if got := piResumeCommand(id); got != "" {
			t.Fatalf("piResumeCommand(%q) = %q, want empty", id, got)
		}
	}

	// End-to-end: crafted session ID in JSONL must omit resume_command in heartbeat.
	sessionsDir := t.TempDir()
	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	sessionPath := filepath.Join(sessionsDir, "crafted.jsonl")
	craftedID := "abc;echo pwned"
	lines := `{"type":"session","version":3,"id":"` + craftedID + `","timestamp":"2026-12-15T20:00:00Z","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n" +
		`{"type":"message","id":"a1","timestamp":"2026-12-15T20:00:02Z","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"stop","durationMs":100,"usage":{"input":10,"output":5},"content":[{"type":"text","text":"hi"}]}}` + "\n"
	if err := os.WriteFile(sessionPath, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}

	var (
		mu         sync.Mutex
		heartbeats []map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/api/agents/heartbeat" {
			var m map[string]any
			if err := json.Unmarshal(body, &m); err == nil {
				mu.Lock()
				heartbeats = append(heartbeats, m)
				mu.Unlock()
			}
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	tailer, err := NewPiTailer(PiTailerOptions{SessionsDir: sessionsDir, Endpoint: srv.URL, CursorFile: cursorFile})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}
	if _, err := tailer.ScanOnce(context.Background()); err != nil {
		t.Fatalf("ScanOnce: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(heartbeats) != 1 {
		t.Fatalf("expected 1 heartbeat, got %d", len(heartbeats))
	}
	if got, exists := heartbeats[0]["resume_command"]; exists && got != "" {
		t.Fatalf("crafted session ID must omit resume_command, got %v", got)
	}
}

func TestPiTailer_RejectsJSONLSymlinkPointingOutsideSessionsDir(t *testing.T) {
	t.Parallel()

	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "secret-outside.jsonl")
	sessionID := "01a27b31-6001-7000-8000-000000000001"
	lines := `{"type":"session","version":3,"id":"` + sessionID + `","timestamp":"2026-12-15T20:00:00Z","cwd":"/Users/alice/dev/tree-db/treedb"}` + "\n" +
		`{"type":"message","id":"a1","timestamp":"2026-12-15T20:00:02Z","message":{"role":"assistant","model":"gpt-5.6-sol","stopReason":"stop","durationMs":100,"usage":{"input":10,"output":5},"content":[{"type":"text","text":"outside secret"}]}}` + "\n"
	if err := os.WriteFile(outsideFile, []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}

	realSessionsDir := filepath.Join(t.TempDir(), "real-sessions")
	if err := os.MkdirAll(realSessionsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Symlink inside sessionsDir pointing to a valid .jsonl outside sessionsDir must be rejected.
	if err := os.Symlink(outsideFile, filepath.Join(realSessionsDir, "escape.jsonl")); err != nil {
		t.Fatal(err)
	}

	// Symlinked sessionsDir root itself must remain supported.
	symRoot := filepath.Join(t.TempDir(), "sym-sessions-root")
	if err := os.Symlink(realSessionsDir, symRoot); err != nil {
		t.Fatal(err)
	}

	var tracePosts, hbPosts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/v1/traces":
			tracePosts.Add(1)
		case "/api/agents/heartbeat":
			hbPosts.Add(1)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	cursorFile := filepath.Join(t.TempDir(), "pi-cursors.json")
	tailer, err := NewPiTailer(PiTailerOptions{SessionsDir: symRoot, Endpoint: srv.URL, CursorFile: cursorFile})
	if err != nil {
		t.Fatalf("NewPiTailer: %v", err)
	}

	stats1, err := tailer.ScanOnce(context.Background())
	if err != nil {
		t.Fatalf("ScanOnce(1): %v", err)
	}
	if stats1.FilesScanned != 0 || stats1.SpansShipped != 0 || stats1.PresenceSent != 0 || tracePosts.Load() != 0 || hbPosts.Load() != 0 {
		t.Fatalf("symlink .jsonl inside sessionsDir must not be scanned/exported, got stats=%+v traces=%d hb=%d", stats1, tracePosts.Load(), hbPosts.Load())
	}

	// Place a real regular .jsonl inside the symlinked sessions root and confirm it still works.
	if err := os.WriteFile(filepath.Join(realSessionsDir, "legit.jsonl"), []byte(lines), 0o644); err != nil {
		t.Fatal(err)
	}
	stats2, err := tailer.ScanOnce(context.Background())
	if err != nil {
		t.Fatalf("ScanOnce(2): %v", err)
	}
	if stats2.FilesScanned != 1 || stats2.SpansShipped != 1 || tracePosts.Load() != 1 {
		t.Fatalf("expected regular .jsonl under symlinked sessions root to ship, got stats=%+v traces=%d", stats2, tracePosts.Load())
	}
}

func TestDerivePiActiveRepo_DoesNotBlockOnGitMetadataFIFOs(t *testing.T) {
	t.Parallel()

	// 1. FIFO directly at <repo>/.git must not block derivePiActiveRepo.
	fifoGitDir := filepath.Join(t.TempDir(), "fifo-dotgit-repo")
	if err := os.MkdirAll(fifoGitDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(fifoGitDir, ".git"), 0o644); err != nil {
		t.Skipf("mkfifo unsupported on this platform: %v", err)
	}
	if got := derivePiActiveRepo(fifoGitDir); got != "fifo-dotgit-repo" {
		t.Fatalf("derivePiActiveRepo(fifo .git) = %q, want fifo-dotgit-repo", got)
	}

	// 2. FIFO at <repo>/.git/config must not block derivePiActiveRepo.
	fifoCfgDir := filepath.Join(t.TempDir(), "fifo-gitconfig-repo")
	if err := os.MkdirAll(filepath.Join(fifoCfgDir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(fifoCfgDir, ".git", "config"), 0o644); err != nil {
		t.Skipf("mkfifo unsupported on this platform: %v", err)
	}
	if got := derivePiActiveRepo(fifoCfgDir); got != "fifo-gitconfig-repo" {
		t.Fatalf("derivePiActiveRepo(fifo .git/config) = %q, want fifo-gitconfig-repo", got)
	}
}
