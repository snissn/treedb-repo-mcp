package mcpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

	"github.com/snissn/gomap/TreeDB/collections/embedding"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/coord"
	"github.com/snissn/treedb-repo-mcp/internal/daemon"
	"github.com/snissn/treedb-repo-mcp/internal/ingest"
	"github.com/snissn/treedb-repo-mcp/internal/store"
	"github.com/snissn/treedb-repo-mcp/internal/telemetry"
)

const (
	semOverlapDetProvider  = "sem_overlap_det_v1"
	semOverlapFailProvider = "sem_overlap_fail_v1"
	semOverlapSlowProvider = "sem_overlap_slow_v1"
)

var (
	registerSemOverlapProvidersOnce sync.Once
	semOverlapDetCalls              atomic.Int64
)

type topicDetEmbedder struct {
	dims int
}

func (e *topicDetEmbedder) Dimensions() int { return e.dims }

func (e *topicDetEmbedder) EmbedBatch(ctx context.Context, texts [][]byte) ([][]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	semOverlapDetCalls.Add(1)
	out := make([][]float32, len(texts))
	for i, raw := range texts {
		low := strings.ToLower(string(raw))
		vec := make([]float32, e.dims)
		// Topic 0: WAL / compaction / recovery
		if strings.Contains(low, "compaction") || strings.Contains(low, "wal") || strings.Contains(low, "recovery") || strings.Contains(low, "vlog") {
			vec[0] += 1.0
		}
		// Topic 1: OAuth / billing / invoice
		if strings.Contains(low, "oauth") || strings.Contains(low, "billing") || strings.Contains(low, "invoice") || strings.Contains(low, "jwt") {
			vec[1] += 1.0
		}
		// Topic 2: UI / dashboard / css / sidebar
		if strings.Contains(low, "dashboard") || strings.Contains(low, "css") || strings.Contains(low, "sidebar") || strings.Contains(low, "styling") {
			vec[2] += 1.0
		}
		// Slight secondary weight for latency/metrics keywords to produce distinct
		// high-similarity scores (< 1.0, >= 0.78) when combined with a primary topic.
		if strings.Contains(low, "latency") || strings.Contains(low, "metrics") {
			vec[3] += 0.25
		}
		var sumSq float64
		for _, v := range vec {
			sumSq += float64(v) * float64(v)
		}
		if sumSq == 0 {
			vec[e.dims-1] = 1.0
		} else {
			inv := float32(1.0 / math.Sqrt(sumSq))
			for d := range vec {
				vec[d] *= inv
			}
		}
		out[i] = vec
	}
	return out, nil
}

type failingEmbedder struct {
	dims int
}

func (e *failingEmbedder) Dimensions() int { return e.dims }

func (e *failingEmbedder) EmbedBatch(_ context.Context, _ [][]byte) ([][]float32, error) {
	return nil, errors.New("synthetic embedder failure")
}

type slowEmbedder struct {
	dims int
}

func (e *slowEmbedder) Dimensions() int { return e.dims }

func (e *slowEmbedder) EmbedBatch(ctx context.Context, _ [][]byte) ([][]float32, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(3 * time.Second):
		return nil, errors.New("unexpected slow embedder completion")
	}
}

func ensureSemOverlapTestProviders() {
	registerSemOverlapProvidersOnce.Do(func() {
		_ = embedding.DefaultRegistry().Register(semOverlapDetProvider, func(cfg embedding.Config) (embedding.Embedder, error) {
			dims := cfg.Dimensions
			if dims < 4 {
				dims = 4
			}
			return &topicDetEmbedder{dims: dims}, nil
		})
		_ = embedding.DefaultRegistry().Register(semOverlapFailProvider, func(cfg embedding.Config) (embedding.Embedder, error) {
			return &failingEmbedder{dims: cfg.Dimensions}, nil
		})
		_ = embedding.DefaultRegistry().Register(semOverlapSlowProvider, func(cfg embedding.Config) (embedding.Embedder, error) {
			return &slowEmbedder{dims: cfg.Dimensions}, nil
		})
	})
}

func openSemOverlapTestStore(t *testing.T, repoSlug, provider, model string, items []ingest.GitHubItem) *store.Store {
	t.Helper()
	ensureSemOverlapTestProviders()
	repoDir := t.TempDir()
	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatalf("DefaultConfig: %v", err)
	}
	cfg.DataDir = filepath.Join(t.TempDir(), "data")
	cfg.GitHubRepo = repoSlug
	cfg.DisableGitHub = true
	cfg.DisableWatch = true
	if provider != "" {
		cfg.Embedding = config.EmbeddingConfig{
			Provider:   provider,
			Model:      model,
			Dimensions: 4,
		}
	}
	st, err := store.Open(cfg, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if len(items) > 0 {
		if _, _, err := ingest.IndexGitHubItems(context.Background(), st, items); err != nil {
			t.Fatalf("IndexGitHubItems: %v", err)
		}
		if err := st.PutSyncState("github", store.SyncStateRecord{
			SchemaVersion: store.SchemaVersion,
			GitHubRepo:    repoSlug,
			IssuesCount:   len(items),
			SyncedAt:      time.Now().UTC(),
		}); err != nil {
			t.Fatalf("PutSyncState: %v", err)
		}
	}
	return st
}

type testMCPContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

func postTestMCPTool(t *testing.T, url string, headers map[string]string, name string, args map[string]any) ([]testMCPContent, bool) {
	t.Helper()
	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      name,
			"arguments": args,
		},
	}
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal %s: %v", name, err)
	}
	req, err := http.NewRequest(http.MethodPost, url+"/mcp", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("new request %s: %v", name, err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /mcp %s: %v", name, err)
	}
	defer resp.Body.Close()
	var env struct {
		Result struct {
			Content []testMCPContent `json:"content"`
			IsError bool             `json:"isError"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		t.Fatalf("decode %s: %v", name, err)
	}
	return env.Result.Content, env.Result.IsError
}

func TestSemanticOverlapAgentLeaseAndRegisterTurnStandalone(t *testing.T) {
	now := time.Now().UTC()
	st := openSemOverlapTestStore(t, "snissn/demo", semOverlapDetProvider, t.Name(), []ingest.GitHubItem{
		{
			Kind:      "issue",
			NodeID:    "GH_42",
			Number:    42,
			Title:     "Fix TreeDB WAL compaction recovery crash",
			Body:      "WAL replay fails during compaction recovery.",
			State:     "open",
			Author:    "alice",
			URL:       "https://github.com/snissn/demo/issues/42",
			Labels:    []string{"bug", "storage"},
			CreatedAt: now.Add(-2 * time.Hour),
			UpdatedAt: now.Add(-1 * time.Hour),
		},
		{
			Kind:      "issue",
			NodeID:    "GH_43",
			Number:    43,
			Title:     "Add OAuth billing invoice webhook",
			Body:      "Billing webhook support.",
			State:     "open",
			Author:    "bob",
			URL:       "https://github.com/snissn/demo/issues/43",
			Labels:    []string{"billing"},
			CreatedAt: now.Add(-2 * time.Hour),
			UpdatedAt: now.Add(-1 * time.Hour),
		},
		{
			Kind:      "issue",
			NodeID:    "GH_44",
			Number:    44,
			Title:     "Closed TreeDB WAL compaction recovery crash",
			Body:      "Already resolved.",
			State:     "closed",
			Author:    "alice",
			URL:       "https://github.com/snissn/demo/issues/44",
			CreatedAt: now.Add(-3 * time.Hour),
			UpdatedAt: now.Add(-2 * time.Hour),
		},
		{
			Kind:        "pr",
			NodeID:      "GH_45",
			Number:      45,
			Title:       "Bot WAL compaction recovery bump",
			Body:        "Automated PR.",
			State:       "open",
			Author:      "dependabot[bot]",
			AuthorIsBot: true,
			URL:         "https://github.com/snissn/demo/pull/45",
			CreatedAt:   now.Add(-1 * time.Hour),
			UpdatedAt:   now.Add(-30 * time.Minute),
		},
	})

	srv := New(st, nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Seed active peer lease (agent-alpha / session-alpha).
	alphaOut, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "snissn/demo#lease-alpha",
		"repo":       "snissn/demo",
		"agent_id":   "agent-alpha",
		"session_id": "session-alpha",
		"summary":    "Fixing TreeDB WAL compaction recovery on crash",
		"ttl_sec":    600,
	})
	if isErr {
		t.Fatalf("seed agent-alpha lease failed: %+v", alphaOut)
	}

	// Seed recently active ("online", no lease) peer session (agent-beta / session-beta).
	betaOut, isErr := postTestMCPTool(t, ts.URL, nil, "register_turn", map[string]any{
		"agent_id":   "agent-beta",
		"session_id": "session-beta",
		"repo":       "snissn/demo",
		"status":     "working",
		"summary":    "Investigating TreeDB WAL compaction recovery latency metrics",
	})
	if isErr {
		t.Fatalf("seed agent-beta turn failed: %+v", betaOut)
	}

	// 1. Acquire lease by peer agent-gamma on overlapping topic:
	// must surface active_lease (agent-alpha), active_session (agent-beta, in "online" state),
	// and open_github_issue (#42), in at most ONE batched embedder RPC, without duplicating
	// agent-alpha or leaking #43/#44/#45.
	callsBeforeGamma := semOverlapDetCalls.Load()
	gammaOut, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "snissn/demo#lease-gamma",
		"repo":       "snissn/demo",
		"agent_id":   "agent-gamma",
		"session_id": "session-gamma",
		"summary":    "Debugging TreeDB WAL compaction recovery bug",
		"ttl_sec":    600,
	})
	if isErr {
		t.Fatalf("agent-gamma acquire failed: %+v", gammaOut)
	}
	if delta := semOverlapDetCalls.Load() - callsBeforeGamma; delta != 1 {
		t.Fatalf("expected exactly 1 batched embedder RPC for agent-gamma acquire, got %d", delta)
	}
	if len(gammaOut) != 2 {
		t.Fatalf("expected 2 content blocks (JSON + overlap notice), got %d: %+v", len(gammaOut), gammaOut)
	}
	var gammaRes struct {
		coord.LeaseResult
		SemanticOverlaps []SemanticOverlap `json:"semantic_overlaps"`
	}
	if err := json.Unmarshal([]byte(gammaOut[0].Text), &gammaRes); err != nil {
		t.Fatalf("Content[0] is not valid JSON: %v\nraw=%s", err, gammaOut[0].Text)
	}
	if !gammaRes.OK || !gammaRes.Acquired || gammaRes.Lease == nil || gammaRes.Lease.Resource != "snissn/demo#lease-gamma" {
		t.Fatalf("unexpected LeaseResult: %+v", gammaRes.LeaseResult)
	}
	if len(gammaRes.SemanticOverlaps) > maxSemanticOverlapResults {
		t.Fatalf("expected <= %d overlaps, got %d", maxSemanticOverlapResults, len(gammaRes.SemanticOverlaps))
	}
	var sawAlphaLease, sawAlphaSession, sawBetaSession, sawIssue42 bool
	for i, ov := range gammaRes.SemanticOverlaps {
		if i > 0 && gammaRes.SemanticOverlaps[i-1].Score < ov.Score {
			t.Fatalf("overlaps not sorted descending by score: %+v", gammaRes.SemanticOverlaps)
		}
		if ov.Score < defaultSemanticOverlapThreshold {
			t.Fatalf("overlap below threshold: %+v", ov)
		}
		switch {
		case ov.Kind == "active_lease" && ov.AgentID == "agent-alpha":
			sawAlphaLease = true
		case ov.Kind == "active_session" && ov.AgentID == "agent-alpha":
			sawAlphaSession = true
		case ov.Kind == "active_session" && ov.AgentID == "agent-beta":
			sawBetaSession = true
		case ov.Kind == "open_github_issue" && ov.Number == 42:
			sawIssue42 = true
		case ov.Number == 43 || ov.Number == 44 || ov.Number == 45:
			t.Fatalf("unexpected non-matching/closed/bot GitHub overlap: %+v", ov)
		}
	}
	if !sawAlphaLease || !sawBetaSession || !sawIssue42 {
		t.Fatalf("missing expected overlaps (alphaLease=%v betaSession=%v issue42=%v): %+v", sawAlphaLease, sawBetaSession, sawIssue42, gammaRes.SemanticOverlaps)
	}
	if sawAlphaSession {
		t.Fatalf("agent-alpha active lease was duplicated as active_session: %+v", gammaRes.SemanticOverlaps)
	}
	if !strings.Contains(gammaOut[1].Text, "[TREEDB SEMANTIC OVERLAP:") ||
		!strings.Contains(gammaOut[1].Text, "agent-alpha") ||
		!strings.Contains(gammaOut[1].Text, "agent-beta") ||
		!strings.Contains(gammaOut[1].Text, "#42") {
		t.Fatalf("unexpected overlap notice block: %s", gammaOut[1].Text)
	}

	// 2. Self-exclusion across session aliases:
	// agent-alpha-alias sharing session-alpha must NOT see agent-alpha's lease or session.
	aliasOut, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "snissn/demo#lease-alpha-2",
		"repo":       "snissn/demo",
		"agent_id":   "agent-alpha-alias",
		"session_id": "session-alpha",
		"summary":    "Debugging TreeDB WAL compaction recovery bug",
		"ttl_sec":    600,
	})
	if isErr {
		t.Fatalf("agent-alpha-alias acquire failed: %+v", aliasOut)
	}
	var aliasRes struct {
		coord.LeaseResult
		SemanticOverlaps []SemanticOverlap `json:"semantic_overlaps"`
	}
	if err := json.Unmarshal([]byte(aliasOut[0].Text), &aliasRes); err != nil {
		t.Fatalf("decode alias acquire: %v", err)
	}
	var aliasSawBeta, aliasSaw42 bool
	for _, ov := range aliasRes.SemanticOverlaps {
		if ov.AgentID == "agent-alpha" || ov.AgentID == "agent-alpha-alias" {
			t.Fatalf("self-exclusion failed across session-alpha alias: %+v", ov)
		}
		if ov.Kind == "active_session" && ov.AgentID == "agent-beta" {
			aliasSawBeta = true
		}
		if ov.Kind == "open_github_issue" && ov.Number == 42 {
			aliasSaw42 = true
		}
	}
	if !aliasSawBeta || !aliasSaw42 {
		t.Fatalf("expected peer overlaps (beta=%v issue42=%v) for agent-alpha-alias, got %+v", aliasSawBeta, aliasSaw42, aliasRes.SemanticOverlaps)
	}

	// Self-exclusion on register_turn(working) across session-alpha alias as well.
	aliasTurnOut, isErr := postTestMCPTool(t, ts.URL, nil, "register_turn", map[string]any{
		"agent_id":   "agent-alpha-alias",
		"session_id": "session-alpha",
		"repo":       "snissn/demo",
		"status":     "working",
		"summary":    "Debugging TreeDB WAL compaction recovery bug",
	})
	if isErr {
		t.Fatalf("agent-alpha-alias register_turn failed: %+v", aliasTurnOut)
	}
	var aliasTurnRes struct {
		coord.TurnRecord
		SemanticOverlaps []SemanticOverlap `json:"semantic_overlaps"`
	}
	if err := json.Unmarshal([]byte(aliasTurnOut[0].Text), &aliasTurnRes); err != nil {
		t.Fatalf("decode alias turn: %v", err)
	}
	for _, ov := range aliasTurnRes.SemanticOverlaps {
		if ov.AgentID == "agent-alpha" || ov.AgentID == "agent-alpha-alias" {
			t.Fatalf("register_turn self-exclusion failed across session-alpha alias: %+v", ov)
		}
	}

	// 3. Explicit task_ref="#42" excludes issue #42 while keeping peer overlaps.
	deltaOut, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "snissn/demo#lease-delta",
		"repo":       "snissn/demo",
		"agent_id":   "agent-delta",
		"session_id": "session-delta",
		"task_ref":   "#42",
		"summary":    "Debugging TreeDB WAL compaction recovery bug",
		"ttl_sec":    600,
	})
	if isErr {
		t.Fatalf("agent-delta acquire failed: %+v", deltaOut)
	}
	var deltaRes struct {
		coord.LeaseResult
		SemanticOverlaps []SemanticOverlap `json:"semantic_overlaps"`
	}
	if err := json.Unmarshal([]byte(deltaOut[0].Text), &deltaRes); err != nil {
		t.Fatalf("decode delta acquire: %v", err)
	}
	var deltaSawPeer bool
	for _, ov := range deltaRes.SemanticOverlaps {
		if ov.Kind == "open_github_issue" && ov.Number == 42 {
			t.Fatalf("expected task_ref=#42 to exclude issue #42: %+v", deltaRes.SemanticOverlaps)
		}
		if ov.Kind == "active_lease" || ov.Kind == "active_session" {
			deltaSawPeer = true
		}
	}
	if !deltaSawPeer {
		t.Fatalf("expected peer overlaps when excluding #42, got %+v", deltaRes.SemanticOverlaps)
	}

	// Also exclude #42 when referenced in resource itself.
	resExclOut, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "snissn/demo#42",
		"repo":       "snissn/demo",
		"agent_id":   "agent-delta-2",
		"session_id": "session-delta-2",
		"summary":    "Debugging TreeDB WAL compaction recovery bug",
		"ttl_sec":    600,
	})
	if isErr {
		t.Fatalf("agent-delta-2 acquire failed: %+v", resExclOut)
	}
	var resExcl struct {
		coord.LeaseResult
		SemanticOverlaps []SemanticOverlap `json:"semantic_overlaps"`
	}
	if err := json.Unmarshal([]byte(resExclOut[0].Text), &resExcl); err != nil {
		t.Fatalf("decode resExcl acquire: %v", err)
	}
	for _, ov := range resExcl.SemanticOverlaps {
		if ov.Kind == "open_github_issue" && ov.Number == 42 {
			t.Fatalf("expected resource=snissn/demo#42 to exclude issue #42: %+v", resExcl.SemanticOverlaps)
		}
	}

	// 4. Unrelated topic yields zero overlaps and len(Content) == 1.
	epsOut, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "snissn/demo#lease-eps",
		"repo":       "snissn/demo",
		"agent_id":   "agent-epsilon",
		"session_id": "session-epsilon",
		"summary":    "Redesigning sidebar CSS dashboard styling layout",
		"ttl_sec":    600,
	})
	if isErr {
		t.Fatalf("agent-epsilon acquire failed: %+v", epsOut)
	}
	if len(epsOut) != 1 {
		t.Fatalf("expected len(Content)==1 for unrelated topic, got %d: %+v", len(epsOut), epsOut)
	}
	if strings.Contains(epsOut[0].Text, "semantic_overlaps") {
		t.Fatalf("expected zero semantic_overlaps on unrelated topic: %s", epsOut[0].Text)
	}

	// 5. Standalone coord.Service register_turn:
	// status="working" (and default omitted status) surfaces overlaps; status="done" does NOT.
	turnWorkOut, isErr := postTestMCPTool(t, ts.URL, nil, "register_turn", map[string]any{
		"agent_id":   "agent-zeta",
		"session_id": "session-zeta",
		"repo":       "snissn/demo",
		"status":     "working",
		"summary":    "Fixing TreeDB WAL compaction recovery path",
	})
	if isErr {
		t.Fatalf("standalone register_turn(working) failed: %+v", turnWorkOut)
	}
	if len(turnWorkOut) != 2 || !strings.Contains(turnWorkOut[1].Text, "[TREEDB SEMANTIC OVERLAP:") {
		t.Fatalf("expected overlap notice on standalone register_turn(working), got %+v", turnWorkOut)
	}
	var turnWorkRec struct {
		coord.TurnRecord
		SemanticOverlaps []SemanticOverlap `json:"semantic_overlaps"`
	}
	if err := json.Unmarshal([]byte(turnWorkOut[0].Text), &turnWorkRec); err != nil {
		t.Fatalf("decode standalone register_turn(working): %v", err)
	}
	if turnWorkRec.Status != "working" || len(turnWorkRec.SemanticOverlaps) == 0 {
		t.Fatalf("unexpected standalone register_turn(working) result: %+v", turnWorkRec)
	}
	for _, ov := range turnWorkRec.SemanticOverlaps {
		if ov.AgentID == "agent-zeta" {
			t.Fatalf("register_turn reported caller itself as overlap: %+v", ov)
		}
	}

	// Omitted status defaults to "working" and also surfaces overlaps.
	turnDefaultOut, isErr := postTestMCPTool(t, ts.URL, nil, "register_turn", map[string]any{
		"agent_id":   "agent-zeta-default",
		"session_id": "session-zeta-default",
		"repo":       "snissn/demo",
		"summary":    "Fixing TreeDB WAL compaction recovery path",
	})
	if isErr {
		t.Fatalf("standalone register_turn(default status) failed: %+v", turnDefaultOut)
	}
	if len(turnDefaultOut) != 2 || !strings.Contains(turnDefaultOut[1].Text, "[TREEDB SEMANTIC OVERLAP:") {
		t.Fatalf("expected overlap notice on standalone register_turn(default status), got %+v", turnDefaultOut)
	}

	// status="done" must NOT trigger semantic overlap warnings.
	turnDoneOut, isErr := postTestMCPTool(t, ts.URL, nil, "register_turn", map[string]any{
		"agent_id":   "agent-zeta",
		"session_id": "session-zeta",
		"repo":       "snissn/demo",
		"status":     "done",
		"summary":    "Completed fixing TreeDB WAL compaction recovery path",
	})
	if isErr {
		t.Fatalf("standalone register_turn(done) failed: %+v", turnDoneOut)
	}
	if len(turnDoneOut) != 1 || strings.Contains(turnDoneOut[0].Text, "semantic_overlaps") {
		t.Fatalf("expected no overlaps on register_turn(done), got %+v", turnDoneOut)
	}

	// 6. Short query (< 12 chars) skips embedder completely (0 RPCs).
	callsBeforeShort := semOverlapDetCalls.Load()
	shortOut, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "r1",
		"repo":       "snissn/demo",
		"agent_id":   "agent-short",
		"session_id": "session-short",
		"summary":    "fix wal",
		"ttl_sec":    600,
	})
	if isErr {
		t.Fatalf("short summary acquire failed: %+v", shortOut)
	}
	if len(shortOut) != 1 || semOverlapDetCalls.Load() != callsBeforeShort {
		t.Fatalf("expected short query (<12 chars) to skip embedder (delta=%d, content=%+v)", semOverlapDetCalls.Load()-callsBeforeShort, shortOut)
	}
}

func TestSemanticOverlapZeroCandidatesSkipsEmbedderAndCapsAtFive(t *testing.T) {
	// Zero-candidate fast path: vector-enabled store with no peer leases, sessions, or open GH issues.
	stEmpty := openSemOverlapTestStore(t, "snissn/empty-demo", semOverlapDetProvider, t.Name()+"-empty", nil)
	srvEmpty := New(stEmpty, nil)
	tsEmpty := httptest.NewServer(srvEmpty)
	defer tsEmpty.Close()

	callsBefore := semOverlapDetCalls.Load()
	out, isErr := postTestMCPTool(t, tsEmpty.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "snissn/empty-demo#lease-1",
		"repo":       "snissn/empty-demo",
		"agent_id":   "agent-solo",
		"session_id": "session-solo",
		"summary":    "Fixing TreeDB WAL compaction recovery crash",
		"ttl_sec":    600,
	})
	if isErr {
		t.Fatalf("solo acquire failed: %+v", out)
	}
	if len(out) != 1 || semOverlapDetCalls.Load() != callsBefore {
		t.Fatalf("expected zero-candidate fast path to skip embedder (delta=%d, content=%+v)", semOverlapDetCalls.Load()-callsBefore, out)
	}

	// Cap at maxSemanticOverlapResults (5) when >5 open issues match.
	now := time.Now().UTC()
	var items []ingest.GitHubItem
	for i := 1; i <= 7; i++ {
		items = append(items, ingest.GitHubItem{
			Kind:      "issue",
			NodeID:    "CAP_" + string(rune('0'+i)),
			Number:    100 + i,
			Title:     "TreeDB WAL compaction recovery issue",
			State:     "open",
			Author:    "alice",
			URL:       "https://github.com/snissn/cap-demo/issues/" + string(rune('0'+i)),
			CreatedAt: now.Add(-time.Hour),
			UpdatedAt: now.Add(-time.Minute),
		})
	}
	stCap := openSemOverlapTestStore(t, "snissn/cap-demo", semOverlapDetProvider, t.Name()+"-cap", items)
	srvCap := New(stCap, nil)
	tsCap := httptest.NewServer(srvCap)
	defer tsCap.Close()

	capOut, isErr := postTestMCPTool(t, tsCap.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "snissn/cap-demo#lease-1",
		"repo":       "snissn/cap-demo",
		"agent_id":   "agent-cap",
		"session_id": "session-cap",
		"summary":    "Fixing TreeDB WAL compaction recovery issue",
		"ttl_sec":    600,
	})
	if isErr {
		t.Fatalf("cap acquire failed: %+v", capOut)
	}
	if len(capOut) != 2 {
		t.Fatalf("expected 2 content blocks on cap test, got %d", len(capOut))
	}
	var capRes struct {
		coord.LeaseResult
		SemanticOverlaps []SemanticOverlap `json:"semantic_overlaps"`
	}
	if err := json.Unmarshal([]byte(capOut[0].Text), &capRes); err != nil {
		t.Fatalf("decode cap acquire: %v", err)
	}
	if len(capRes.SemanticOverlaps) != maxSemanticOverlapResults {
		t.Fatalf("expected overlaps capped at %d, got %d: %+v", maxSemanticOverlapResults, len(capRes.SemanticOverlaps), capRes.SemanticOverlaps)
	}
}

func TestSemanticOverlapMultiRepoControlStoreAndCrossRepoIsolation(t *testing.T) {
	ensureSemOverlapTestProviders()
	tmp := t.TempDir()
	makeRepo := func(name, code string) string {
		dir := filepath.Join(tmp, name)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte(code), 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	noGH := true
	noWatch := true
	regPath := filepath.Join(tmp, "repos.toml")
	reg := config.RegistryConfig{
		SocketPath:   filepath.Join(tmp, "multi.sock"),
		DefaultRepo:  "snissn/demo",
		ControlDBDir: filepath.Join(tmp, "control-db"),
		Defaults: config.RepoSettings{
			DisableGitHub: &noGH,
			DisableWatch:  &noWatch,
			Embedding: &config.EmbeddingConfig{
				Provider:   semOverlapDetProvider,
				Model:      t.Name(),
				Dimensions: 4,
			},
		},
		Repos: []config.RepoEntry{
			{
				Name:    "snissn/demo",
				Aliases: []string{"demo-alias"},
				Path:    makeRepo("demo", "package demo\nfunc Demo() {}\n"),
				DataDir: filepath.Join(tmp, "data", "demo"),
				Pinned:  true,
			},
			{
				Name:    "snissn/other",
				Path:    makeRepo("other", "package other\nfunc Other() {}\n"),
				DataDir: filepath.Join(tmp, "data", "other"),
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
	md, err := daemon.NewMultiWithRegistry(regPath, reg, resolved, sock, httpAddr, daemon.Options{Logf: func(string, ...any) {}})
	if err != nil {
		t.Fatalf("NewMultiWithRegistry: %v", err)
	}
	defer md.Close()

	srv, err := NewMultiFromDaemon(md)
	if err != nil {
		t.Fatalf("NewMultiFromDaemon: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Seed peer working turn in snissn/demo and another peer in snissn/other with the same topic.
	if out, isErr := postTestMCPTool(t, ts.URL, nil, "register_turn", map[string]any{
		"agent_id":   "agent-demo-peer",
		"session_id": "session-demo-peer",
		"repo":       "snissn/demo",
		"status":     "working",
		"summary":    "Fixing TreeDB WAL compaction recovery crash",
	}); isErr {
		t.Fatalf("seed demo peer turn: %+v", out)
	}
	if out, isErr := postTestMCPTool(t, ts.URL, nil, "register_turn", map[string]any{
		"agent_id":   "agent-other-peer",
		"session_id": "session-other-peer",
		"repo":       "snissn/other",
		"status":     "working",
		"summary":    "Fixing TreeDB WAL compaction recovery crash",
	}); isErr {
		t.Fatalf("seed other peer turn: %+v", out)
	}

	// ControlStore register_turn(working) via alias "demo-alias" must surface
	// agent-demo-peer (same canonical repo) and exclude agent-other-peer (other repo).
	out, isErr := postTestMCPTool(t, ts.URL, nil, "register_turn", map[string]any{
		"agent_id":   "agent-gamma",
		"session_id": "session-gamma",
		"repo":       "demo-alias",
		"status":     "working",
		"summary":    "Debugging TreeDB WAL compaction recovery crash",
	})
	if isErr {
		t.Fatalf("ControlStore register_turn(working) failed: %+v", out)
	}
	if len(out) != 2 || !strings.Contains(out[1].Text, "[TREEDB SEMANTIC OVERLAP:") {
		t.Fatalf("expected overlap notice on ControlStore register_turn(working), got %+v", out)
	}
	var turnRes struct {
		telemetry.TurnRecord
		SemanticOverlaps []SemanticOverlap `json:"semantic_overlaps"`
	}
	if err := json.Unmarshal([]byte(out[0].Text), &turnRes); err != nil {
		t.Fatalf("decode ControlStore register_turn(working): %v", err)
	}
	if turnRes.Repo != "snissn/demo" {
		t.Fatalf("expected canonical repo snissn/demo, got %q", turnRes.Repo)
	}
	var sawDemoPeer bool
	for _, ov := range turnRes.SemanticOverlaps {
		if ov.AgentID == "agent-other-peer" {
			t.Fatalf("cross-repo overlap leaked from snissn/other: %+v", ov)
		}
		if ov.AgentID == "agent-gamma" {
			t.Fatalf("caller leaked as self overlap: %+v", ov)
		}
		if ov.Kind == "active_session" && ov.AgentID == "agent-demo-peer" {
			sawDemoPeer = true
		}
	}
	if !sawDemoPeer {
		t.Fatalf("expected agent-demo-peer overlap in ControlStore path, got %+v", turnRes.SemanticOverlaps)
	}

	// ControlStore register_turn(done) must NOT trigger semantic overlap warnings.
	doneOut, isErr := postTestMCPTool(t, ts.URL, nil, "register_turn", map[string]any{
		"agent_id":   "agent-gamma",
		"session_id": "session-gamma",
		"repo":       "demo-alias",
		"status":     "done",
		"summary":    "Finished debugging TreeDB WAL compaction recovery crash",
	})
	if isErr {
		t.Fatalf("ControlStore register_turn(done) failed: %+v", doneOut)
	}
	if len(doneOut) != 1 || strings.Contains(doneOut[0].Text, "semantic_overlaps") {
		t.Fatalf("expected no overlaps on ControlStore register_turn(done), got %+v", doneOut)
	}
}

func TestSemanticOverlapLexicalOnlyNoOp(t *testing.T) {
	now := time.Now().UTC()
	st := openSemOverlapTestStore(t, "snissn/lexical-demo", "", "", []ingest.GitHubItem{
		{
			Kind:      "issue",
			NodeID:    "LEX_42",
			Number:    42,
			Title:     "Fix TreeDB WAL compaction recovery crash",
			State:     "open",
			Author:    "alice",
			CreatedAt: now.Add(-time.Hour),
			UpdatedAt: now.Add(-time.Hour),
		},
	})
	if st.HasEmbedder() {
		t.Fatalf("expected lexical-only store without embedder")
	}

	srv := New(st, nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	if out, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "snissn/lexical-demo#lease-a",
		"repo":       "snissn/lexical-demo",
		"agent_id":   "agent-a",
		"session_id": "session-a",
		"summary":    "Fixing TreeDB WAL compaction recovery crash",
		"ttl_sec":    600,
	}); isErr {
		t.Fatalf("seed lease failed: %+v", out)
	}

	out, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
		"action":     "acquire",
		"resource":   "snissn/lexical-demo#lease-b",
		"repo":       "snissn/lexical-demo",
		"agent_id":   "agent-b",
		"session_id": "session-b",
		"summary":    "Fixing TreeDB WAL compaction recovery crash",
		"ttl_sec":    600,
	})
	if isErr {
		t.Fatalf("lexical acquire failed: %+v", out)
	}
	if len(out) != 1 || strings.Contains(out[0].Text, "semantic_overlaps") {
		t.Fatalf("expected zero overlaps on lexical-only store, got %+v", out)
	}
	var res coord.LeaseResult
	if err := json.Unmarshal([]byte(out[0].Text), &res); err != nil {
		t.Fatalf("decode lexical acquire: %v", err)
	}
	if !res.OK || !res.Acquired {
		t.Fatalf("expected acquired=true on lexical-only store, got %+v", res)
	}
}

func TestSemanticOverlapFailOpenOnSlowOrFailingEmbedder(t *testing.T) {
	t.Run("failing_embedder", func(t *testing.T) {
		st := openSemOverlapTestStore(t, "snissn/fail-demo", semOverlapFailProvider, t.Name(), nil)
		srv := New(st, nil)
		ts := httptest.NewServer(srv)
		defer ts.Close()

		if out, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
			"action":     "acquire",
			"resource":   "snissn/fail-demo#lease-a",
			"repo":       "snissn/fail-demo",
			"agent_id":   "agent-a",
			"session_id": "session-a",
			"summary":    "Fixing TreeDB WAL compaction recovery crash",
			"ttl_sec":    600,
		}); isErr {
			t.Fatalf("seed lease failed: %+v", out)
		}

		out, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
			"action":     "acquire",
			"resource":   "snissn/fail-demo#lease-b",
			"repo":       "snissn/fail-demo",
			"agent_id":   "agent-b",
			"session_id": "session-b",
			"summary":    "Fixing TreeDB WAL compaction recovery crash",
			"ttl_sec":    600,
		})
		if isErr {
			t.Fatalf("expected fail-open acquire on failing embedder, got error: %+v", out)
		}
		if len(out) != 1 || strings.Contains(out[0].Text, "semantic_overlaps") {
			t.Fatalf("expected clean fail-open response, got %+v", out)
		}
		var res coord.LeaseResult
		if err := json.Unmarshal([]byte(out[0].Text), &res); err != nil {
			t.Fatalf("decode acquire: %v", err)
		}
		if !res.OK || !res.Acquired {
			t.Fatalf("expected acquired=true on failing embedder, got %+v", res)
		}
	})

	t.Run("slow_embedder_within_budget", func(t *testing.T) {
		st := openSemOverlapTestStore(t, "snissn/slow-demo", semOverlapSlowProvider, t.Name(), nil)
		srv := New(st, nil)
		ts := httptest.NewServer(srv)
		defer ts.Close()

		if out, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
			"action":     "acquire",
			"resource":   "snissn/slow-demo#lease-a",
			"repo":       "snissn/slow-demo",
			"agent_id":   "agent-a",
			"session_id": "session-a",
			"summary":    "Fixing TreeDB WAL compaction recovery crash",
			"ttl_sec":    600,
		}); isErr {
			t.Fatalf("seed lease failed: %+v", out)
		}

		start := time.Now()
		out, isErr := postTestMCPTool(t, ts.URL, nil, "agent_lease", map[string]any{
			"action":     "acquire",
			"resource":   "snissn/slow-demo#lease-b",
			"repo":       "snissn/slow-demo",
			"agent_id":   "agent-b",
			"session_id": "session-b",
			"summary":    "Fixing TreeDB WAL compaction recovery crash",
			"ttl_sec":    600,
		})
		elapsed := time.Since(start)
		if isErr {
			t.Fatalf("expected fail-open acquire on slow embedder, got error: %+v", out)
		}
		if len(out) != 1 || strings.Contains(out[0].Text, "semantic_overlaps") {
			t.Fatalf("expected clean fail-open response on slow embedder, got %+v", out)
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("slow embedder did not fail open within 500ms budget (took %v)", elapsed)
		}
		var res coord.LeaseResult
		if err := json.Unmarshal([]byte(out[0].Text), &res); err != nil {
			t.Fatalf("decode acquire: %v", err)
		}
		if !res.OK || !res.Acquired {
			t.Fatalf("expected acquired=true on slow embedder, got %+v", res)
		}
	})
}

func TestExtractReferencedIssueNumbers(t *testing.T) {
	cases := []struct {
		name   string
		inputs []string
		want   []int
	}{
		{name: "hash_only", inputs: []string{"#42"}, want: []int{42}},
		{name: "repo_hash", inputs: []string{"snissn/treedb-repo-mcp#180"}, want: []int{180}},
		{name: "pr_prefixes", inputs: []string{"PR#12", "pr:34", "issue:56"}, want: []int{12, 34, 56}},
		{name: "github_urls", inputs: []string{"https://github.com/snissn/demo/issues/42#issuecomment-99", "https://github.com/snissn/demo/pull/77"}, want: []int{42, 77}},
		{name: "multiple_adjacent", inputs: []string{"#42,#43", "#44#45"}, want: []int{42, 43, 44, 45}},
		{name: "ignore_hex_and_paths", inputs: []string{"#42deadbeef", "internal/store/wal_v42.go", "commit_12345"}, want: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractReferencedIssueNumbers(tc.inputs...)
			if len(got) != len(tc.want) {
				t.Fatalf("extractReferencedIssueNumbers(%v) = %v, want %v", tc.inputs, got, tc.want)
			}
			for _, n := range tc.want {
				if _, ok := got[n]; !ok {
					t.Fatalf("missing #%d in %v", n, got)
				}
			}
		})
	}
}
