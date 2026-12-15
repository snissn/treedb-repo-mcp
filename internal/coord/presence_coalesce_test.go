package coord

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/tree-db/treedb-repo-mcp/internal/config"
	"github.com/tree-db/treedb-repo-mcp/internal/store"
)

func TestPresenceCoalescingSubagentsAndDeadRowExpiry(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(config.Config{
		DataDir:       filepath.Join(tmp, "coord-db"),
		DisableGitHub: true,
		DisableWatch:  true,
	}, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	svc, err := OpenOnManager(st.Manager(), st.SyncDurable, false)
	if err != nil {
		t.Fatalf("OpenOnManager: %v", err)
	}
	defer svc.Close()

	baseNow := time.Date(2026, 12, 2, 18, 0, 0, 0, time.UTC)
	curNow := baseNow
	svc.nowFn = func() time.Time { return curNow }

	ctx := context.Background()

	// 1. Manual register_turn row + harness hook row sharing canonical session_id.
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "agy-gomap-wave-b",
		SessionID: "90dbc0c1-ad90-4444-8888-111111111111",
		Repo:      "snissn/gomap",
		Branch:    "main",
		TaskRef:   "PR#6053",
		Status:    "working",
		Summary:   "Running wave B benchmarks",
		IncTurns:  true,
	}); err != nil {
		t.Fatalf("TouchPresence manual: %v", err)
	}
	curNow = baseNow.Add(15 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:          "agy-90dbc0c1",
		SessionID:        "90dbc0c1-ad90-4444-8888-111111111111",
		Client:           "antigravity",
		Model:            "gemini-4-neon-high",
		Status:           "idle",
		LastTool:         "run_command",
		TokenInputTotal:  100000,
		TokenCacheRead:   90000,
		TokenOutputTotal: 2000,
		TokenTotal:       102000,
		LLMCalls:         12,
		SubagentChildren: []SubagentLink{{
			SessionID: "697ef6a9-0f59-4786-bf65-829c7cbdcffd",
			Role:      "Benchmark Numeric Auditor",
		}},
	}); err != nil {
		t.Fatalf("TouchPresence hook: %v", err)
	}

	// 2. Child subagent (currently active working!) whose parent declared it via SubagentChildren.
	curNow = baseNow.Add(20 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:          "agy-697ef6a9",
		SessionID:        "697ef6a9-0f59-4786-bf65-829c7cbdcffd",
		Client:           "antigravity",
		Model:            "gemini-4-neon-medium",
		Repo:             "snissn/gomap",
		Status:           "working",
		TokenInputTotal:  20000,
		TokenCacheRead:   10000,
		TokenOutputTotal: 500,
		TokenTotal:       20500,
		LLMCalls:         3,
	}); err != nil {
		t.Fatalf("TouchPresence child: %v", err)
	}

	agents, sum := svc.ListActiveAgents(ctx, ActiveAgentsOptions{Limit: 20})
	if len(agents) != 2 {
		t.Fatalf("expected 2 coalesced agents (parent + child), got %d: %+v", len(agents), agents)
	}
	var parent, child *AgentSummary
	for i := range agents {
		switch agents[i].AgentID {
		case "agy-gomap-wave-b":
			parent = &agents[i]
		case "agy-697ef6a9":
			child = &agents[i]
		}
	}
	if parent == nil || child == nil {
		t.Fatalf("expected friendly parent agy-gomap-wave-b and child agy-697ef6a9, got %+v", agents)
	}
	// Parent inherits repo/summary from register_turn, model/tokens from hook,
	// stays IsActive=true because child is active, and counts 1 active subagent.
	if parent.Repo != "snissn/gomap" || parent.Model != "gemini-4-neon-high" || parent.TokenTotal != 102000 {
		t.Fatalf("unexpected merged parent metadata: %+v", parent)
	}
	if !parent.IsActive || parent.SubagentCount != 1 || parent.ActiveSubagentCount != 1 {
		t.Fatalf("expected parent active with 1 active subagent, got %+v", parent)
	}
	if child.ParentAgentID != "agy-gomap-wave-b" || child.SubagentRole != "Benchmark Numeric Auditor" {
		t.Fatalf("expected child linked to parent with role, got %+v", child)
	}
	// Fleet token total must equal parent (102000) + child (20500) with zero double counting.
	if sum.TokenTotal != 122500 || sum.TotalCount != 2 {
		t.Fatalf("expected exact coalesced fleet totals (122500 / 2 agents), got %+v", sum)
	}

	// 3. When child finishes (idle), BOTH parent (already idle) and child become inactive immediately.
	curNow = baseNow.Add(30 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "agy-697ef6a9",
		SessionID: "697ef6a9-0f59-4786-bf65-829c7cbdcffd",
		Client:    "antigravity",
		Status:    "idle",
	}); err != nil {
		t.Fatalf("TouchPresence child idle: %v", err)
	}
	agents, sum = svc.ListActiveAgents(ctx, ActiveAgentsOptions{Limit: 20})
	if sum.ActiveTotalCount != 0 || sum.InactiveCount != 2 {
		t.Fatalf("expected both parent and child inactive once child stops, got sum=%+v agents=%+v", sum, agents)
	}

	// 4. Advance clock past 7-day expiry -> automatic dead-row pruning cleans expired rows.
	curNow = baseNow.Add(8 * 24 * time.Hour)
	pruned, err := svc.PruneStalePresence(ctx, presenceExpirySec, true)
	if err != nil {
		t.Fatalf("PruneStalePresence: %v", err)
	}
	if pruned != 3 { // 2 split parent rows + 1 child row
		t.Fatalf("expected 3 expired presence rows pruned, got %d", pruned)
	}
	agents, _ = svc.ListActiveAgents(ctx, ActiveAgentsOptions{Limit: 20})
	if len(agents) != 0 {
		t.Fatalf("expected 0 remaining agents after dead-row expiry, got %+v", agents)
	}
}

func TestSubagentChildrenCompactionAndExactCounts(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(config.Config{
		DataDir:       filepath.Join(tmp, "coord-db"),
		DisableGitHub: true,
		DisableWatch:  true,
	}, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	svc, err := OpenOnManager(st.Manager(), st.SyncDurable, false)
	if err != nil {
		t.Fatalf("OpenOnManager: %v", err)
	}
	defer svc.Close()

	baseNow := time.Date(2026, 12, 3, 18, 0, 0, 0, time.UTC)
	svc.nowFn = func() time.Time { return baseNow }
	ctx := context.Background()

	const parentSess = "aaaaaaaa-1111-4222-8333-000000000000"
	histLinks := make([]SubagentLink, 0, 64)
	for i := 0; i < 64; i++ {
		if i%2 == 0 {
			// Session-only hook link (empty AgentID, matching scripts/treedb-agent-hook.sh).
			histLinks = append(histLinks, SubagentLink{
				SessionID: fmt.Sprintf("bbbbbbbb-0000-4000-8000-%012d", i),
				Role:      fmt.Sprintf("Historical Worker %02d", i),
			})
		} else {
			histLinks = append(histLinks, SubagentLink{
				SessionID: fmt.Sprintf("bbbbbbbb-0000-4000-8000-%012d", i),
				AgentID:   fmt.Sprintf("agy-hist-%02d", i),
				Role:      fmt.Sprintf("Historical Reviewer %02d", i),
			})
		}
	}

	// Seed idle parent with 64 historical SubagentChildren links.
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:          "agy-parent-wave",
		SessionID:        parentSess,
		Client:           "antigravity",
		Repo:             "snissn/treedb-repo-mcp",
		Status:           "idle",
		SubagentChildren: histLinks,
	}); err != nil {
		t.Fatalf("TouchPresence parent: %v", err)
	}

	// Also seed 2 of those 64 historical children as explicit inactive rows to verify
	// deduplicated union does NOT double-count matched inactive rows.
	for i := 0; i < 2; i++ {
		if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:   fmt.Sprintf("agy-hist-row-%02d", i),
			SessionID: histLinks[i].SessionID,
			Client:    "antigravity",
			Repo:      "snissn/treedb-repo-mcp",
			Status:    "done",
		}); err != nil {
			t.Fatalf("TouchPresence inactive hist %d: %v", i, err)
		}
	}

	// Seed a 65th active child linked ONLY via ParentSessionID (beyond the 64-entry SubagentChildren cap).
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:         "agy-active-child-65",
		SessionID:       "cccccccc-6565-4565-8565-000000000065",
		ParentSessionID: parentSess,
		Client:          "antigravity",
		Repo:            "snissn/treedb-repo-mcp",
		Status:          "working",
	}); err != nil {
		t.Fatalf("TouchPresence active child: %v", err)
	}

	findParent := func(agents []AgentSummary) *AgentSummary {
		for i := range agents {
			if agents[i].AgentID == "agy-parent-wave" {
				return &agents[i]
			}
		}
		return nil
	}

	// 1. Default ("") and "all" keep full 64 links (dashboard backwards compatibility) with exact 65/1/64 counts.
	for _, mode := range []string{"", "all"} {
		agents, _ := svc.ListActiveAgents(ctx, ActiveAgentsOptions{
			Limit:                   20,
			IncludeSubagentChildren: mode,
		})
		p := findParent(agents)
		if p == nil {
			t.Fatalf("mode=%q: missing parent", mode)
		}
		if p.SubagentCount != 65 || p.ActiveSubagentCount != 1 || p.HistoricalSubagentCount != 64 {
			t.Fatalf("mode=%q: want counts 65/1/64, got %d/%d/%d", mode, p.SubagentCount, p.ActiveSubagentCount, p.HistoricalSubagentCount)
		}
		if !p.IsActive {
			t.Fatalf("mode=%q: expected parent IsActive=true because child 65 is active", mode)
		}
		if len(p.SubagentChildren) != 64 {
			t.Fatalf("mode=%q: expected all 64 SubagentChildren preserved, got %d", mode, len(p.SubagentChildren))
		}
	}

	// 2. "active_only" prunes all 64 historical links while keeping counts 65/1/64 and parent IsActive=true.
	agents, _ := svc.ListActiveAgents(ctx, ActiveAgentsOptions{
		Limit:                   20,
		IncludeSubagentChildren: "active_only",
	})
	p := findParent(agents)
	if p == nil {
		t.Fatal("active_only: missing parent")
	}
	if p.SubagentCount != 65 || p.ActiveSubagentCount != 1 || p.HistoricalSubagentCount != 64 || !p.IsActive {
		t.Fatalf("active_only: unexpected counts/active: count=%d active=%d hist=%d isActive=%v",
			p.SubagentCount, p.ActiveSubagentCount, p.HistoricalSubagentCount, p.IsActive)
	}
	if len(p.SubagentChildren) != 0 {
		t.Fatalf("active_only: expected 0 historical SubagentChildren retained, got %d", len(p.SubagentChildren))
	}

	// 3. "none" omits SubagentChildren while keeping exact counts and parent IsActive=true.
	agents, _ = svc.ListActiveAgents(ctx, ActiveAgentsOptions{
		Limit:                   20,
		IncludeSubagentChildren: "none",
	})
	p = findParent(agents)
	if p == nil || p.SubagentCount != 65 || p.ActiveSubagentCount != 1 || p.HistoricalSubagentCount != 64 || !p.IsActive || len(p.SubagentChildren) != 0 {
		t.Fatalf("none: unexpected parent summary: %+v", p)
	}

	// 4. When one of the 64 stored SubagentChildren links IS active (matched by session_id with empty AgentID),
	//    "active_only" retains ONLY that 1 active link while counts update to 65/2/63!
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "agy-hist-row-00",
		SessionID: histLinks[0].SessionID,
		Client:    "antigravity",
		Repo:      "snissn/treedb-repo-mcp",
		Status:    "working",
	}); err != nil {
		t.Fatalf("TouchPresence reactivate hist 0: %v", err)
	}
	agents, _ = svc.ListActiveAgents(ctx, ActiveAgentsOptions{
		Limit:                   20,
		IncludeSubagentChildren: "active_only",
	})
	p = findParent(agents)
	if p == nil {
		t.Fatal("active_only (reactivated): missing parent")
	}
	if p.SubagentCount != 65 || p.ActiveSubagentCount != 2 || p.HistoricalSubagentCount != 63 {
		t.Fatalf("active_only (reactivated): want 65/2/63, got %d/%d/%d", p.SubagentCount, p.ActiveSubagentCount, p.HistoricalSubagentCount)
	}
	if len(p.SubagentChildren) != 1 || p.SubagentChildren[0].SessionID != histLinks[0].SessionID {
		t.Fatalf("active_only (reactivated): expected only active link %s, got %+v", histLinks[0].SessionID, p.SubagentChildren)
	}
}

func TestPiPresenceCoalescingAndGeneratedAgentIDs(t *testing.T) {
	// 1. Unit checks for isHarnessHookClient and isGeneratedHookAgentID.
	for _, c := range []string{"pi", "Pi", " pi ", "antigravity", "codex", "claude-code", "agent-hook"} {
		if !isHarnessHookClient(c) {
			t.Fatalf("isHarnessHookClient(%q) = false, want true", c)
		}
	}
	for _, c := range []string{"", "node", "cursor", "vscode"} {
		if isHarnessHookClient(c) {
			t.Fatalf("isHarnessHookClient(%q) = true, want false", c)
		}
	}

	const sessA = "90dbc0c1-ad90-4444-8888-111111111111"
	const sessB = "e5f6a7b8-1234-4567-89ab-222222222222"
	const sessV7A = "019504a1-2b3c-7def-8000-111111111111"
	const sessV7B = "019504a1-2b3c-7def-8000-222222222222"
	genCases := []struct {
		agentID   string
		sessionID string
		want      bool
	}{
		{agentID: "pi-90dbc0c1", sessionID: sessA, want: true},
		{agentID: "pi-treedb-90dbc0c1", sessionID: sessA, want: true},
		{agentID: "PI-TREEDB-90DBC0C1", sessionID: sessA, want: true},
		{agentID: "pi-" + sessV7A, sessionID: sessV7A, want: true},
		{agentID: "pi-" + sessV7A, sessionID: sessV7B, want: false},
		{agentID: "pi", sessionID: sessA, want: true},
		{agentID: "pi", sessionID: "", want: true},
		// Descriptive pi-* names MUST NOT be misclassified as generated hook IDs.
		{agentID: "pi-treedb-opt", sessionID: sessA, want: false},
		{agentID: "pi-treedb-opt", sessionID: "opt-----", want: false},
		{agentID: "pi-opt-----", sessionID: "opt-----", want: true},
		{agentID: "pi", sessionID: "opt-----", want: true},
		{agentID: "pi-server-worker", sessionID: sessA, want: false},
		// Session suffix must actually match shortSID.
		{agentID: "pi-90dbc0c1", sessionID: sessB, want: false},
		{agentID: "pi-90dbc0c1", sessionID: "", want: false},
		{agentID: "pi-treedb-90dbc0c1", sessionID: sessB, want: false},
	}
	for _, tc := range genCases {
		if got := isGeneratedHookAgentID(tc.agentID, tc.sessionID); got != tc.want {
			t.Fatalf("isGeneratedHookAgentID(%q, %q) = %v, want %v", tc.agentID, tc.sessionID, got, tc.want)
		}
	}

	// 2. End-to-end presence coalescing for pi-<sid8>, pi-<repo>-<sid8>, bare "pi",
	//    and preservation of descriptive pi-treedb-opt.
	tmp := t.TempDir()
	st, err := store.Open(config.Config{
		DataDir:       filepath.Join(tmp, "coord-pi-db"),
		DisableGitHub: true,
		DisableWatch:  true,
	}, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	svc, err := OpenOnManager(st.Manager(), st.SyncDurable, false)
	if err != nil {
		t.Fatalf("OpenOnManager: %v", err)
	}
	defer svc.Close()

	baseNow := time.Date(2026, 12, 15, 19, 0, 0, 0, time.UTC)
	curNow := baseNow
	svc.nowFn = func() time.Time { return curNow }
	ctx := context.Background()

	// Session A: descriptive pi-treedb-opt + generated pi-<sid8> hook row.
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "pi-treedb-opt",
		SessionID: sessA,
		Repo:      "tree-db/treedb-repo-mcp",
		Branch:    "feat/pi-494-server-compat",
		TaskRef:   "#494",
		Status:    "working",
		Summary:   "Optimizing Pi server compatibility",
		IncTurns:  true,
	}); err != nil {
		t.Fatalf("TouchPresence pi-treedb-opt: %v", err)
	}
	curNow = baseNow.Add(10 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:          "pi-90dbc0c1",
		SessionID:        sessA,
		Client:           "pi",
		Model:            "claude-sonnet-4-5",
		Status:           "idle",
		TokenInputTotal:  40000,
		TokenCacheRead:   30000,
		TokenOutputTotal: 1500,
		TokenTotal:       41500,
		LLMCalls:         6,
	}); err != nil {
		t.Fatalf("TouchPresence pi-90dbc0c1: %v", err)
	}

	// Session B: descriptive custom-worker + generated pi-<repo>-<sid8> hook row.
	curNow = baseNow.Add(15 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "custom-worker",
		SessionID: sessB,
		Repo:      "tree-db/treedb-repo-mcp",
		Status:    "working",
		Summary:   "Testing repo-prefixed Pi hook coalescing",
		IncTurns:  true,
	}); err != nil {
		t.Fatalf("TouchPresence custom-worker: %v", err)
	}
	curNow = baseNow.Add(20 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:    "pi-treedb-e5f6a7b8",
		SessionID:  sessB,
		Client:     "pi",
		Model:      "claude-opus-4-6",
		Status:     "working",
		TokenTotal: 12000,
	}); err != nil {
		t.Fatalf("TouchPresence pi-treedb-e5f6a7b8: %v", err)
	}

	// Session C: descriptive pi-treedb-opt-2 + bare "pi" hook row.
	const sessC = "1234abcd-5678-4999-8aaa-333333333333"
	curNow = baseNow.Add(25 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "pi-treedb-opt-2",
		SessionID: sessC,
		Status:    "working",
		IncTurns:  true,
	}); err != nil {
		t.Fatalf("TouchPresence pi-treedb-opt-2: %v", err)
	}
	curNow = baseNow.Add(30 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "pi",
		SessionID: sessC,
		Client:    "pi",
		Status:    "working",
	}); err != nil {
		t.Fatalf("TouchPresence bare pi: %v", err)
	}

	// Session D: older friendly ID + newer descriptive pi-treedb-opt -> pi-treedb-opt wins as freshest friendly ID.
	const sessD = "fedcba98-7654-4321-8bbb-444444444444"
	curNow = baseNow.Add(35 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "older-worker",
		SessionID: sessD,
		Status:    "working",
		IncTurns:  true,
	}); err != nil {
		t.Fatalf("TouchPresence older-worker: %v", err)
	}
	curNow = baseNow.Add(40 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "pi-treedb-opt-fresh",
		SessionID: sessD,
		Client:    "pi",
		Status:    "working",
		IncTurns:  true,
	}); err != nil {
		t.Fatalf("TouchPresence pi-treedb-opt-fresh: %v", err)
	}

	agents, sum := svc.ListActiveAgents(ctx, ActiveAgentsOptions{Limit: 20})
	if len(agents) != 4 {
		t.Fatalf("expected 4 coalesced agents, got %d: %+v", len(agents), agents)
	}
	byID := make(map[string]AgentSummary, len(agents))
	for _, a := range agents {
		byID[a.AgentID] = a
	}

	aRow, ok := byID["pi-treedb-opt"]
	if !ok {
		t.Fatalf("expected pi-treedb-opt preserved as primary AgentID, got %+v", agents)
	}
	if aRow.Client != "pi" || aRow.Status != "idle" || aRow.Model != "claude-sonnet-4-5" || aRow.TokenTotal != 41500 || aRow.Repo != "tree-db/treedb-repo-mcp" {
		t.Fatalf("unexpected merged Session A row: %+v", aRow)
	}
	if len(aRow.AliasIDs) != 1 || aRow.AliasIDs[0] != "pi-90dbc0c1" {
		t.Fatalf("expected AliasIDs=[pi-90dbc0c1], got %+v", aRow.AliasIDs)
	}

	bRow, ok := byID["custom-worker"]
	if !ok {
		t.Fatalf("expected custom-worker preserved as primary AgentID, got %+v", agents)
	}
	if bRow.Client != "pi" || bRow.Model != "claude-opus-4-6" || bRow.TokenTotal != 12000 {
		t.Fatalf("unexpected merged Session B row: %+v", bRow)
	}
	if len(bRow.AliasIDs) != 1 || bRow.AliasIDs[0] != "pi-treedb-e5f6a7b8" {
		t.Fatalf("expected AliasIDs=[pi-treedb-e5f6a7b8], got %+v", bRow.AliasIDs)
	}

	cRow, ok := byID["pi-treedb-opt-2"]
	if !ok {
		t.Fatalf("expected pi-treedb-opt-2 preserved over bare pi, got %+v", agents)
	}
	if cRow.Client != "pi" || len(cRow.AliasIDs) != 1 || cRow.AliasIDs[0] != "pi" {
		t.Fatalf("unexpected merged Session C row: %+v", cRow)
	}

	dRow, ok := byID["pi-treedb-opt-fresh"]
	if !ok {
		t.Fatalf("expected descriptive pi-treedb-opt-fresh to win over older-worker, got %+v", agents)
	}
	if len(dRow.AliasIDs) != 1 || dRow.AliasIDs[0] != "older-worker" {
		t.Fatalf("expected AliasIDs=[older-worker], got %+v", dRow.AliasIDs)
	}

	if sum.TokenTotal != 53500 || sum.TotalCount != 4 {
		t.Fatalf("expected exact coalesced fleet totals (53500 / 4 agents), got %+v", sum)
	}
}

func TestPiAliasPrunePreservesHighestTokenCounters(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(config.Config{
		DataDir:       filepath.Join(tmp, "coord-pi-prune-db"),
		DisableGitHub: true,
		DisableWatch:  true,
	}, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	svc, err := OpenOnManager(st.Manager(), st.SyncDurable, false)
	if err != nil {
		t.Fatalf("OpenOnManager: %v", err)
	}
	defer svc.Close()

	baseNow := time.Date(2026, 12, 15, 20, 0, 0, 0, time.UTC)
	curNow := baseNow
	svc.nowFn = func() time.Time { return curNow }
	ctx := context.Background()

	const sessA = "90dbc0c1-ad90-4444-8888-111111111111"
	const sessB = "e5f6a7b8-1234-4567-89ab-222222222222"

	// Session A: pi-<sid8> carries the token/LLM snapshot; 10s later pi-<repo>-<sid8> touches with zero tokens.
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:          "pi-90dbc0c1",
		SessionID:        sessA,
		Client:           "pi",
		Status:           "idle",
		TokenInputTotal:  40000,
		TokenCacheRead:   30000,
		TokenCacheWrite:  2000,
		TokenOutputTotal: 1500,
		TokenTotal:       41500,
		LLMCalls:         6,
		LLMCacheHits:     5,
	}); err != nil {
		t.Fatalf("TouchPresence pi-90dbc0c1: %v", err)
	}
	// Session B: bare "pi" carries the token/LLM snapshot; 10s later pi-<sid8> touches with zero tokens.
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:          "pi",
		SessionID:        sessB,
		Client:           "pi",
		Status:           "idle",
		TokenInputTotal:  25000,
		TokenCacheRead:   15000,
		TokenOutputTotal: 1000,
		TokenTotal:       26000,
		LLMCalls:         4,
		LLMCacheHits:     2,
	}); err != nil {
		t.Fatalf("TouchPresence bare pi: %v", err)
	}

	curNow = baseNow.Add(10 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "pi-treedb-90dbc0c1",
		SessionID: sessA,
		Client:    "pi",
		Status:    "idle",
	}); err != nil {
		t.Fatalf("TouchPresence pi-treedb-90dbc0c1: %v", err)
	}
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "pi-e5f6a7b8",
		SessionID: sessB,
		Client:    "pi",
		Status:    "idle",
	}); err != nil {
		t.Fatalf("TouchPresence pi-e5f6a7b8: %v", err)
	}

	// Advance past the 1h duplicate hook pruning threshold (>3600s) and trigger ListActiveAgents
	// (which runs lazy PruneStalePresence before loading records).
	curNow = baseNow.Add(3700 * time.Second)
	agents, sum := svc.ListActiveAgents(ctx, ActiveAgentsOptions{Limit: 20})
	if len(agents) != 2 {
		t.Fatalf("expected 2 coalesced Pi sessions after prune, got %d: %+v", len(agents), agents)
	}
	byID := make(map[string]AgentSummary, len(agents))
	for _, a := range agents {
		byID[a.AgentID] = a
	}

	aRow, ok := byID["pi-treedb-90dbc0c1"]
	if !ok {
		t.Fatalf("expected retained pi-treedb-90dbc0c1 after prune, got %+v", agents)
	}
	if aRow.TokenTotal != 41500 || aRow.TokenInputTotal != 40000 || aRow.TokenCacheRead != 30000 || aRow.TokenCacheWrite != 2000 || aRow.TokenOutputTotal != 1500 || aRow.LLMCalls != 6 || aRow.LLMCacheHits != 5 {
		t.Fatalf("expected pi-treedb-90dbc0c1 to preserve highest counters from pruned pi-90dbc0c1, got %+v", aRow)
	}
	if len(aRow.AliasIDs) != 0 {
		t.Fatalf("expected stale pi-90dbc0c1 alias pruned, got AliasIDs=%+v", aRow.AliasIDs)
	}

	bRow, ok := byID["pi-e5f6a7b8"]
	if !ok {
		t.Fatalf("expected retained pi-e5f6a7b8 after prune, got %+v", agents)
	}
	if bRow.TokenTotal != 26000 || bRow.TokenInputTotal != 25000 || bRow.TokenCacheRead != 15000 || bRow.TokenOutputTotal != 1000 || bRow.LLMCalls != 4 || bRow.LLMCacheHits != 2 {
		t.Fatalf("expected pi-e5f6a7b8 to preserve highest counters from pruned bare pi, got %+v", bRow)
	}
	if len(bRow.AliasIDs) != 0 {
		t.Fatalf("expected stale bare pi alias pruned, got AliasIDs=%+v", bRow.AliasIDs)
	}

	if sum.TokenTotal != 67500 || sum.LLMCalls != 10 {
		t.Fatalf("expected preserved fleet totals (67500 tokens, 10 LLM calls), got %+v", sum)
	}

	// A later zero-token heartbeat on the retained row must NOT zero out the preserved counters
	// (verifying both presence cache and durable TreeDB were updated).
	curNow = baseNow.Add(3750 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "pi-treedb-90dbc0c1",
		SessionID: sessA,
		Client:    "pi",
		Status:    "working",
	}); err != nil {
		t.Fatalf("TouchPresence follow-up heartbeat: %v", err)
	}
	agents, sum = svc.ListActiveAgents(ctx, ActiveAgentsOptions{Limit: 20})
	if sum.TokenTotal != 67500 || sum.LLMCalls != 10 {
		t.Fatalf("expected follow-up zero-token heartbeat to retain fleet totals (67500 / 10), got %+v (agents=%+v)", sum, agents)
	}
}

func TestPruneCarrySkipsReboundSurvivorSessionAndRetainsSourceAlias(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(config.Config{
		DataDir:       filepath.Join(tmp, "coord-pi-rebind-db"),
		DisableGitHub: true,
		DisableWatch:  true,
	}, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	svc, err := OpenOnManager(st.Manager(), st.SyncDurable, false)
	if err != nil {
		t.Fatalf("OpenOnManager: %v", err)
	}
	defer svc.Close()

	baseNow := time.Date(2026, 12, 15, 20, 30, 0, 0, time.UTC)
	curNow := baseNow
	svc.nowFn = func() time.Time { return curNow }
	ctx := context.Background()

	const sessOld = "90dbc0c1-ad90-4444-8888-111111111111"
	const sessNew = "fedcba98-7654-4321-8bbb-999999999999"

	// Seed source alias (pi-90dbc0c1) with old session counters and survivor row (pi-treedb-opt) in sessOld.
	srcRec, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:          "pi-90dbc0c1",
		SessionID:        sessOld,
		Client:           "pi",
		Status:           "idle",
		TokenInputTotal:  40000,
		TokenCacheRead:   30000,
		TokenOutputTotal: 1500,
		TokenTotal:       41500,
		LLMCalls:         6,
		LLMCacheHits:     5,
	})
	if err != nil {
		t.Fatalf("TouchPresence source: %v", err)
	}
	curNow = baseNow.Add(10 * time.Second)
	targetSnap, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:   "pi-treedb-opt",
		SessionID: sessOld,
		Client:    "pi",
		Status:    "idle",
		IncTurns:  true,
	})
	if err != nil {
		t.Fatalf("TouchPresence target initial: %v", err)
	}

	// Simulate the carry snapshot captured before presenceWriteMu.Lock().
	merged := targetSnap
	if !mergePresenceTokenCounters(&merged, srcRec) {
		t.Fatal("expected mergePresenceTokenCounters to update snapshot")
	}
	carryPlans := map[string]pruneCarryPlan{
		targetSnap.AgentLower: {
			sessionKey:    normalizePresenceSessionKey(sessOld),
			carry:         merged,
			needsCarry:    true,
			dependentRows: []string{srcRec.AgentLower},
		},
	}
	toDelete := map[string]bool{
		srcRec.AgentLower: true,
	}

	// Simulate concurrent rebind of the retained agent ID to a brand-new session BEFORE presenceWriteMu is acquired.
	curNow = baseNow.Add(20 * time.Second)
	if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
		AgentID:          "pi-treedb-opt",
		SessionID:        sessNew,
		Client:           "pi",
		Status:           "working",
		TokenInputTotal:  900,
		TokenOutputTotal: 100,
		TokenTotal:       1000,
		LLMCalls:         1,
		LLMCacheHits:     0,
	}); err != nil {
		t.Fatalf("TouchPresence target rebind: %v", err)
	}

	svc.presenceWriteMu.Lock()
	updated, closed := svc.applyPruneCarryUpdatesLocked(carryPlans, toDelete)
	svc.presenceWriteMu.Unlock()

	if closed {
		t.Fatal("unexpected closed=true from applyPruneCarryUpdatesLocked")
	}
	if len(updated) != 0 {
		t.Fatalf("expected rebound target NOT to be updated with old session counters, got %+v", updated)
	}
	if toDelete[srcRec.AgentLower] {
		t.Fatalf("expected source alias %q removed from toDelete when target session rebound", srcRec.AgentLower)
	}

	agents, sum := svc.ListActiveAgents(ctx, ActiveAgentsOptions{Limit: 20})
	if len(agents) != 2 {
		t.Fatalf("expected 2 separate sessions (rebound pi-treedb-opt + retained pi-90dbc0c1), got %d: %+v", len(agents), agents)
	}
	byID := make(map[string]AgentSummary, len(agents))
	for _, a := range agents {
		byID[a.AgentID] = a
	}

	newRow, ok := byID["pi-treedb-opt"]
	if !ok {
		t.Fatalf("missing rebound pi-treedb-opt: %+v", agents)
	}
	if newRow.SessionID != sessNew || newRow.TokenTotal != 1000 || newRow.LLMCalls != 1 {
		t.Fatalf("rebound session must NOT be inflated by old session counters: got %+v", newRow)
	}

	oldRow, ok := byID["pi-90dbc0c1"]
	if !ok {
		t.Fatalf("missing retained source alias pi-90dbc0c1: %+v", agents)
	}
	if oldRow.SessionID != sessOld || oldRow.TokenTotal != 41500 || oldRow.LLMCalls != 6 {
		t.Fatalf("old session source alias must retain its counters: got %+v", oldRow)
	}
	if sum.TokenTotal != 42500 || sum.LLMCalls != 7 {
		t.Fatalf("expected exact combined fleet totals (42500 / 7), got %+v", sum)
	}
}

func TestPruneCarryAndPresenceRebindEdgeCases(t *testing.T) {
	openSvc := func(t *testing.T, name string) (*Service, *time.Time) {
		t.Helper()
		tmp := t.TempDir()
		st, err := store.Open(config.Config{
			DataDir:       filepath.Join(tmp, name),
			DisableGitHub: true,
			DisableWatch:  true,
		}, false)
		if err != nil {
			t.Fatalf("store.Open: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		svc, err := OpenOnManager(st.Manager(), st.SyncDurable, false)
		if err != nil {
			t.Fatalf("OpenOnManager: %v", err)
		}
		t.Cleanup(func() { svc.Close() })
		cur := time.Date(2026, 12, 15, 21, 0, 0, 0, time.UTC)
		svc.nowFn = func() time.Time { return cur }
		return svc, &cur
	}

	// 1. Unicode session key normalization: "sess-abcs" vs "sess-abcſ" (U+017F long-s).
	//    strings.EqualFold treats them as equal, but normalizePresenceSessionKey (ToLower)
	//    keeps them distinct consistently across grouping, carry validation, and cache sync.
	t.Run("unicode_session_key_consistency", func(t *testing.T) {
		svc, cur := openSvc(t, "unicode-sess")
		ctx := context.Background()
		const sessASCII = "sess-abcs"
		const sessLongS = "sess-abc\u017f" // 'ſ' folds to 's' under EqualFold, stays 'ſ' under ToLower.
		if normalizePresenceSessionKey(sessASCII) == normalizePresenceSessionKey(sessLongS) {
			t.Fatalf("expected distinct normalized keys for %q vs %q", sessASCII, sessLongS)
		}

		srcRec, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:    "pi-src-unicode",
			SessionID:  sessASCII,
			Client:     "pi",
			Status:     "idle",
			TokenTotal: 5000,
			LLMCalls:   3,
		})
		if err != nil {
			t.Fatalf("TouchPresence src: %v", err)
		}
		*cur = cur.Add(10 * time.Second)
		targetRec, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:    "pi-target-unicode",
			SessionID:  sessLongS,
			Client:     "pi",
			Status:     "idle",
			TokenTotal: 200,
			LLMCalls:   1,
		})
		if err != nil {
			t.Fatalf("TouchPresence target: %v", err)
		}

		// Carry planned for sessASCII must NOT match target bound to sessLongS.
		carryPlans := map[string]pruneCarryPlan{
			targetRec.AgentLower: {
				sessionKey:    normalizePresenceSessionKey(sessASCII),
				carry:         srcRec,
				needsCarry:    true,
				dependentRows: []string{srcRec.AgentLower},
			},
		}
		toDelete := map[string]bool{srcRec.AgentLower: true}
		svc.presenceWriteMu.Lock()
		updated, closed := svc.applyPruneCarryUpdatesLocked(carryPlans, toDelete)
		svc.presenceWriteMu.Unlock()
		if closed || len(updated) != 0 {
			t.Fatalf("expected unicode-distinct session NOT to merge: closed=%v updated=%+v", closed, updated)
		}
		if toDelete[srcRec.AgentLower] {
			t.Fatal("expected source alias retained when target session key differs under ToLower")
		}

		// Cache sync guard must also reject sessASCII -> sessLongS.
		svc.syncPruneCacheUpdates(map[string]AgentPresenceRecord{
			targetRec.AgentLower: {
				AgentID:    targetRec.AgentID,
				AgentLower: targetRec.AgentLower,
				SessionID:  sessASCII,
				TokenTotal: 5000,
				LLMCalls:   3,
			},
		}, nil, cur.Unix())
		svc.presence.cacheMu.Lock()
		gotCached := svc.presence.cache[targetRec.AgentLower].rec
		svc.presence.cacheMu.Unlock()
		if gotCached.TokenTotal != 200 || gotCached.LLMCalls != 1 {
			t.Fatalf("expected cache sync NOT to merge across sess-abcs vs sess-abcſ, got %+v", gotCached)
		}
	})

	// 2. Friendly ID rebinding to session S2 with a zero-token heartbeat after prune
	//    carried S1 usage onto it must clear S1 counters on S2 and avoid double-counting.
	t.Run("rebind_clears_previous_session_counters", func(t *testing.T) {
		svc, cur := openSvc(t, "rebind-clear")
		ctx := context.Background()
		const sess1 = "90dbc0c1-ad90-4444-8888-111111111111"
		const sess2 = "fedcba98-7654-4321-8bbb-222222222222"

		if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:          "pi-90dbc0c1",
			SessionID:        sess1,
			Client:           "pi",
			Status:           "idle",
			TokenInputTotal:  40000,
			TokenCacheRead:   30000,
			TokenCacheWrite:  1000,
			TokenOutputTotal: 1500,
			TokenTotal:       41500,
			LLMCalls:         6,
			LLMCacheHits:     5,
		}); err != nil {
			t.Fatalf("TouchPresence stale hook: %v", err)
		}
		*cur = cur.Add(10 * time.Second)
		if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:          "pi-treedb-90dbc0c1",
			SessionID:        sess1,
			Client:           "pi",
			Status:           "idle",
			TokenInputTotal:  40000,
			TokenCacheRead:   30000,
			TokenCacheWrite:  1000,
			TokenOutputTotal: 1500,
			TokenTotal:       41500,
			LLMCalls:         6,
			LLMCacheHits:     5,
		}); err != nil {
			t.Fatalf("TouchPresence fresh hook: %v", err)
		}
		*cur = cur.Add(20 * time.Second)
		if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:   "pi-treedb-opt",
			SessionID: sess1,
			Client:    "pi",
			Status:    "idle",
			IncTurns:  true,
		}); err != nil {
			t.Fatalf("TouchPresence friendly S1: %v", err)
		}

		// Prune >1h later: carries S1's 41500/6 onto friendly pi-treedb-opt and prunes pi-90dbc0c1,
		// while pi-treedb-90dbc0c1 remains in S1.
		*cur = cur.Add(3700 * time.Second)
		if _, err := svc.PruneStalePresence(ctx, presenceExpirySec, true); err != nil {
			t.Fatalf("PruneStalePresence: %v", err)
		}

		// Friendly ID is reused for a brand-new canonical session S2 with a zero-token heartbeat.
		*cur = cur.Add(30 * time.Second)
		rebound, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:   "pi-treedb-opt",
			SessionID: sess2,
			Client:    "pi",
			Status:    "working",
		})
		if err != nil {
			t.Fatalf("TouchPresence friendly S2 zero-token: %v", err)
		}
		if rebound.TokenTotal != 0 || rebound.TokenInputTotal != 0 || rebound.TokenCacheRead != 0 ||
			rebound.TokenCacheWrite != 0 || rebound.TokenOutputTotal != 0 || rebound.TokenCacheHitPct != 0 ||
			rebound.LLMCalls != 0 || rebound.LLMCacheHits != 0 || rebound.LLMCacheHitPct != 0 {
			t.Fatalf("expected S2 rebound row counters cleared to 0, got %+v", rebound)
		}

		agents, sum := svc.ListActiveAgents(ctx, ActiveAgentsOptions{Limit: 20})
		if len(agents) != 2 {
			t.Fatalf("expected 2 sessions (S1 hook + S2 friendly), got %d: %+v", len(agents), agents)
		}
		byID := make(map[string]AgentSummary, len(agents))
		for _, a := range agents {
			byID[a.AgentID] = a
		}
		if s2 := byID["pi-treedb-opt"]; s2.SessionID != sess2 || s2.TokenTotal != 0 || s2.LLMCalls != 0 {
			t.Fatalf("expected S2 to have 0 tokens/LLM calls, got %+v", s2)
		}
		if s1 := byID["pi-treedb-90dbc0c1"]; s1.SessionID != sess1 || s1.TokenTotal != 41500 || s1.LLMCalls != 6 {
			t.Fatalf("expected S1 to retain 41500/6, got %+v", s1)
		}
		if sum.TokenTotal != 41500 || sum.LLMCalls != 6 {
			t.Fatalf("expected fleet totals NOT double-counted (41500 / 6), got %+v", sum)
		}
	})

	// 3. In-flight zero-token heartbeat built before pruning must NOT clobber carried
	//    same-session counters persisted by PruneStalePresence.
	t.Run("inflight_heartbeat_preserves_carried_counters", func(t *testing.T) {
		svc, cur := openSvc(t, "inflight-hb")
		ctx := context.Background()
		const sess = "aaaaaaaa-1111-2222-3333-444444444444"

		if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:          "pi-aaaaaaaa",
			SessionID:        sess,
			Client:           "pi",
			Status:           "idle",
			TokenInputTotal:  30000,
			TokenCacheRead:   20000,
			TokenOutputTotal: 1000,
			TokenTotal:       31000,
			LLMCalls:         5,
			LLMCacheHits:     4,
		}); err != nil {
			t.Fatalf("TouchPresence src: %v", err)
		}
		*cur = cur.Add(10 * time.Second)
		targetBeforePrune, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:   "pi-treedb-aaaaaaaa",
			SessionID: sess,
			Client:    "pi",
			Status:    "idle",
		})
		if err != nil {
			t.Fatalf("TouchPresence target: %v", err)
		}

		// Snapshot an in-flight zero-token heartbeat built from the pre-prune record.
		inFlight := targetBeforePrune
		inFlight.Status = "working"
		inFlight.LastSeenAt = cur.Add(3710 * time.Second).Unix()
		inFlight.LastSeenISO = cur.Add(3710 * time.Second).Format(time.RFC3339)

		// Prune runs first, carrying 31000/5 onto pi-treedb-aaaaaaaa and deleting pi-aaaaaaaa.
		*cur = cur.Add(3700 * time.Second)
		pruned, err := svc.PruneStalePresence(ctx, presenceExpirySec, true)
		if err != nil || pruned != 1 {
			t.Fatalf("PruneStalePresence: pruned=%d err=%v", pruned, err)
		}

		// Now the paused in-flight heartbeat acquires presenceWriteMu and persists.
		svc.presenceWriteMu.Lock()
		merged, _, pErr := svc.persistPresenceRecordLocked(targetBeforePrune.AgentLower, inFlight)
		svc.presenceWriteMu.Unlock()
		if pErr != nil {
			t.Fatalf("persistPresenceRecordLocked: %v", pErr)
		}
		if merged.TokenTotal != 31000 || merged.LLMCalls != 5 || merged.Status != "working" {
			t.Fatalf("expected in-flight heartbeat to preserve carried 31000/5 and working status, got %+v", merged)
		}

		agents, sum := svc.ListActiveAgents(ctx, ActiveAgentsOptions{Limit: 20})
		if len(agents) != 1 || agents[0].TokenTotal != 31000 || agents[0].LLMCalls != 5 || sum.TokenTotal != 31000 {
			t.Fatalf("expected stored & listed counters preserved at 31000/5, got agents=%+v sum=%+v", agents, sum)
		}
	})

	// 4. Survivor with higher tokens (no-op carry) that rebinds before presenceWriteMu
	//    must still be revalidated so the old session's alias is NOT deleted.
	t.Run("noop_carry_survivor_rebind_retains_old_alias", func(t *testing.T) {
		svc, cur := openSvc(t, "noop-rebind")
		ctx := context.Background()
		const sessOld = "bbbbbbbb-1111-2222-3333-444444444444"
		const sessNew = "cccccccc-5555-6666-7777-888888888888"

		oldAlias, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:    "pi-bbbbbbbb",
			SessionID:  sessOld,
			Client:     "pi",
			Status:     "idle",
			TokenTotal: 50,
			LLMCalls:   1,
		})
		if err != nil {
			t.Fatalf("TouchPresence oldAlias: %v", err)
		}
		*cur = cur.Add(10 * time.Second)
		survivor, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:    "pi-treedb-bbbbbbbb",
			SessionID:  sessOld,
			Client:     "pi",
			Status:     "idle",
			TokenTotal: 100,
			LLMCalls:   2,
		})
		if err != nil {
			t.Fatalf("TouchPresence survivor: %v", err)
		}

		// Plan with needsCarry=false because survivor (100) already exceeds oldAlias (50).
		carryPlans := map[string]pruneCarryPlan{
			survivor.AgentLower: {
				sessionKey:    normalizePresenceSessionKey(sessOld),
				carry:         survivor,
				needsCarry:    false,
				dependentRows: []string{oldAlias.AgentLower},
			},
		}
		toDelete := map[string]bool{oldAlias.AgentLower: true}

		// Survivor rebinds to sessNew before presenceWriteMu is acquired.
		*cur = cur.Add(20 * time.Second)
		if _, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:    "pi-treedb-bbbbbbbb",
			SessionID:  sessNew,
			Client:     "pi",
			Status:     "working",
			TokenTotal: 200,
			LLMCalls:   4,
		}); err != nil {
			t.Fatalf("TouchPresence survivor rebind: %v", err)
		}

		svc.presenceWriteMu.Lock()
		updated, closed := svc.applyPruneCarryUpdatesLocked(carryPlans, toDelete)
		svc.presenceWriteMu.Unlock()
		if closed || len(updated) != 0 {
			t.Fatalf("expected no write on rebound no-op carry survivor: closed=%v updated=%+v", closed, updated)
		}
		if toDelete[oldAlias.AgentLower] {
			t.Fatalf("expected old session alias %q removed from toDelete when no-op survivor rebound", oldAlias.AgentLower)
		}
	})

	// 5. Cache miss during post-prune cache sync must NOT populate a stale S1 carry record
	//    when a concurrent S2 rebind already persisted to TreeDB.
	t.Run("cache_miss_does_not_populate_stale_s1_carry", func(t *testing.T) {
		svc, cur := openSvc(t, "cache-miss")
		ctx := context.Background()
		const sess1 = "dddddddd-1111-2222-3333-444444444444"
		const sess2 = "eeeeeeee-5555-6666-7777-888888888888"

		target, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:   "pi-treedb-opt",
			SessionID: sess1,
			Client:    "pi",
			Status:    "idle",
			IncTurns:  true,
		})
		if err != nil {
			t.Fatalf("TouchPresence target S1: %v", err)
		}

		staleS1Carry := target
		staleS1Carry.TokenTotal = 41500
		staleS1Carry.TokenInputTotal = 40000
		staleS1Carry.TokenOutputTotal = 1500
		staleS1Carry.LLMCalls = 6

		// Simulate S2 rebind persisted directly to TreeDB while cache entry is absent (miss).
		reboundS2 := target
		reboundS2.SessionID = sess2
		reboundS2.TokenTotal = 1000
		reboundS2.TokenInputTotal = 900
		reboundS2.TokenOutputTotal = 100
		reboundS2.LLMCalls = 1
		reboundS2.Status = "working"
		populatePresenceLowerFields(&reboundS2)

		svc.presenceWriteMu.Lock()
		_, _, pErr := svc.persistPresenceRecordLocked(target.AgentLower, reboundS2)
		svc.presenceWriteMu.Unlock()
		if pErr != nil {
			t.Fatalf("persistPresenceRecordLocked S2: %v", pErr)
		}
		svc.presence.cacheMu.Lock()
		delete(svc.presence.cache, target.AgentLower)
		svc.presence.cacheMu.Unlock()

		// Run post-prune cache sync with the stale S1 carry record: must leave cache miss empty.
		svc.syncPruneCacheUpdates(map[string]AgentPresenceRecord{
			target.AgentLower: staleS1Carry,
		}, nil, cur.Unix())

		svc.presence.cacheMu.Lock()
		_, populated := svc.presence.cache[target.AgentLower]
		svc.presence.cacheMu.Unlock()
		if populated {
			t.Fatal("expected cache miss NOT to be populated from stale S1 carry record")
		}

		// Subsequent zero-token heartbeat for S2 must read authoritative S2 counters (1000/1), not S1 (41500/6).
		*cur = cur.Add(15 * time.Second)
		afterHB, err := svc.TouchPresence(ctx, TouchPresenceInput{
			AgentID:   "pi-treedb-opt",
			SessionID: sess2,
			Client:    "pi",
			Status:    "working",
		})
		if err != nil {
			t.Fatalf("TouchPresence S2 follow-up: %v", err)
		}
		if afterHB.SessionID != sess2 || afterHB.TokenTotal != 1000 || afterHB.LLMCalls != 1 {
			t.Fatalf("expected S2 follow-up heartbeat to keep authoritative S2 counters (1000/1), got %+v", afterHB)
		}
	})
}
