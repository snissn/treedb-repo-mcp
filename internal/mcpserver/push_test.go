package mcpserver_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/coord"
	"github.com/snissn/treedb-repo-mcp/internal/mcpserver"
	"github.com/snissn/treedb-repo-mcp/internal/memory"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

func TestMCPPiggybackPushAndSSENotifications(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(config.Config{
		DataDir:       filepath.Join(tmp, "mem-db"),
		DisableGitHub: true,
		DisableWatch:  true,
	}, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	srv := mcpserver.NewMemoryOnly(st, memory.NewService(st))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	postMCP := func(headers map[string]string, name string, args map[string]any) (content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}) {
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
		b, _ := json.Marshal(payload)
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/mcp", bytes.NewReader(b))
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
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
				IsError bool `json:"isError"`
			} `json:"result"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
			t.Fatalf("decode %s: %v", name, err)
		}
		if env.Result.IsError {
			t.Fatalf("tool %s returned error: %+v", name, env.Result.Content)
		}
		return env.Result.Content
	}

	// 1. Agent announces presence via agent_activity(heartbeat=true) and binds Mcp-Session-Id.
	actContent := postMCP(
		map[string]string{"Mcp-Session-Id": "sess-piggy", "X-Agent-Id": "codex-piggy"},
		"agent_activity",
		map[string]any{
			"agent_id":  "codex-piggy",
			"heartbeat": true,
			"repo":      "snissn/gomap",
			"status":    "working",
			"summary":   "Auditing indexes",
		},
	)
	var actResp map[string]any
	if err := json.Unmarshal([]byte(actContent[0].Text), &actResp); err != nil {
		t.Fatalf("decode agent_activity: %v", err)
	}
	if agents, ok := actResp["active_agents"].([]any); !ok || len(agents) != 1 {
		t.Fatalf("expected 1 active agent in agent_activity, got %+v", actResp["active_agents"])
	}

	// 2. Owner sends a direct message to codex-piggy.
	postMCP(nil, "agent_message", map[string]any{
		"action":        "send",
		"from_agent_id": "owner",
		"to_agent_id":   "codex-piggy",
		"priority":      "urgent",
		"subject":       "Stop and check",
		"body":          "Hold off on pushing until benchmarks finish.",
	})

	// 3. Next MCP tool call using ONLY Mcp-Session-Id (no agent_id in args) automatically
	//    receives piggyback push as Content[1] while Content[0] remains valid JSON!
	recallContent := postMCP(
		map[string]string{"Mcp-Session-Id": "sess-piggy"},
		"memory_recall",
		map[string]any{"query": "benchmarks"},
	)
	if len(recallContent) != 2 {
		t.Fatalf("expected 2 content items (JSON + piggyback push), got %d: %+v", len(recallContent), recallContent)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(recallContent[0].Text), &parsed); err != nil {
		t.Fatalf("Content[0] must remain valid JSON, err=%v", err)
	}
	if !strings.Contains(recallContent[1].Text, "[TREEDB PUSH:") || !strings.Contains(recallContent[1].Text, "Hold off on pushing") {
		t.Fatalf("expected piggyback push in Content[1], got: %s", recallContent[1].Text)
	}

	// 4. Subsequent tool call does NOT duplicate already-pushed message.
	recallAgain := postMCP(
		map[string]string{"Mcp-Session-Id": "sess-piggy"},
		"memory_recall",
		map[string]any{"query": "benchmarks"},
	)
	if len(recallAgain) != 1 {
		t.Fatalf("expected no duplicate piggyback push, got %d items: %+v", len(recallAgain), recallAgain)
	}

	// 5. Open GET /mcp?agent_id=agent-sse SSE push stream and verify real-time JSON-RPC notification.
	sseCtx, cancelSSE := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelSSE()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/mcp?agent_id=agent-sse&repo=snissn/gomap", nil)
	sseReq.Header.Set("Accept", "text/event-stream")
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("GET /mcp SSE: %v", err)
	}
	defer sseResp.Body.Close()
	if ct := sseResp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("expected text/event-stream, got %q", ct)
	}

	gotDataCh := make(chan string, 2)
	go func() {
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "data: ") {
				gotDataCh <- strings.TrimPrefix(line, "data: ")
			}
		}
	}()

	// Send message from owner -> should arrive live over GET /mcp SSE.
	sendRes := postMCP(nil, "agent_message", map[string]any{
		"action":        "send",
		"from_agent_id": "owner",
		"to_agent_id":   "agent-sse",
		"repo":          "snissn/gomap",
		"priority":      "high",
		"body":          "Live SSE push works!",
	})
	var sendPayload struct {
		DeliveryMode string `json:"delivery_mode"`
	}
	if err := json.Unmarshal([]byte(sendRes[0].Text), &sendPayload); err != nil || sendPayload.DeliveryMode != "live_push" {
		t.Fatalf("expected delivery_mode=live_push for SSE-connected agent, got: %s", sendRes[0].Text)
	}

	select {
	case raw := <-gotDataCh:
		if !strings.Contains(raw, `"method":"notifications/message"`) || !strings.Contains(raw, "Live SSE push works!") {
			t.Fatalf("unexpected SSE JSON-RPC frame: %s", raw)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for GET /mcp SSE push notification")
	}
}

func TestMCPStreamableHTTPGetSessionSSEAndDynamicRebind(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(config.Config{
		DataDir:       filepath.Join(tmp, "mem-db"),
		DisableGitHub: true,
		DisableWatch:  true,
	}, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	srv := mcpserver.NewMemoryOnly(st, memory.NewService(st))
	ts := httptest.NewServer(srv)
	defer ts.Close()

	postMCP := func(headers map[string]string, name string, args map[string]any) (string, http.Header) {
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
		b, _ := json.Marshal(payload)
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/mcp", bytes.NewReader(b))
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
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
				IsError bool `json:"isError"`
			} `json:"result"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
			t.Fatalf("decode %s: %v", name, err)
		}
		if env.Result.IsError || len(env.Result.Content) == 0 {
			t.Fatalf("tool %s failed: %+v", name, env.Result)
		}
		return env.Result.Content[0].Text, resp.Header
	}

	// 0a. GET /mcp with NONE of agent_id / X-Agent-Id / Mcp-Session-Id / X-Session-Id still returns 400.
	badResp, err := http.Get(ts.URL + "/mcp")
	if err != nil {
		t.Fatalf("GET /mcp bare: %v", err)
	}
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for bare GET /mcp, got %d", badResp.StatusCode)
	}

	// 0b. GET /mcp with ONLY X-Session-Id returns 200 text/event-stream and creates zero ghost rows.
	xSessCtx, cancelXSess := context.WithTimeout(context.Background(), 3*time.Second)
	xReq, _ := http.NewRequestWithContext(xSessCtx, http.MethodGet, ts.URL+"/mcp", nil)
	xReq.Header.Set("X-Session-Id", "x-sess-only-1234")
	xReq.Header.Set("Accept", "text/event-stream")
	xResp, err := http.DefaultClient.Do(xReq)
	if err != nil {
		cancelXSess()
		t.Fatalf("GET /mcp X-Session-Id: %v", err)
	}
	if xResp.StatusCode != http.StatusOK || !strings.Contains(xResp.Header.Get("Content-Type"), "text/event-stream") {
		_ = xResp.Body.Close()
		cancelXSess()
		t.Fatalf("expected 200 text/event-stream for X-Session-Id, got status=%d ct=%q", xResp.StatusCode, xResp.Header.Get("Content-Type"))
	}
	cancelXSess()
	_ = xResp.Body.Close()

	// 1. Standard MCP Streamable HTTP handshake: POST /mcp initialize (NO X-Agent-Id) -> extract Mcp-Session-Id.
	initBody := []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","clientInfo":{"name":"codex-rmcp","version":"1.0"}}}`)
	initReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/mcp", bytes.NewReader(initBody))
	initReq.Header.Set("Content-Type", "application/json")
	initResp, err := http.DefaultClient.Do(initReq)
	if err != nil {
		t.Fatalf("POST /mcp initialize: %v", err)
	}
	_ = initResp.Body.Close()
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("initialize status=%d", initResp.StatusCode)
	}
	mcpSess := strings.TrimSpace(initResp.Header.Get("Mcp-Session-Id"))
	if mcpSess == "" {
		t.Fatal("expected non-empty Mcp-Session-Id header from initialize")
	}

	// 2. Open GET /mcp with ONLY Mcp-Session-Id + Accept: text/event-stream -> MUST return 200 OK SSE!
	sseCtx, cancelSSE := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelSSE()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/mcp", nil)
	sseReq.Header.Set("Mcp-Session-Id", mcpSess)
	sseReq.Header.Set("Accept", "text/event-stream")
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("GET /mcp with Mcp-Session-Id: %v", err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for GET /mcp with Mcp-Session-Id, got %d", sseResp.StatusCode)
	}
	if ct := sseResp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("expected text/event-stream, got %q", ct)
	}

	connectedCh := make(chan string, 1)
	dataCh := make(chan string, 8)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, ": connected ") {
				select {
				case connectedCh <- line:
				default:
				}
			} else if strings.HasPrefix(line, "data: ") {
				dataCh <- strings.TrimPrefix(line, "data: ")
			}
		}
	}()

	select {
	case connLine := <-connectedCh:
		want := ": connected session_id=" + mcpSess + " transport=mcp-sse"
		if connLine != want {
			t.Fatalf("unexpected connected SSE comment: got %q, want %q", connLine, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial SSE connected line")
	}

	// 3. Verify ZERO ghost "session:..." rows appear in agent_activity while unbound.
	obsTxt, _ := postMCP(nil, "agent_activity", map[string]any{})
	var obsResp struct {
		ActiveAgents []coord.AgentSummary `json:"active_agents"`
	}
	if err := json.Unmarshal([]byte(obsTxt), &obsResp); err != nil {
		t.Fatalf("decode observer agent_activity: %v", err)
	}
	if len(obsResp.ActiveAgents) != 0 {
		t.Fatalf("expected zero ghost agent rows while GET /mcp is unbound, got %+v", obsResp.ActiveAgents)
	}

	// 4. Pre-send message to codex-stream BEFORE rebind -> queued.
	preTxt, _ := postMCP(nil, "agent_message", map[string]any{
		"action":        "send",
		"from_agent_id": "owner",
		"to_agent_id":   "codex-stream",
		"priority":      "high",
		"body":          "Catch-up message sent before rebind",
	})
	var preSend struct {
		DeliveryMode string `json:"delivery_mode"`
	}
	if err := json.Unmarshal([]byte(preTxt), &preSend); err != nil || preSend.DeliveryMode != "queued" {
		t.Fatalf("expected queued before rebind, got: %s", preTxt)
	}

	// 5. Send POST /mcp agent_activity(heartbeat=true, agent_id="codex-stream") with SAME Mcp-Session-Id ->
	//    triggers dynamic rebind + immediate catch-up delivery onto the ALREADY-OPEN GET /mcp SSE stream!
	bindTxt, _ := postMCP(
		map[string]string{"Mcp-Session-Id": mcpSess},
		"agent_activity",
		map[string]any{
			"heartbeat": true,
			"agent_id":  "codex-stream",
		},
	)
	var bindResp struct {
		ActiveAgents []coord.AgentSummary `json:"active_agents"`
	}
	if err := json.Unmarshal([]byte(bindTxt), &bindResp); err != nil {
		t.Fatalf("decode rebind agent_activity: %v", err)
	}
	var boundCodex *coord.AgentSummary
	for i := range bindResp.ActiveAgents {
		if strings.HasPrefix(strings.ToLower(bindResp.ActiveAgents[i].AgentID), "session:") {
			t.Fatalf("unexpected ghost session row after rebind: %+v", bindResp.ActiveAgents[i])
		}
		if bindResp.ActiveAgents[i].AgentID == "codex-stream" {
			a := bindResp.ActiveAgents[i]
			boundCodex = &a
		}
	}
	if boundCodex == nil || !boundCodex.PushConnected || boundCodex.PushStreams != 1 || boundCodex.DeliveryChannel != "live_push" {
		t.Fatalf("expected codex-stream push_connected immediately on rebind agent_activity, got %+v (all=%+v)", boundCodex, bindResp.ActiveAgents)
	}

	select {
	case raw := <-dataCh:
		if !strings.Contains(raw, `"method":"notifications/message"`) || !strings.Contains(raw, "Catch-up message sent before rebind") {
			t.Fatalf("unexpected catch-up SSE frame: %s", raw)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for catch-up message on already-open GET /mcp SSE stream")
	}

	// 6. Send a second live message to codex-stream -> delivery_mode == "live_push" and arrives on same SSE stream!
	liveTxt, _ := postMCP(nil, "agent_message", map[string]any{
		"action":        "send",
		"from_agent_id": "owner",
		"to_agent_id":   "codex-stream",
		"priority":      "urgent",
		"body":          "Real-time live message after rebind",
	})
	var liveSend struct {
		DeliveryMode string `json:"delivery_mode"`
	}
	if err := json.Unmarshal([]byte(liveTxt), &liveSend); err != nil || liveSend.DeliveryMode != "live_push" {
		t.Fatalf("expected delivery_mode=live_push after rebind, got: %s", liveTxt)
	}

	select {
	case raw := <-dataCh:
		if !strings.Contains(raw, `"method":"notifications/message"`) || !strings.Contains(raw, "Real-time live message after rebind") {
			t.Fatalf("unexpected live SSE frame: %s", raw)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for live message on rebound GET /mcp SSE stream")
	}

	// 7. Cancel SSE context -> server runs unsub(), removes rebound sub from both maps, marks codex-stream offline!
	cancelSSE()
	_ = sseResp.Body.Close()
	select {
	case <-readerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("SSE reader goroutine did not exit after cancel")
	}

	deadline := time.Now().Add(3 * time.Second)
	var afterAgent *coord.AgentSummary
	for time.Now().Before(deadline) {
		afterTxt, _ := postMCP(nil, "agent_activity", map[string]any{})
		var afterResp struct {
			ActiveAgents []coord.AgentSummary `json:"active_agents"`
		}
		if err := json.Unmarshal([]byte(afterTxt), &afterResp); err == nil {
			for i := range afterResp.ActiveAgents {
				if afterResp.ActiveAgents[i].AgentID == "codex-stream" {
					a := afterResp.ActiveAgents[i]
					afterAgent = &a
				}
			}
		}
		if afterAgent != nil && !afterAgent.PushConnected && afterAgent.PushStreams == 0 && afterAgent.Status == "offline" && !afterAgent.IsActive {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if afterAgent == nil || afterAgent.PushConnected || afterAgent.PushStreams != 0 || afterAgent.Status != "offline" || afterAgent.IsActive {
		t.Fatalf("expected codex-stream cleanly offline with 0 streams after SSE disconnect, got %+v", afterAgent)
	}
}

func TestMCPAgentActivityCompactSubagentChildrenDefault(t *testing.T) {
	tmp := t.TempDir()
	st, err := store.Open(config.Config{
		DataDir:       filepath.Join(tmp, "mem-db"),
		DisableGitHub: true,
		DisableWatch:  true,
	}, false)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	defer st.Close()

	coordSvc, err := coord.OpenOnManager(st.Manager(), st.SyncDurable, false)
	if err != nil {
		t.Fatalf("coord.OpenOnManager: %v", err)
	}
	defer coordSvc.Close()

	ctx := context.Background()
	const parentSess = "11111111-aaaa-4bbb-8ccc-000000000000"
	histLinks := make([]coord.SubagentLink, 0, 64)
	for i := 0; i < 64; i++ {
		if i%2 == 0 {
			// Session-only hook format (empty AgentID, long role description matching real sessions).
			histLinks = append(histLinks, coord.SubagentLink{
				SessionID: fmt.Sprintf("22222222-bbbb-4ccc-8ddd-%012d", i),
				Role:      fmt.Sprintf("Completed Historical Wave Subagent Worker Role Number %02d — benchmark verification", i),
			})
		} else {
			histLinks = append(histLinks, coord.SubagentLink{
				SessionID: fmt.Sprintf("22222222-bbbb-4ccc-8ddd-%012d", i),
				AgentID:   fmt.Sprintf("agy-historical-subagent-worker-%02d", i),
				Role:      fmt.Sprintf("Completed Historical Wave Subagent Auditor Role Number %02d — contract check", i),
			})
		}
	}
	if _, err := coordSvc.TouchPresence(ctx, coord.TouchPresenceInput{
		AgentID:          "agy-coordinator-parent",
		SessionID:        parentSess,
		Client:           "antigravity",
		Repo:             "snissn/treedb-repo-mcp",
		Status:           "idle",
		SubagentChildren: histLinks,
	}); err != nil {
		t.Fatalf("TouchPresence parent: %v", err)
	}
	if _, err := coordSvc.TouchPresence(ctx, coord.TouchPresenceInput{
		AgentID:         "agy-active-child-65",
		SessionID:       "33333333-cccc-4ddd-8eee-000000000065",
		ParentSessionID: parentSess,
		Client:          "antigravity",
		Repo:            "snissn/treedb-repo-mcp",
		Status:          "working",
	}); err != nil {
		t.Fatalf("TouchPresence active child: %v", err)
	}

	srv := mcpserver.NewMemoryOnlyWithCoord(st, memory.NewService(st), coordSvc)

	callActivity := func(args map[string]any) (string, bool) {
		t.Helper()
		return callMCPToolRaw(t, srv, "agent_activity", args)
	}
	parseParent := func(raw string) coord.AgentSummary {
		t.Helper()
		var out struct {
			ActiveAgents []coord.AgentSummary `json:"active_agents"`
		}
		if err := json.Unmarshal([]byte(raw), &out); err != nil {
			t.Fatalf("unmarshal agent_activity: %v", err)
		}
		for _, a := range out.ActiveAgents {
			if a.AgentID == "agy-coordinator-parent" {
				return a
			}
		}
		t.Fatalf("parent agent missing from agent_activity: %s", raw)
		return coord.AgentSummary{}
	}

	// 1. Default agent_activity: compact (< 4 KB), exact counts 65/1/64, is_active=true, <=1 subagent_children.
	defTxt, isErr := callActivity(map[string]any{})
	if isErr {
		t.Fatalf("default agent_activity error: %s", defTxt)
	}
	if len(defTxt) >= 4096 {
		t.Fatalf("expected default agent_activity < 4096 B, got %d B", len(defTxt))
	}
	pDef := parseParent(defTxt)
	if pDef.SubagentCount != 65 || pDef.ActiveSubagentCount != 1 || pDef.HistoricalSubagentCount != 64 || !pDef.IsActive {
		t.Fatalf("default agent_activity unexpected parent: %+v", pDef)
	}
	if len(pDef.SubagentChildren) > 1 {
		t.Fatalf("default agent_activity expected <=1 subagent_children, got %d", len(pDef.SubagentChildren))
	}

	// 2. include_subagent_children="none" and boolean false omit subagent_children while keeping exact counts.
	for _, val := range []any{"none", false} {
		noneTxt, isErr := callActivity(map[string]any{"include_subagent_children": val})
		if isErr {
			t.Fatalf("include_subagent_children=%v error: %s", val, noneTxt)
		}
		if strings.Contains(noneTxt, `"subagent_children"`) {
			t.Fatalf("include_subagent_children=%v should omit subagent_children key: %s", val, noneTxt)
		}
		pNone := parseParent(noneTxt)
		if pNone.SubagentCount != 65 || pNone.ActiveSubagentCount != 1 || pNone.HistoricalSubagentCount != 64 || !pNone.IsActive {
			t.Fatalf("include_subagent_children=%v unexpected parent: %+v", val, pNone)
		}
	}

	// 3. include_subagent_children="all" and boolean true return all 64 stored links (> 8 KB).
	for _, val := range []any{"all", true} {
		allTxt, isErr := callActivity(map[string]any{"include_subagent_children": val})
		if isErr {
			t.Fatalf("include_subagent_children=%v error: %s", val, allTxt)
		}
		if len(allTxt) <= 8192 {
			t.Fatalf("include_subagent_children=%v expected > 8192 B with all 64 links, got %d B", val, len(allTxt))
		}
		pAll := parseParent(allTxt)
		if len(pAll.SubagentChildren) != 64 || pAll.SubagentCount != 65 || pAll.ActiveSubagentCount != 1 || pAll.HistoricalSubagentCount != 64 {
			t.Fatalf("include_subagent_children=%v unexpected parent: len=%d counts=%d/%d/%d",
				val, len(pAll.SubagentChildren), pAll.SubagentCount, pAll.ActiveSubagentCount, pAll.HistoricalSubagentCount)
		}
	}

	// 4. Invalid string value returns clean MCP tool error.
	if errTxt, isErr := callActivity(map[string]any{"include_subagent_children": "invalid"}); !isErr {
		t.Fatalf("expected error for invalid include_subagent_children, got: %s", errTxt)
	}
}
