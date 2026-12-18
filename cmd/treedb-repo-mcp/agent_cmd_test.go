package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/tree-db/treedb-repo-mcp/internal/config"
	"github.com/tree-db/treedb-repo-mcp/internal/coord"
	"github.com/tree-db/treedb-repo-mcp/internal/dashboard"
	"github.com/tree-db/treedb-repo-mcp/internal/memory"
	"github.com/tree-db/treedb-repo-mcp/internal/store"
)

func TestAgentCLICommandsEndToEnd(t *testing.T) {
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

	ts := httptest.NewServer(dashboard.NewStandalone(memory.NewService(st), coordSvc))
	defer ts.Close()

	if err := runAgentHeartbeat([]string{
		"--url", ts.URL,
		"--agent-id", "cli-agent-1",
		"--repo", "snissn/gomap",
		"--status", "working",
		"--summary", "Testing agent CLI",
	}); err != nil {
		t.Fatalf("runAgentHeartbeat: %v", err)
	}

	if err := runAgentList([]string{"--url", ts.URL, "--repo", "snissn/gomap"}); err != nil {
		t.Fatalf("runAgentList: %v", err)
	}

	watchErrCh := make(chan error, 1)
	go func() {
		watchErrCh <- runAgentWatch([]string{
			"--url", ts.URL,
			"--agent-id", "cli-watcher",
			"--once",
			"--ack",
		})
	}()

	time.Sleep(120 * time.Millisecond)

	if err := runAgentSend([]string{
		"--url", ts.URL,
		"--from", "owner",
		"--to", "cli-watcher",
		"--priority", "urgent",
		"--body", "CLI SSE push check",
	}); err != nil {
		t.Fatalf("runAgentSend: %v", err)
	}

	select {
	case err := <-watchErrCh:
		if err != nil {
			t.Fatalf("runAgentWatch: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for agent watch --once to receive pushed message")
	}
}

func TestAgentWatchSessionRouting(t *testing.T) {
	const sid = "11111111-1111-1111-1111-111111111111"
	ack := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/messages/stream":
			if r.URL.Query().Get("session_id") != sid {
				t.Error("missing stream session")
			}
			fmt.Fprint(w, "event: message\ndata: {\"id\":\"msg_1\",\"to_agent_id\":\"peer\"}\n\n")
		case "/api/messages/ack":
			var in coord.AckInput
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				t.Error(err)
			}
			ack <- in.SessionID
		default:
			t.Error(r.URL.Path)
		}
	}))
	defer server.Close()
	if err := runAgentWatch([]string{"--url", server.URL + "/mcp", "--agent-id", "peer", "--session-id", sid, "--once", "--ack"}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-ack:
		if got != sid {
			t.Error(got)
		}
	default:
		t.Error("missing ack")
	}
}
