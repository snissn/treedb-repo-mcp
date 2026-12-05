package store

import (
	"path/filepath"
	"testing"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	ingestcontracts "github.com/snissn/treedb-repo-mcp/internal/ingest/contracts"
)

func openTestContractsStore(t *testing.T, dataDir string, readOnly bool) *Store {
	t.Helper()
	repoDir := t.TempDir()
	cfg, err := config.DefaultConfig(repoDir)
	if err != nil {
		t.Fatalf("DefaultConfig: %v", err)
	}
	cfg.DataDir = dataDir
	cfg.DisableGitHub = true
	cfg.DisableWatch = true
	st, err := Open(cfg, readOnly)
	if err != nil {
		t.Fatalf("store.Open(ro=%v): %v", readOnly, err)
	}
	return st
}

func TestHTTPContractsStore_CRUDIncrementalEvictionAndSecondaryIndexes(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	st := openTestContractsStore(t, dataDir, false)
	defer st.Close()

	// Empty store reads return empty slices without error.
	if got, err := st.ScanAllContracts("", 0); err != nil || len(got) != 0 {
		t.Fatalf("empty ScanAllContracts = (%d, %v), want (0, nil)", len(got), err)
	}

	routesV1 := []HTTPContract{
		{
			ContractID: "http::GET::/api/users/{param}",
			Method:     "GET",
			Path:       "/api/users/{param}",
			Role:       ingestcontracts.RoleProvider,
			Framework:  "net/http",
			Lang:       "go",
			FilePath:   "server/routes.go",
			Line:       12,
			SymbolName: "GetUser",
			Confidence: 0.95,
		},
		{
			ContractID: "http::ANY::/api/health",
			Method:     "ANY",
			Path:       "/api/health",
			Role:       ingestcontracts.RoleProvider,
			Framework:  "net/http",
			Lang:       "go",
			FilePath:   "server/routes.go",
			Line:       15,
			SymbolName: "Health",
			Confidence: 0.90,
		},
	}
	clientV1 := []HTTPContract{
		{
			ContractID: "http::GET::/api/users/{param}",
			Method:     "GET",
			Path:       "/api/users/{param}",
			Role:       ingestcontracts.RoleConsumer,
			Framework:  "fetch",
			Lang:       "typescript",
			FilePath:   "web/client.ts",
			Line:       24,
			SymbolName: "fetchUser",
			Confidence: 0.70,
		},
	}

	if err := st.ReplaceFileContractsBatch(map[string][]HTTPContract{
		"server/routes.go": routesV1,
		"web/client.ts":    clientV1,
	}); err != nil {
		t.Fatalf("ReplaceFileContractsBatch: %v", err)
	}

	// Primary lookup by file path.
	fileRecs, err := st.ListFileContracts("server/routes.go")
	if err != nil || len(fileRecs) != 2 {
		t.Fatalf("ListFileContracts(server/routes.go) = (%d, %v), want 2", len(fileRecs), err)
	}

	// Secondary lookup by ContractID (both roles, then filtered by role).
	byIDAll, err := st.LookupContractsByID("http::GET::/api/users/{param}", "")
	if err != nil || len(byIDAll) != 2 {
		t.Fatalf("LookupContractsByID(all) = (%d, %v), want 2", len(byIDAll), err)
	}
	byIDProv, err := st.LookupContractsByID("http::GET::/api/users/{param}", ingestcontracts.RoleProvider)
	if err != nil || len(byIDProv) != 1 || byIDProv[0].FilePath != "server/routes.go" {
		t.Fatalf("LookupContractsByID(provider) = (%+v, %v), want 1 from server/routes.go", byIDProv, err)
	}
	byIDCons, err := st.LookupContractsByID("http::GET::/api/users/{param}", ingestcontracts.RoleConsumer)
	if err != nil || len(byIDCons) != 1 || byIDCons[0].FilePath != "web/client.ts" {
		t.Fatalf("LookupContractsByID(consumer) = (%+v, %v), want 1 from web/client.ts", byIDCons, err)
	}

	// Secondary lookup by exact path and by path prefix.
	byPath, err := st.LookupContractsByPath("/api/health", "")
	if err != nil || len(byPath) != 1 || byPath[0].Method != "ANY" {
		t.Fatalf("LookupContractsByPath(/api/health) = (%+v, %v), want 1 ANY", byPath, err)
	}
	byPrefix, err := st.ScanContractsByPathPrefix("/api", "", 0)
	if err != nil || len(byPrefix) != 3 {
		t.Fatalf("ScanContractsByPathPrefix(/api) = (%d, %v), want 3", len(byPrefix), err)
	}
	// Ensure /ap does NOT falsely match /api.
	byWrongPrefix, err := st.ScanContractsByPathPrefix("/ap", "", 0)
	if err != nil || len(byWrongPrefix) != 0 {
		t.Fatalf("ScanContractsByPathPrefix(/ap) = (%d, %v), want 0", len(byWrongPrefix), err)
	}

	// Incremental update: replace server/routes.go dropping /api/health and adding POST /api/users.
	routesV2 := []HTTPContract{
		{
			ContractID: "http::POST::/api/users",
			Method:     "POST",
			Path:       "/api/users",
			Role:       ingestcontracts.RoleProvider,
			Framework:  "net/http",
			Lang:       "go",
			FilePath:   "server/routes.go",
			Line:       20,
			SymbolName: "CreateUser",
			Confidence: 0.95,
		},
	}
	if err := st.ReplaceFileContracts("server/routes.go", routesV2); err != nil {
		t.Fatalf("ReplaceFileContracts(v2): %v", err)
	}

	// Stale secondary entries from v1 must be evicted.
	if stale, err := st.LookupContractsByPath("/api/health", ""); err != nil || len(stale) != 0 {
		t.Fatalf("expected /api/health evicted, got (%+v, %v)", stale, err)
	}
	if staleProv, err := st.LookupContractsByID("http::GET::/api/users/{param}", ingestcontracts.RoleProvider); err != nil || len(staleProv) != 0 {
		t.Fatalf("expected old GET provider evicted, got (%+v, %v)", staleProv, err)
	}
	// New v2 entry must be present, and web/client.ts must remain untouched.
	if added, err := st.LookupContractsByID("http::POST::/api/users", ingestcontracts.RoleProvider); err != nil || len(added) != 1 {
		t.Fatalf("expected new POST /api/users provider, got (%+v, %v)", added, err)
	}
	if kept, err := st.LookupContractsByID("http::GET::/api/users/{param}", ingestcontracts.RoleConsumer); err != nil || len(kept) != 1 {
		t.Fatalf("expected consumer kept, got (%+v, %v)", kept, err)
	}

	// Full file eviction.
	if err := st.DeleteFileContracts("web/client.ts"); err != nil {
		t.Fatalf("DeleteFileContracts: %v", err)
	}
	if all, err := st.ScanAllContracts("", 0); err != nil || len(all) != 1 || all[0].ContractID != "http::POST::/api/users" {
		t.Fatalf("ScanAllContracts after delete = (%+v, %v), want only POST /api/users", all, err)
	}

	// Reopen read-only and verify persistence.
	if err := st.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	ro := openTestContractsStore(t, dataDir, true)
	defer ro.Close()
	persisted, err := ro.LookupContractsByID("http::POST::/api/users", ingestcontracts.RoleProvider)
	if err != nil || len(persisted) != 1 || persisted[0].SymbolName != "CreateUser" {
		t.Fatalf("RO LookupContractsByID = (%+v, %v), want persisted CreateUser", persisted, err)
	}
}
