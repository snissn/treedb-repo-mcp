package store_test

import (
	"context"
	"testing"

	"github.com/snissn/treedb-repo-mcp/internal/config"
	"github.com/snissn/treedb-repo-mcp/internal/store"
)

func TestNativeCodeGraph_DurabilityReopenIncrementalAndCompact(t *testing.T) {
	for _, profile := range []string{config.DurabilityProfileNoWALFast, config.DurabilityProfileCommandWALDurable} {
		t.Run(profile, func(t *testing.T) {
			dataDir := t.TempDir()
			cfg, err := config.DefaultConfig(t.TempDir())
			if err != nil {
				t.Fatalf("DefaultConfig: %v", err)
			}
			cfg.DataDir = dataDir
			cfg.DurabilityProfile = profile

			st, err := store.Open(cfg, false)
			if err != nil {
				t.Fatalf("open rw: %v", err)
			}
			pA := store.EncodeParentID("pkg/a.go")
			pTest := store.EncodeParentID("pkg/a_test.go")

			err = st.ReplaceFileCodeGraphEdgesBatch(map[string][]store.NativeCodeGraphEdge{
				pA: {
					{
						CallerName:          "EntryA",
						CallerLower:         "entrya",
						CallerQualifiedName: "EntryA",
						CallerKind:          "func",
						CallerStartLine:     10,
						CallerEndLine:       25,
						CalleeName:          "HelperOne",
						CalleeLower:         "helperone",
						CalleeQualifiedName: "HelperOne",
						Lang:                "go",
						Path:                "pkg/a.go",
						TopDir:              "pkg",
						ParentID:            pA,
						Line:                15,
						IsTest:              false,
						Snippet:             "HelperOne()",
					},
					{
						CallerName:          "EntryA",
						CallerLower:         "entrya",
						CallerQualifiedName: "EntryA",
						CallerKind:          "func",
						CallerStartLine:     10,
						CallerEndLine:       25,
						CalleeName:          "HelperTwo",
						CalleeLower:         "helpertwo",
						CalleeQualifiedName: "HelperTwo",
						Lang:                "go",
						Path:                "pkg/a.go",
						TopDir:              "pkg",
						ParentID:            pA,
						Line:                18,
						IsTest:              false,
						Snippet:             "HelperTwo()",
					},
				},
				pTest: {
					{
						CallerName:          "TestEntryA",
						CallerLower:         "testentrya",
						CallerQualifiedName: "TestEntryA",
						CallerKind:          "func",
						CallerStartLine:     5,
						CallerEndLine:       12,
						CalleeName:          "HelperOne",
						CalleeLower:         "helperone",
						CalleeQualifiedName: "HelperOne",
						Lang:                "go",
						Path:                "pkg/a_test.go",
						TopDir:              "pkg",
						ParentID:            pTest,
						Line:                8,
						IsTest:              true,
						Snippet:             "HelperOne()",
					},
				},
			}, nil)
			if err != nil {
				t.Fatalf("ReplaceFileCodeGraphEdgesBatch: %v", err)
			}
			if !st.HasNativeCodeGraph() {
				t.Fatalf("expected HasNativeCodeGraph=true")
			}

			// Verify compaction + checkpoint preserves all native adjacency keys.
			if err := st.CompactStorage(context.Background()); err != nil {
				t.Fatalf("CompactStorage: %v", err)
			}
			if err := st.Close(); err != nil {
				t.Fatalf("close rw: %v", err)
			}

			// Reopen read-only and verify non-test vs test partitioning and callees.
			ro, err := store.Open(cfg, true)
			if err != nil {
				t.Fatalf("open ro: %v", err)
			}
			if !ro.HasNativeCodeGraph() {
				t.Fatalf("expected HasNativeCodeGraph=true after reopen")
			}
			view, err := ro.AcquireNativeGraphSnapshot()
			if err != nil {
				t.Fatalf("AcquireNativeGraphSnapshot: %v", err)
			}
			var nonTest []store.NativeCodeGraphEdge
			if err := view.ScanCallers("helperone", false, nil, func(e store.NativeCodeGraphEdge) bool {
				nonTest = append(nonTest, e)
				return true
			}); err != nil {
				t.Fatalf("ScanCallers(non-test): %v", err)
			}
			if len(nonTest) != 1 || nonTest[0].CallerName != "EntryA" || nonTest[0].IsTest {
				t.Fatalf("unexpected non-test callers: %+v", nonTest)
			}

			var allCallers []store.NativeCodeGraphEdge
			if err := view.ScanCallers("helperone", true, nil, func(e store.NativeCodeGraphEdge) bool {
				allCallers = append(allCallers, e)
				return true
			}); err != nil {
				t.Fatalf("ScanCallers(all): %v", err)
			}
			if len(allCallers) != 2 || allCallers[0].IsTest || !allCallers[1].IsTest {
				t.Fatalf("expected non-test then test callers, got: %+v", allCallers)
			}

			// Masked parent skips pkg/a.go cleanly.
			var masked []store.NativeCodeGraphEdge
			if err := view.ScanCallers("helperone", true, map[string]struct{}{pA: {}}, func(e store.NativeCodeGraphEdge) bool {
				masked = append(masked, e)
				return true
			}); err != nil {
				t.Fatalf("ScanCallers(masked): %v", err)
			}
			if len(masked) != 1 || masked[0].CallerName != "TestEntryA" {
				t.Fatalf("unexpected masked callers: %+v", masked)
			}

			var callees []store.NativeCodeGraphEdge
			if err := view.ScanCallees("entrya", nil, func(e store.NativeCodeGraphEdge) bool {
				callees = append(callees, e)
				return true
			}); err != nil {
				t.Fatalf("ScanCallees: %v", err)
			}
			if len(callees) != 2 {
				t.Fatalf("expected 2 callees for entrya, got %d", len(callees))
			}
			_ = view.Close()
			_ = ro.Close()

			// Reopen RW, modify pkg/a.go (drop HelperTwo, add HelperThree) and delete pkg/a_test.go.
			rw2, err := store.Open(cfg, false)
			if err != nil {
				t.Fatalf("reopen rw2: %v", err)
			}
			defer func() { _ = rw2.Close() }()
			err = rw2.ReplaceFileCodeGraphEdgesBatch(map[string][]store.NativeCodeGraphEdge{
				pA: {
					{
						CallerName:          "EntryA",
						CallerLower:         "entrya",
						CallerQualifiedName: "EntryA",
						CallerKind:          "func",
						CallerStartLine:     10,
						CallerEndLine:       25,
						CalleeName:          "HelperThree",
						CalleeLower:         "helperthree",
						CalleeQualifiedName: "HelperThree",
						Lang:                "go",
						Path:                "pkg/a.go",
						TopDir:              "pkg",
						ParentID:            pA,
						Line:                20,
						IsTest:              false,
						Snippet:             "HelperThree()",
					},
				},
			}, []string{pTest})
			if err != nil {
				t.Fatalf("incremental ReplaceFileCodeGraphEdgesBatch: %v", err)
			}

			view2, err := rw2.AcquireNativeGraphSnapshot()
			if err != nil {
				t.Fatalf("AcquireNativeGraphSnapshot 2: %v", err)
			}
			defer func() { _ = view2.Close() }()

			for _, removed := range []string{"helperone", "helpertwo"} {
				count := 0
				if err := view2.ScanCallers(removed, true, nil, func(store.NativeCodeGraphEdge) bool {
					count++
					return true
				}); err != nil {
					t.Fatalf("ScanCallers(%s): %v", removed, err)
				}
				if count != 0 {
					t.Fatalf("expected 0 orphaned callers for %s, got %d", removed, count)
				}
			}
			count3 := 0
			if err := view2.ScanCallers("helperthree", false, nil, func(store.NativeCodeGraphEdge) bool {
				count3++
				return true
			}); err != nil {
				t.Fatalf("ScanCallers(helperthree): %v", err)
			}
			if count3 != 1 {
				t.Fatalf("expected 1 caller for helperthree, got %d", count3)
			}
		})
	}
}
