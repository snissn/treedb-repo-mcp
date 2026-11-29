package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func gitRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Bench Test",
		"GIT_AUTHOR_EMAIL=bench@example.com",
		"GIT_COMMITTER_NAME=Bench Test",
		"GIT_COMMITTER_EMAIL=bench@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestRunBenchmark_EndToEndAndOverlay(t *testing.T) {
	repo := t.TempDir()
	gitRun(t, repo, "init", "-b", "main")

	// Create a sizable file with a clear symbol and exact phrase so passage/symbol
	// retrieval delivers substantially fewer tokens than full-file read_file.
	var sb strings.Builder
	sb.WriteString("package demo\n\n")
	sb.WriteString("// TargetEngine handles commit-pinned execution.\n")
	sb.WriteString("func ComputeCommitExactDelta(base, target string) error {\n")
	sb.WriteString("\tif base == \"\" {\n")
	sb.WriteString("\t\treturn errSentinel(\"exact commit delta invariant violated\")\n")
	sb.WriteString("\t}\n")
	sb.WriteString("\treturn nil\n")
	sb.WriteString("}\n\n")
	for i := 0; i < 200; i++ {
		sb.WriteString("// padding documentation line explaining unrelated architecture details for context budget measurement\n")
	}
	if err := os.WriteFile(filepath.Join(repo, "engine.go"), []byte(sb.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "caller.go"), []byte("package demo\nfunc Run() { _ = ComputeCommitExactDelta(\"a\", \"b\") }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitRun(t, repo, "add", ".")
	gitRun(t, repo, "commit", "-m", "v1 commit")
	v1SHA := gitRun(t, repo, "rev-parse", "HEAD")

	// Commit v2 modifies engine.go so querying v1SHA exercises the git-diff overlay.
	if err := os.WriteFile(filepath.Join(repo, "engine.go"), []byte(sb.String()+"\nfunc NewerV2Helper() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitRun(t, repo, "add", "engine.go")
	gitRun(t, repo, "commit", "-m", "v2 commit")

	tasks := []TaskSpec{
		{
			ID:           "sym-delta",
			Category:     "symbol",
			Description:  "Find ComputeCommitExactDelta",
			Query:        "ComputeCommitExactDelta",
			GrepPattern:  "ComputeCommitExactDelta",
			ExpectedPath: "engine.go",
			FetchContext: true,
		},
		{
			ID:           "phrase-invariant",
			Category:     "phrase",
			Description:  "Find exact invariant message",
			Query:        "exact commit delta invariant violated",
			GrepPattern:  "exact commit delta invariant violated",
			ExpectedPath: "engine.go",
		},
		{
			ID:           "overlay-v1",
			Category:     "overlay",
			Description:  "Find ComputeCommitExactDelta at v1",
			Query:        "ComputeCommitExactDelta",
			GrepPattern:  "ComputeCommitExactDelta",
			ExpectedPath: "engine.go",
			Ref:          v1SHA,
			FetchContext: true,
		},
	}

	rep, err := runBenchmark(context.Background(), repo, tasks, "HEAD", 3, 20)
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if rep.Summary.Tasks != 3 {
		t.Fatalf("expected 3 tasks, got %d", rep.Summary.Tasks)
	}
	if rep.Summary.DriftVerifiedCount != 3 {
		t.Fatalf("expected 3/3 drift verified, got %d/3", rep.Summary.DriftVerifiedCount)
	}
	if rep.Summary.TreatmentHitAt1Count != 3 {
		t.Fatalf("expected 3/3 treatment hit@1, got %d/3", rep.Summary.TreatmentHitAt1Count)
	}
	if rep.Summary.TreatmentTotalTokens >= rep.Summary.BaselineTopNTotalTokens {
		t.Fatalf("expected TreeDB tokens (%d) < baseline top-N tokens (%d)",
			rep.Summary.TreatmentTotalTokens, rep.Summary.BaselineTopNTotalTokens)
	}
	if rep.Results[2].TreatmentTreeDB.OverlayFiles < 1 {
		t.Fatalf("expected overlay task to exercise overlay_files >= 1, got %+v", rep.Results[2].TreatmentTreeDB)
	}
	md := renderMarkdown(rep)
	if !strings.Contains(md, "Agent Token-Diet A/B Benchmark") || !strings.Contains(md, "sym-delta") {
		t.Fatalf("unexpected markdown output:\n%s", md)
	}
}
